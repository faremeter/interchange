import { describe, expect, test } from "bun:test";
import { sha256 } from "@intx/crypto";
import {
  SidecarReuseRejectedError,
  SidecarInventoryUnavailableError,
  SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE,
  SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
  SIDECAR_CLEANUP_PREPARATION_TIMEOUT_FAILURE_CODE,
  SIDECAR_CLEANUP_UNCONFIRMED_FAILURE_CODE,
  type SidecarAllocation,
  type SidecarAllocationStore,
} from "@intx/db";
import { hexEncode } from "@intx/types";
import { configureSync, getConfig } from "@intx/log";

import { SessionLaunchError } from "../session-service";
import { DeploymentRejectedError } from "@intx/types/sidecar";
import {
  isDeployFrameFailure,
  SidecarIdentityValidationError,
} from "../ws/sidecar-errors";
import {
  connectAllocated,
  createAllocatedRouter,
  deployReply,
  TEST_CONFIG,
  TEST_WORKFLOW,
  TEST_IDENTITY,
  TEST_TARGET,
  tick,
} from "../ws/sidecar-handler.test-helpers";
import { adapterManifestDigest } from "./adapter-manifest-digest";
import type { EnsureSidecarResult, SidecarProvisioner } from "./contracts";
import {
  SidecarDeploymentMissingError,
  SidecarDeploymentHistoryPendingError,
  SidecarDeploymentStoppedError,
  SidecarFirstDeployError,
} from "./operation";
import {
  createSidecarPluginRegistry,
  type SidecarProvisionerChooser,
} from "./plugin-registry";
import {
  createSidecarAllocationReconciler,
  type SidecarAllocationReconcilerDeps,
} from "./reconciler";

const NOW = new Date("2026-08-03T12:00:00.000Z");
// The digest a reconciler with no declared adapter manifest records.
const NO_MANIFEST_DIGEST = await adapterManifestDigest(undefined);

function allocation(
  overrides: Partial<SidecarAllocation> = {},
): SidecarAllocation {
  return {
    id: "alloc-1",
    anchorRunId: "run-anchor",
    tenantId: "tenant-1",
    provisionerId: "test",
    provisionerApiVersion: 2,
    provisionerBindingFingerprint: "test:v1",
    adapterManifestDigest: NO_MANIFEST_DIGEST,
    maxDisconnectedMs: 900_000,
    status: "pending",
    generation: 0,
    nextAttemptAt: NOW,
    ensureAttempts: 0,
    destroyAttempts: 0,
    deploymentCleanupConfirmed: false,
    providerHoldReleased: false,
    createdAt: NOW,
    updatedAt: NOW,
    ...overrides,
  };
}

type AllocationStore = SidecarAllocationReconcilerDeps["allocationStore"];

function fakeStore(overrides: Partial<AllocationStore> = {}): AllocationStore {
  const notUsed = (name: string) => async () => {
    throw new Error(`unexpected store call: ${name}`);
  };
  return {
    beginReplacement: notUsed("beginReplacement"),
    failStoppedDeployment: notUsed("failStoppedDeployment"),
    beginRelease: notUsed("beginRelease"),
    beginUnrecoverableRelease: notUsed("beginUnrecoverableRelease"),
    bindInitialSidecar: notUsed("bindInitialSidecar"),
    bindReplacementSidecar: notUsed("bindReplacementSidecar"),
    claimNextReconcilable: async () => null,
    extendReconciliationLease: async () => true,
    failWithoutInfrastructure: notUsed("failWithoutInfrastructure"),
    getAnchorStandbyState: async () => null,
    listActive: async () => [],
    listForConnectionRepair: overrides.listActive ?? (async () => []),
    listProvisioningAttempts: async () => [],
    isReconciliationLeaseCurrent: async () => true,
    hasRunnableAnchor: async () => true,
    markAllocated: notUsed("markAllocated"),
    markConnectionLost: notUsed("markConnectionLost"),
    markConnectionReady: notUsed("markConnectionReady"),
    markDestroyFailed: notUsed("markDestroyFailed"),
    markReleased: notUsed("markReleased"),
    confirmDeploymentCleanup: async () => true,
    confirmProviderRelease: async () => true,
    recordCleanupConnection: notUsed("recordCleanupConnection"),
    resumeCleanupAfterDisconnect: async () => false,
    retireSidecar: async () => undefined,
    parkReconciliation: async () => true,
    rebindAfterEnsureRejection: notUsed("rebindAfterEnsureRejection"),
    recordProvisioningAttempt: async ({ attempt }) => [attempt],
    scheduleReconnectAfterHubStart: notUsed("scheduleReconnectAfterHubStart"),
    scheduleReconnectIfUnscheduled: notUsed("scheduleReconnectIfUnscheduled"),
    scheduleRetry: notUsed("scheduleRetry"),
    unlinkPausedDeployment: async () => "not_paused",
    wakeReconciliation: async () => true,
    ...overrides,
  };
}

function testProvisioner(
  overrides: Partial<SidecarProvisioner> = {},
): SidecarProvisioner {
  return {
    id: "test",
    apiVersion: 2,
    bindingFingerprint: "test:v1",
    capabilities: [],
    async ensure() {
      return { kind: "accepted" };
    },
    async destroy() {
      return { kind: "destroyed", cleanup: "confirmed" };
    },
    ...overrides,
  };
}

type Undeploy = SidecarAllocationReconcilerDeps["router"]["undeployAllocation"];

// These doubles model a request already handed to the sidecar transport.
function sentUndeploy(response: Undeploy): Undeploy {
  return (...args) => {
    args[4]();
    return response(...args);
  };
}

function deps(args: {
  store: AllocationStore;
  provisioner?: SidecarProvisioner;
  /** Registered after `provisioner`, for a chooser to move to. */
  otherProvisioners?: readonly SidecarProvisioner[];
  chooser?: SidecarProvisionerChooser;
  placementPolicy?: SidecarAllocationReconcilerDeps["resolvePlacementPolicy"];
  deploymentFor?: SidecarAllocationReconcilerDeps["resolveDeploymentFor"];
  fences?: [string, number][];
  retired?: [string, number][];
  ready?: boolean;
  /** The binding attaches only once its sidecar is synced. */
  readyOnlyAfterSync?: boolean;
  synced?: string[];
  /** Sidecar syncs and readiness checks, in the order they ran. */
  checks?: string[];
  readyError?: Error;
  waitError?: Error;
  /** Why the sidecar reported the deployment stopped on its own, if it did. */
  reportedStop?: string;
  adapterManifest?: SidecarAllocationReconcilerDeps["adapterManifest"];
  onReady?: (row: SidecarAllocation) => Promise<void>;
  classifyParkedRun?: SidecarAllocationReconcilerDeps["classifyParkedRun"];
}): SidecarAllocationReconcilerDeps {
  const provisioner = args.provisioner ?? testProvisioner();
  let syncedOnce = false;
  const cleanupConnection = {};
  return {
    allocationStore: args.store,
    plugins: createSidecarPluginRegistry({
      provisioners: [provisioner, ...(args.otherProvisioners ?? [])],
      ...(args.chooser !== undefined ? { chooser: args.chooser } : {}),
    }),
    resolvePlacementPolicy:
      args.placementPolicy ??
      (async () => ({ tenantPolicies: [], workflowRules: [] })),
    resolveDeploymentFor:
      args.deploymentFor ?? (async () => ({ principalId: "prn_deployer" })),
    router: {
      waitForSidecarInventory: async () => undefined,
      getCleanupConnection: () =>
        args.ready === false ? undefined : cleanupConnection,
      undeployAllocation: sentUndeploy(async () => undefined),
      fenceAllocation(id, generation) {
        args.fences?.push([id, generation]);
      },
      retireAllocation({ allocationId, generation }) {
        args.retired?.push([allocationId, generation]);
      },
      isAllocatedSidecarReady: async () => {
        args.checks?.push("ready");
        if (args.readyError !== undefined) throw args.readyError;
        if (args.readyOnlyAfterSync === true) return syncedOnce;
        return args.ready ?? true;
      },
      waitForAllocatedSidecar: async () => {
        if (args.waitError !== undefined) throw args.waitError;
      },
      holdsAllocatedBinding: () =>
        args.readyOnlyAfterSync === true ? syncedOnce : true,
      reportedDeploymentFailure: () => args.reportedStop,
      syncSidecar: async (sidecarId) => {
        syncedOnce = true;
        args.synced?.push(sidecarId);
        args.checks?.push(`sync:${sidecarId}`);
      },
    },
    hubWebSocketUrl: "wss://hub.example/ws/sidecar",
    ...(args.adapterManifest !== undefined
      ? { adapterManifest: args.adapterManifest }
      : {}),
    ...(args.onReady !== undefined ? { onReady: args.onReady } : {}),
    ...(args.classifyParkedRun !== undefined
      ? { classifyParkedRun: args.classifyParkedRun }
      : {}),
    now: () => NOW,
    createSidecarId: () => "sc-new",
    createToken: () => "token-new",
    createLeaseId: () => "lease-1",
  };
}

describe("createSidecarAllocationReconciler", () => {
  async function reconcileThroughProviderGrace(
    options: SidecarAllocationReconcilerDeps,
  ) {
    let at = NOW;
    const reconciler = createSidecarAllocationReconciler({
      ...options,
      now: () => at,
    });
    await reconciler.reconcileNext();
    at = new Date(NOW.getTime() + 300_000);
    await reconciler.reconcileNext();
  }

  function releasingState() {
    const state = {
      row: allocation({
        status: "releasing",
        generation: 2,
        ensureAcceptedGeneration: 1,
        sidecarId: "sc-shared",
      }),
    };
    const store = fakeStore({
      claimNextReconcilable: async () =>
        state.row.status === "releasing" ? state.row : null,
      listActive: async () => [state.row],
      confirmDeploymentCleanup: async () => {
        const { connectDeadline: _deadline, ...row } = state.row;
        state.row = { ...row, deploymentCleanupConfirmed: true };
        return true;
      },
      confirmProviderRelease: async () => {
        state.row = { ...state.row, providerHoldReleased: true };
        return true;
      },
      scheduleRetry: async ({ nextAttemptAt, attempt, failure }) => {
        state.row = {
          ...state.row,
          ...(failure !== undefined
            ? { failureCode: failure.code, failureMessage: failure.message }
            : {}),
          nextAttemptAt,
          destroyAttempts:
            state.row.destroyAttempts + (attempt === "destroy" ? 1 : 0),
        };
        return state.row;
      },
      recordCleanupConnection: async ({ connected, now = NOW }) => {
        const { connectDeadline, ...row } = state.row;
        state.row = connected
          ? row
          : {
              ...row,
              connectDeadline:
                connectDeadline ??
                new Date(now.getTime() + row.maxDisconnectedMs),
            };
        return state.row;
      },
      markDestroyFailed: async ({ code, message, countAttempt }) => {
        const {
          nextAttemptAt: _next,
          connectDeadline: _deadline,
          ...row
        } = state.row;
        state.row = {
          ...row,
          status: "destroy_failed",
          failureCode: code,
          failureMessage: message,
          destroyAttempts:
            row.destroyAttempts + (countAttempt === false ? 0 : 1),
        };
        return state.row;
      },
      resumeCleanupAfterDisconnect: async (
        allocationId,
        generation,
        parked,
      ) => {
        const parkedWait =
          parked !== undefined &&
          state.row.status === "releasing" &&
          state.row.connectDeadline?.getTime() === parked.deadline.getTime() &&
          state.row.nextAttemptAt?.getTime() === parked.deadline.getTime() &&
          state.row.destroyAttempts === parked.destroyAttempts &&
          (state.row.reconciliationLeaseExpiresAt === undefined ||
            state.row.reconciliationLeaseExpiresAt <= NOW);
        if (
          state.row.id !== allocationId ||
          state.row.generation !== generation ||
          (!parkedWait &&
            (state.row.status !== "destroy_failed" ||
              state.row.failureCode !==
                SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE))
        )
          return false;
        const { connectDeadline: _deadline, ...row } = state.row;
        state.row = { ...row, status: "releasing", nextAttemptAt: NOW };
        return true;
      },
      wakeReconciliation: async (
        _id,
        _generation,
        { connected = false, preserveRetryBackoff = false } = {},
      ) => {
        if (state.row.status !== "releasing") return false;
        const { connectDeadline, ...row } = state.row;
        state.row = {
          ...row,
          ...(!connected && connectDeadline !== undefined
            ? { connectDeadline }
            : {}),
          nextAttemptAt:
            preserveRetryBackoff &&
            row.destroyAttempts > 0 &&
            row.nextAttemptAt !== undefined &&
            row.nextAttemptAt.getTime() !== connectDeadline?.getTime()
              ? row.nextAttemptAt
              : NOW,
        };
        return true;
      },
      markReleased: async () => {
        state.row = { ...state.row, status: "released" };
        return state.row;
      },
    });
    return { state, store };
  }

  test.each([
    "outage",
    "retryable rejection",
    "permanent rejection",
    "missing",
  ])(
    "a released provider hold survives %s and restart while disconnected cleanup waits",
    async (failure) => {
      const { state, store } = releasingState();
      let at = NOW;
      let providerFailed = false;
      let connection: object | undefined = undefined;
      let destroys = 0;
      let undeploys = 0;
      const claim = store.claimNextReconcilable;
      store.claimNextReconcilable = async (args) =>
        state.row.nextAttemptAt !== undefined && state.row.nextAttemptAt <= at
          ? claim(args)
          : null;
      const provisioner = testProvisioner({
        destroy: async () => {
          destroys++;
          if (!providerFailed)
            return { kind: "destroyed", cleanup: "required" };
          if (failure === "outage") throw new Error("Provider API unavailable");
          return {
            kind: "rejected",
            code: "provider_unavailable",
            message: "Provider unavailable",
            retryable: failure !== "permanent rejection",
          };
        },
      });
      const options = {
        ...deps({ store, provisioner }),
        now: () => at,
        maxCleanupAttempts: 1,
      };
      options.plugins.getProvisioner = () =>
        providerFailed && failure === "missing" ? null : provisioner;
      options.router.getCleanupConnection = () => connection;
      options.router.undeployAllocation = sentUndeploy(async () => {
        undeploys++;
      });
      await createSidecarAllocationReconciler(options).reconcileNext();
      const deadline = state.row.connectDeadline;
      if (deadline === undefined)
        throw new Error("Expected a cleanup deadline");
      expect(state.row.providerHoldReleased).toBe(true);

      providerFailed = true;
      at = deadline;
      const restarted = createSidecarAllocationReconciler(options);
      await restarted.initialize();
      expect(await restarted.reconcileNext()).toBe(true);
      expect(state.row).toMatchObject({
        status: "destroy_failed",
        failureCode: SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
        destroyAttempts: 0,
        providerHoldReleased: true,
      });
      const destroysBeforeReconnect = destroys;
      connection = {};
      await restarted.handleConnected({
        allocationId: state.row.id,
        generation: state.row.generation,
      });
      expect(await restarted.reconcileNext()).toBe(true);
      expect(undeploys).toBe(1);
      expect(destroys).toBe(destroysBeforeReconnect);
      expect(state.row.status).toBe("released");
    },
  );

  test("a released hold still permits provider confirmation of disconnected removal", async () => {
    const { state, store } = releasingState();
    state.row = { ...state.row, providerHoldReleased: true };
    let destroys = 0;
    await createSidecarAllocationReconciler(
      deps({
        store,
        ready: false,
        provisioner: testProvisioner({
          destroy: async () => {
            destroys++;
            return { kind: "destroyed", cleanup: "confirmed" };
          },
        }),
      }),
    ).reconcileNext();
    expect(destroys).toBe(1);
    expect(state.row).toMatchObject({
      status: "released",
      providerHoldReleased: true,
      deploymentCleanupConfirmed: true,
      destroyAttempts: 0,
    });
  });

  test("a released hold does not exempt failed undeploys from the cleanup budget", async () => {
    const { state, store } = releasingState();
    state.row = { ...state.row, providerHoldReleased: true };
    const options = deps({
      store,
      provisioner: testProvisioner({
        destroy: async () => {
          throw new Error("Provider API unavailable");
        },
      }),
    });
    options.router.undeployAllocation = sentUndeploy(async () => {
      throw new Error("Undeploy failed");
    });
    await createSidecarAllocationReconciler({
      ...options,
      maxCleanupAttempts: 1,
    }).reconcileNext();
    expect(state.row).toMatchObject({
      status: "destroy_failed",
      failureCode: SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE,
      destroyAttempts: 1,
      providerHoldReleased: true,
    });
  });

  test.each([
    "missing provider",
    "provider binding mismatch",
    "retryable rejection",
    "missing acknowledgement",
    "exhaustion",
    "provider exhaustion",
    "permanent rejection",
    "confirmed fallback",
  ])(
    "logs cleanup failure without recording a transient workflow error for %s",
    async (scenario) => {
      const saved = getConfig();
      if (saved === null) throw new Error("logging is not configured");
      const logs: { level: string; message: string }[] = [];
      configureSync({
        reset: true,
        sinks: {
          capture: (record) => {
            if (record.category.join(".") === "hub.sidecar-allocation")
              logs.push({
                level: record.level,
                message: record.message.join(""),
              });
          },
        },
        loggers: [
          {
            category: ["hub", "sidecar-allocation"],
            lowestLevel: "warning",
            sinks: ["capture"],
          },
          {
            category: ["logtape", "meta"],
            lowestLevel: "warning",
            sinks: ["capture"],
          },
        ],
      });
      try {
        const { state, store } = releasingState();
        state.row = {
          ...state.row,
          failureCode: "workflow_stop_failed",
          failureMessage: "original workflow cause",
        };
        const options = deps({
          store,
          provisioner: testProvisioner({
            destroy: async () =>
              scenario === "retryable rejection" ||
              scenario === "provider exhaustion" ||
              scenario === "permanent rejection"
                ? {
                    kind: "rejected",
                    code: "provider_refused",
                    message: "provider cannot remove its hold",
                    retryable: scenario !== "permanent rejection",
                  }
                : {
                    kind: "destroyed",
                    cleanup:
                      scenario === "confirmed fallback"
                        ? "confirmed"
                        : "required",
                  },
          }),
        });
        if (scenario === "missing provider")
          options.plugins.getProvisioner = () => null;
        else if (scenario === "provider binding mismatch")
          options.plugins.getProvisioner = () =>
            testProvisioner({ bindingFingerprint: "other-backend" });
        else if (
          scenario !== "retryable rejection" &&
          scenario !== "provider exhaustion" &&
          scenario !== "permanent rejection"
        )
          options.router.undeployAllocation = sentUndeploy(async () => {
            throw new Error("cleanup acknowledgement timed out");
          });
        const configured = {
          ...options,
          maxCleanupAttempts: scenario.includes("exhaustion") ? 1 : 10,
        };
        if (
          scenario === "missing provider" ||
          scenario === "provider binding mismatch"
        )
          await reconcileThroughProviderGrace(configured);
        else
          await createSidecarAllocationReconciler(configured).reconcileNext();
        const terminal =
          scenario.includes("exhaustion") ||
          scenario === "permanent rejection" ||
          scenario === "missing provider" ||
          scenario === "provider binding mismatch";
        expect(state.row.status).toBe(
          terminal
            ? "destroy_failed"
            : scenario === "confirmed fallback"
              ? "released"
              : "releasing",
        );
        if (!terminal) {
          expect(state.row.failureCode).toBe("workflow_stop_failed");
          expect(state.row.failureMessage).toBe("original workflow cause");
        }
        const message =
          scenario === "missing provider"
            ? "Provisioner test is missing from the plugin registry"
            : scenario === "provider binding mismatch"
              ? "has binding other-backend; this allocation requires binding test:v1"
              : scenario === "retryable rejection" ||
                  scenario === "provider exhaustion" ||
                  scenario === "permanent rejection"
                ? "provider cannot remove its hold"
                : "cleanup acknowledgement timed out";
        expect(
          logs.some(
            (log) =>
              log.level === (terminal ? "error" : "warning") &&
              log.message.includes(message) &&
              log.message.includes("alloc-1") &&
              log.message.includes("sc-shared") &&
              log.message.includes("generation 2"),
          ),
        ).toBe(true);
        if (terminal)
          expect(
            logs.some(
              (log) =>
                log.level === "error" &&
                log.message.includes("original workflow cause"),
            ),
          ).toBe(true);
        if (scenario === "provider exhaustion") {
          expect(state.row.deploymentCleanupConfirmed).toBe(true);
          expect(state.row.failureMessage).toContain(
            "Deployment removal is confirmed, but the provisioner hold remains unreleased",
          );
          expect(
            logs.some(({ message }) =>
              message.includes("sidecar_provisioner_release_failed"),
            ),
          ).toBe(true);
          expect(
            logs.some(({ message }) =>
              message.includes(SIDECAR_CLEANUP_UNCONFIRMED_FAILURE_CODE),
            ),
          ).toBe(false);
        }
      } finally {
        configureSync({ reset: true, ...saved });
      }
    },
  );

  test.each(["missing", "binding mismatch"])(
    "fails a %s provisioner after its grace and does not resume when it returns",
    async (unavailable) => {
      const { state, store } = releasingState();
      state.row = {
        ...state.row,
        destroyAttempts: 9,
      };
      let restored = false;
      let destroys = 0;
      let undeploys = 0;
      const provisioner = testProvisioner({
        destroy: async () => {
          destroys++;
          return { kind: "destroyed", cleanup: "required" };
        },
      });
      const options = deps({ store, provisioner });
      options.plugins.getProvisioner = () =>
        restored
          ? provisioner
          : unavailable === "missing"
            ? null
            : testProvisioner({ bindingFingerprint: "other-backend" });
      options.router.undeployAllocation = sentUndeploy(async () => {
        undeploys++;
      });
      await reconcileThroughProviderGrace(options);
      expect(state.row).toMatchObject({
        status: "destroy_failed",
        failureCode: "provisioner_unavailable",
        destroyAttempts: 9,
        deploymentCleanupConfirmed: true,
      });
      expect(state.row.nextAttemptAt).toBeUndefined();
      restored = true;
      const restarted = createSidecarAllocationReconciler(options);
      await restarted.initialize();
      await restarted.handleConnected({
        allocationId: state.row.id,
        generation: state.row.generation,
      });
      await restarted.repairUnscheduledConnections();
      expect(await restarted.reconcileNext()).toBe(false);
      expect(destroys).toBe(0);
      expect(undeploys).toBe(1);
    },
  );

  test("failed undeploys can exhaust cleanup during the provider grace period", async () => {
    const { state, store } = releasingState();
    state.row = { ...state.row, destroyAttempts: 9 };
    const options = deps({ store });
    options.plugins.getProvisioner = () => null;
    options.router.undeployAllocation = sentUndeploy(async () => {
      throw new Error("Local teardown failed");
    });
    await createSidecarAllocationReconciler(options).reconcileNext();
    expect(state.row).toMatchObject({
      status: "destroy_failed",
      destroyAttempts: 10,
      deploymentCleanupConfirmed: false,
      failureCode: SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE,
    });
    expect(state.row.failureMessage).toContain("Local teardown failed");
  });

  test("an expired provider grace fails disconnected cleanup without counting an unattempted operation", async () => {
    const { state, store } = releasingState();
    const options = deps({ store, ready: false });
    options.plugins.getProvisioner = () => null;
    await reconcileThroughProviderGrace(options);
    expect(state.row).toMatchObject({
      status: "destroy_failed",
      destroyAttempts: 0,
      deploymentCleanupConfirmed: false,
      failureCode: "provisioner_unavailable",
    });
    expect(state.row.nextAttemptAt).toBeUndefined();
  });

  test("releases an allocation that never had a sidecar without consulting its provider", async () => {
    const { state, store } = releasingState();
    state.row = allocation({ status: "releasing", generation: 1 });
    const retired: [string, number][] = [];
    const options = deps({ store, retired });
    options.plugins.getProvisioner = () => {
      throw new Error("provider unavailable");
    };
    options.router.syncSidecar = async () => {
      throw new Error("no sidecar to sync");
    };
    options.router.undeployAllocation = sentUndeploy(async () => {
      throw new Error("nothing to remove");
    });
    await createSidecarAllocationReconciler({
      ...options,
      maxCleanupAttempts: 1,
    }).reconcileNext();
    expect(state.row.status).toBe("released");
    expect(state.row.destroyAttempts).toBe(0);
    expect(retired).toEqual([[state.row.id, state.row.generation]]);
  });

  test("parks disconnected cleanup without spending attempts and resumes after a longer outage than the retry budget", async () => {
    const { state, store } = releasingState();
    let at = NOW;
    let connection: object | undefined = undefined;
    let destroys = 0;
    let undeploys = 0;
    const claim = store.claimNextReconcilable;
    store.claimNextReconcilable = async (args) =>
      state.row.nextAttemptAt !== undefined && state.row.nextAttemptAt <= at
        ? claim(args)
        : null;
    const options = {
      ...deps({
        store,
        provisioner: testProvisioner({
          destroy: async () => {
            destroys++;
            return { kind: "destroyed", cleanup: "required" };
          },
        }),
      }),
      now: () => at,
    };
    options.router.getCleanupConnection = () => connection;
    options.router.undeployAllocation = sentUndeploy(async () => {
      undeploys++;
    });
    let reconciler = createSidecarAllocationReconciler(options);
    await reconciler.reconcileNext();
    const deadline = new Date(NOW.getTime() + state.row.maxDisconnectedMs);
    expect(state.row).toMatchObject({
      status: "releasing",
      destroyAttempts: 0,
      connectDeadline: deadline,
      nextAttemptAt: deadline,
    });
    at = new Date(NOW.getTime() + 180_000);
    // Restart must preserve the original wait, even after ten ordinary retry
    // intervals would have exhausted cleanup's attempt budget.
    reconciler = createSidecarAllocationReconciler(options);
    await reconciler.initialize();
    expect(await reconciler.reconcileNext()).toBe(false);
    expect(destroys).toBe(1);
    expect(undeploys).toBe(0);
    connection = {};
    await reconciler.handleConnected({
      allocationId: state.row.id,
      generation: state.row.generation,
    });
    expect(await reconciler.reconcileNext()).toBe(true);
    expect(state.row.status).toBe("released");
    expect(undeploys).toBe(1);
  });

  test("a cleanup disconnect deadline survives repeated checks and fails without spending attempts", async () => {
    const { state, store } = releasingState();
    let at = NOW;
    const options = {
      ...deps({
        store,
        ready: false,
        provisioner: testProvisioner({
          destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
        }),
      }),
      now: () => at,
    };
    let reconciler = createSidecarAllocationReconciler(options);
    await reconciler.reconcileNext();
    const deadline = state.row.connectDeadline;
    if (deadline === undefined)
      throw new Error("Expected a cleanup wait deadline");
    at = new Date(NOW.getTime() + 180_000);
    await reconciler.reconcileNext();
    expect(state.row.connectDeadline).toEqual(deadline);
    expect(state.row.destroyAttempts).toBe(0);
    at = deadline;
    await reconciler.reconcileNext();
    expect(state.row).toMatchObject({
      status: "destroy_failed",
      destroyAttempts: 0,
      failureCode: SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
    });
    const fences: boolean[] = [];
    options.router.fenceAllocation = (_id, _generation, config) => {
      fences.push(config?.cleanup?.sidecarId === state.row.sidecarId);
    };
    reconciler = createSidecarAllocationReconciler(options);
    await reconciler.initialize();
    await reconciler.repairUnscheduledConnections();
    await reconciler.handleConnected({
      allocationId: state.row.id,
      generation: state.row.generation,
    });
    expect(await reconciler.reconcileNext()).toBe(false);
    expect(fences).toEqual([true]);
  });

  test.each([false, true])(
    "a reconnect during the cleanup parking write cannot be overwritten by its deadline (expired: %s)",
    async (expired) => {
      const { state, store } = releasingState();
      if (expired) state.row = { ...state.row, connectDeadline: NOW };
      const failures: unknown[] = [];
      const markFailed = store.markDestroyFailed;
      store.markDestroyFailed = async (args) => {
        failures.push(args);
        return markFailed(args);
      };
      const entering = Promise.withResolvers<undefined>();
      const resume = Promise.withResolvers<undefined>();
      const record = store.recordCleanupConnection;
      store.recordCleanupConnection = async (args) => {
        if (!args.connected) {
          entering.resolve(undefined);
          await resume.promise;
        }
        return record(args);
      };
      let connection: object | undefined = undefined;
      const options = deps({
        store,
        provisioner: testProvisioner({
          destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
        }),
      });
      options.router.getCleanupConnection = () => connection;
      const reconciler = createSidecarAllocationReconciler(options);
      const running = reconciler.reconcileNext();
      await entering.promise;
      connection = {};
      const connected = reconciler.handleConnected({
        allocationId: state.row.id,
        generation: state.row.generation,
      });
      resume.resolve(undefined);
      await Promise.all([running, connected]);
      expect(failures).toEqual([]);
      expect(state.row.nextAttemptAt).toEqual(NOW);
      expect(state.row.destroyAttempts).toBe(0);
      await reconciler.reconcileNext();
      expect(state.row.status).toBe("released");
    },
  );

  test("duplicate reconnects resume timed-out cleanup without resetting attempts or restarting work", async () => {
    const { state, store } = releasingState();
    state.row = {
      ...state.row,
      status: "destroy_failed",
      failureCode: SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
      destroyAttempts: 3,
    };
    let undeploys = 0;
    const options = deps({
      store,
      onReady: async () => {
        throw new Error("Failed workflow must not restart");
      },
      provisioner: testProvisioner({
        destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
      }),
    });
    options.router.undeployAllocation = sentUndeploy(async () => {
      undeploys++;
    });
    const reconciler = createSidecarAllocationReconciler(options);
    const target = {
      allocationId: state.row.id,
      generation: state.row.generation,
    };
    await Promise.all([
      reconciler.handleConnected(target),
      reconciler.handleConnected(target),
    ]);
    expect(state.row).toMatchObject({
      status: "releasing",
      destroyAttempts: 3,
    });
    expect(undeploys).toBe(0);
    await reconciler.reconcileNext();
    expect(undeploys).toBe(1);
    expect(state.row.status).toBe("released");
  });

  test("a reconnect during the cleanup timeout write resumes only after that write settles", async () => {
    const { state, store } = releasingState();
    state.row = { ...state.row, connectDeadline: NOW, destroyAttempts: 2 };
    const entered = Promise.withResolvers<undefined>();
    const finish = Promise.withResolvers<undefined>();
    const fail = store.markDestroyFailed;
    store.markDestroyFailed = async (args) => {
      entered.resolve(undefined);
      await finish.promise;
      return fail(args);
    };
    let connection: object | undefined = undefined;
    let undeploys = 0;
    const options = deps({
      store,
      provisioner: testProvisioner({
        destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
      }),
    });
    options.router.getCleanupConnection = () => connection;
    options.router.undeployAllocation = sentUndeploy(async () => {
      undeploys++;
    });
    const reconciler = createSidecarAllocationReconciler(options);
    const running = reconciler.reconcileNext();
    await entered.promise;
    connection = {};
    const connected = reconciler.handleConnected({
      allocationId: state.row.id,
      generation: state.row.generation,
    });
    finish.resolve(undefined);
    await Promise.all([running, connected]);
    expect(state.row).toMatchObject({
      status: "releasing",
      destroyAttempts: 2,
    });
    await reconciler.reconcileNext();
    expect(undeploys).toBe(1);
    expect(state.row.status).toBe("released");
  });

  test.each(["write failed", "reply lost"])(
    "repairs timed-out cleanup after a reconnect %s without socket bookkeeping",
    async (failure) => {
      const { state, store } = releasingState();
      state.row = {
        ...state.row,
        status: "destroy_failed",
        failureCode: SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
        destroyAttempts: 2,
      };
      const resume = store.resumeCleanupAfterDisconnect;
      let writes = 0;
      store.resumeCleanupAfterDisconnect = async (...args) => {
        if (++writes > 1) return resume(...args);
        if (failure === "reply lost") await resume(...args);
        throw new Error("Reconnect write failed");
      };
      const reconciler = createSidecarAllocationReconciler(deps({ store }));
      await expect(
        reconciler.handleConnected({
          allocationId: state.row.id,
          generation: state.row.generation,
        }),
      ).rejects.toThrow("Reconnect write failed");
      await reconciler.repairUnscheduledConnections();
      await reconciler.repairUnscheduledConnections();
      expect(writes).toBe(failure === "reply lost" ? 1 : 2);
      expect(state.row).toMatchObject({
        status: "releasing",
        destroyAttempts: 2,
      });
    },
  );

  test.each(["write failed", "reply lost"])(
    "repairs a parked release after its reconnect wake %s",
    async (failure) => {
      const { state, store } = releasingState();
      state.row = { ...state.row, destroyAttempts: 2 };
      let connection: object | undefined = undefined;
      let undeploys = 0;
      const options = deps({
        store,
        provisioner: testProvisioner({
          destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
        }),
      });
      options.router.getCleanupConnection = () => connection;
      options.router.undeployAllocation = sentUndeploy(async () => {
        undeploys++;
      });
      const reconciler = createSidecarAllocationReconciler(options);
      await reconciler.reconcileNext();
      const deadline = state.row.connectDeadline;
      expect(deadline).toEqual(
        new Date(NOW.getTime() + state.row.maxDisconnectedMs),
      );
      await reconciler.repairUnscheduledConnections();
      expect(state.row.nextAttemptAt).toEqual(deadline);
      const wake = store.wakeReconciliation;
      store.wakeReconciliation = async (...args) => {
        if (failure === "reply lost") await wake(...args);
        throw new Error("Wake write failed");
      };
      connection = {};
      await expect(
        reconciler.handleConnected({
          allocationId: state.row.id,
          generation: state.row.generation,
        }),
      ).rejects.toThrow("Wake write failed");
      await reconciler.repairUnscheduledConnections();
      await reconciler.repairUnscheduledConnections();
      expect(state.row).toMatchObject({
        status: "releasing",
        destroyAttempts: 2,
        nextAttemptAt: NOW,
      });
      expect(state.row.connectDeadline).toBeUndefined();
      expect(undeploys).toBe(0);
      await reconciler.reconcileNext();
      expect(undeploys).toBe(1);
      expect(state.row.status).toBe("released");
    },
  );

  test("a stale parked-release repair cannot replace a failed attempt's backoff", async () => {
    const { state, store } = releasingState();
    const deadline = new Date(NOW.getTime() + 900_000);
    state.row = {
      ...state.row,
      connectDeadline: deadline,
      nextAttemptAt: deadline,
    };
    store.listForConnectionRepair = async () => {
      const observed = state.row;
      state.row = {
        ...state.row,
        destroyAttempts: 1,
        nextAttemptAt: new Date(NOW.getTime() + 30_000),
      };
      return [observed];
    };
    const reconciler = createSidecarAllocationReconciler(deps({ store }));
    await reconciler.repairUnscheduledConnections();
    expect(state.row.destroyAttempts).toBe(1);
    expect(state.row.nextAttemptAt).toEqual(new Date(NOW.getTime() + 30_000));
  });

  test.each(["confirmed", "failed"] as const)(
    "a disconnected provider result remains %s instead of waiting for a connection",
    async (outcome) => {
      const { state, store } = releasingState();
      const options = deps({
        store,
        ready: false,
        provisioner: testProvisioner({
          destroy: async () => {
            if (outcome === "failed") throw new Error("Provider unavailable");
            return { kind: "destroyed", cleanup: "confirmed" };
          },
        }),
      });
      await createSidecarAllocationReconciler({
        ...options,
        maxCleanupAttempts: 1,
      }).reconcileNext();
      expect(state.row.status).toBe(
        outcome === "confirmed" ? "released" : "destroy_failed",
      );
      expect(state.row.destroyAttempts).toBe(outcome === "confirmed" ? 0 : 1);
      expect(state.row.connectDeadline).toBeUndefined();
    },
  );

  test("a failed undeploy still spends an attempt when its connection disappears", async () => {
    const { state, store } = releasingState();
    let connection: object | undefined = {};
    const options = deps({
      store,
      provisioner: testProvisioner({
        destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
      }),
    });
    options.router.getCleanupConnection = () => connection;
    options.router.undeployAllocation = sentUndeploy(async () => {
      connection = undefined;
      throw new Error("Connection lost before acknowledgement");
    });
    await createSidecarAllocationReconciler({
      ...options,
      maxCleanupAttempts: 1,
    }).reconcileNext();
    expect(state.row).toMatchObject({
      status: "destroy_failed",
      destroyAttempts: 1,
      failureCode: SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE,
    });
  });

  test("using a reconnected cleanup connection gives a later outage a fresh window without erasing failed attempts", async () => {
    const { state, store } = releasingState();
    let at = NOW;
    let connection: object | undefined = undefined;
    const options = {
      ...deps({
        store,
        provisioner: testProvisioner({
          destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
        }),
      }),
      now: () => at,
    };
    options.router.getCleanupConnection = () => connection;
    options.router.undeployAllocation = sentUndeploy(async () => {
      connection = undefined;
      throw new Error("Connection lost before acknowledgement");
    });
    const reconciler = createSidecarAllocationReconciler(options);
    await reconciler.reconcileNext();
    expect(state.row.connectDeadline).toEqual(
      new Date(NOW.getTime() + state.row.maxDisconnectedMs),
    );
    at = new Date(NOW.getTime() + 180_000);
    connection = {};
    await reconciler.handleConnected({
      allocationId: state.row.id,
      generation: state.row.generation,
    });
    await reconciler.reconcileNext();
    expect(state.row.destroyAttempts).toBe(1);
    expect(state.row.connectDeadline).toBeUndefined();
    at = new Date(at.getTime() + 30_000);
    await reconciler.reconcileNext();
    expect(state.row).toMatchObject({
      status: "releasing",
      destroyAttempts: 1,
      connectDeadline: new Date(at.getTime() + state.row.maxDisconnectedMs),
    });
  });

  test("a delayed connection wake cannot grant two cleanup attempts on the same socket", async () => {
    const { state, store } = releasingState();
    const events: string[] = [];
    const wake = store.wakeReconciliation;
    store.wakeReconciliation = async (...args) => {
      await new Promise<void>((resolve) => setImmediate(resolve));
      events.push("wake");
      return wake(...args);
    };
    const options = deps({
      store,
      provisioner: testProvisioner({
        destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
      }),
    });
    const reconciler = createSidecarAllocationReconciler({
      ...options,
      maxCleanupAttempts: 1,
    });
    let connected: Promise<void> | undefined;
    options.router.fenceAllocation = () => {
      connected ??= reconciler.handleConnected({
        allocationId: state.row.id,
        generation: state.row.generation,
      });
    };
    options.router.undeployAllocation = sentUndeploy(async () => {
      events.push("undeploy");
      throw new Error("cleanup failed");
    });
    await reconciler.reconcileNext();
    await connected;
    expect(events).toEqual(["wake", "undeploy"]);
    expect(state.row.status).toBe("destroy_failed");
    expect(state.row.destroyAttempts).toBe(1);
    expect(await reconciler.reconcileNext()).toBe(false);
  });

  test.each(["missing", "mismatched", "throwing", "permanent refusal"])(
    "stops the connected deployment before a %s provider can prevent release",
    async (failure) => {
      const { state, store } = releasingState();
      let running = true;
      let cleanups = 0;
      const provider = testProvisioner({
        bindingFingerprint:
          failure === "mismatched" ? "other-binding" : "test:v1",
        destroy: async () => {
          expect(running).toBe(false);
          if (failure === "throwing") throw new Error("provider down");
          return {
            kind: "rejected",
            code: "permission_denied",
            message: "provider denied release",
            retryable: false,
          };
        },
      });
      const options = deps({ store, provisioner: provider });
      options.plugins.getProvisioner = () => {
        expect(running).toBe(false);
        return failure === "missing" ? null : provider;
      };
      options.router.undeployAllocation = sentUndeploy(async () => {
        cleanups += 1;
        running = false;
      });
      const configured = { ...options, maxCleanupAttempts: 1 };
      if (failure === "missing" || failure === "mismatched")
        await reconcileThroughProviderGrace(configured);
      else await createSidecarAllocationReconciler(configured).reconcileNext();
      expect(running).toBe(false);
      expect(cleanups).toBe(1);
      expect(state.row.status).toBe("destroy_failed");
    },
  );

  // A provisioner's `retireIfIdle` from `destroy` relies on this order: the row
  // being destroyed must already read as removed.
  test("records connected cleanup as confirmed before calling destroy", async () => {
    const { state, store } = releasingState();
    let confirmedAtDestroy: boolean | undefined;
    const options = deps({
      store,
      provisioner: testProvisioner({
        destroy: async () => {
          confirmedAtDestroy = state.row.deploymentCleanupConfirmed;
          return { kind: "destroyed", cleanup: "required" };
        },
      }),
    });
    options.router.undeployAllocation = sentUndeploy(async () => undefined);
    await createSidecarAllocationReconciler(options).reconcileNext();
    expect(confirmedAtDestroy).toBe(true);
    expect(state.row.status).toBe("released");
  });

  test("still destroys the worker when connected cleanup fails", async () => {
    const { state, store } = releasingState();
    const calls: string[] = [];
    const options = deps({
      store,
      provisioner: testProvisioner({
        destroy: async () => {
          calls.push("destroy");
          return { kind: "destroyed", cleanup: "confirmed" };
        },
      }),
    });
    options.router.undeployAllocation = sentUndeploy(async () => {
      calls.push("cleanup");
      throw new Error("cleanup timed out");
    });
    await createSidecarAllocationReconciler(options).reconcileNext();
    expect(calls).toEqual(["cleanup", "destroy"]);
    expect(state.row.status).toBe("released");
  });

  test.each(["required", "throws"] as const)(
    "cleans a sidecar that appears during provider destruction when it %s",
    async (outcome) => {
      const { state, store } = releasingState();
      const reconnected = {};
      let connection: object | undefined = undefined;
      const calls: string[] = [];
      const options = deps({
        store,
        provisioner: testProvisioner({
          destroy: async () => {
            calls.push("destroy");
            connection = reconnected;
            if (outcome === "throws")
              throw new Error("provider failed after reconnect");
            return { kind: "destroyed", cleanup: "required" };
          },
        }),
      });
      options.router.getCleanupConnection = () => connection;
      options.router.undeployAllocation = sentUndeploy(
        async (_target, _timeout, _signal, expectedConnection) => {
          expect(expectedConnection).toBe(reconnected);
          calls.push("cleanup");
        },
      );
      await createSidecarAllocationReconciler({
        ...options,
        maxCleanupAttempts: 1,
      }).reconcileNext();
      expect(calls).toEqual(["destroy", "cleanup"]);
      expect(state.row.status).toBe(
        outcome === "required" ? "released" : "destroy_failed",
      );
    },
  );

  test("retries on a replacement connection during destroy without repeating the old connection", async () => {
    const { state, store } = releasingState();
    const original = {};
    const replacement = {};
    let connection = original;
    const attempted: object[] = [];
    const options = deps({
      store,
      provisioner: testProvisioner({
        destroy: async () => {
          connection = replacement;
          return { kind: "destroyed", cleanup: "required" };
        },
      }),
    });
    options.router.getCleanupConnection = () => connection;
    options.router.undeployAllocation = sentUndeploy(
      async (_target, _timeout, _signal, expectedConnection) => {
        attempted.push(expectedConnection);
        if (expectedConnection === original) throw new Error("connection lost");
      },
    );
    await createSidecarAllocationReconciler(options).reconcileNext();
    expect(attempted).toEqual([original, replacement]);
    expect(state.row.status).toBe("released");
  });

  test("exhausted cleanup stays fenced and unscheduled across restart and reconnect", async () => {
    const { state, store } = releasingState();
    const retired: [string, number][] = [];
    const fenced: boolean[] = [];
    const options = {
      ...deps({
        store,
        retired,
        provisioner: testProvisioner({
          destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
        }),
      }),
      maxCleanupAttempts: 2,
    };
    let confirmations = 0;
    let success = false;
    options.router.fenceAllocation = (_id, generation, options) => {
      expect(generation).toBe(state.row.generation);
      fenced.push(options?.cleanup?.sidecarId === state.row.sidecarId);
    };
    options.router.undeployAllocation = sentUndeploy(async () => {
      confirmations += 1;
      if (!success) throw new Error("no acknowledgement");
    });
    const before = createSidecarAllocationReconciler(options);
    await before.reconcileNext();
    expect(state.row.status).toBe("releasing");
    await before.reconcileNext();
    expect(state.row).toMatchObject({
      status: "destroy_failed",
      destroyAttempts: 2,
      failureCode: SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE,
    });
    expect(state.row.nextAttemptAt).toBeUndefined();
    expect(retired).toEqual([]);
    const after = createSidecarAllocationReconciler(options);
    await after.initialize();
    expect(fenced).toEqual([true, true, true]);
    expect(await after.reconcileNext()).toBe(false);
    expect(confirmations).toBe(2);

    const target = {
      allocationId: state.row.id,
      generation: state.row.generation,
    };
    for (const recovers of [false, true]) {
      success = recovers;
      await after.handleConnected(target);
      await after.repairUnscheduledConnections();
      expect(await after.reconcileNext()).toBe(false);
      expect(state.row).toMatchObject({
        status: "destroy_failed",
        destroyAttempts: 2,
      });
      expect(state.row.nextAttemptAt).toBeUndefined();
      expect(confirmations).toBe(2);
      expect(retired).toEqual([]);
    }
  });

  test.each(["write failed", "reply lost"])(
    "a failed cleanup wake preserves the scheduled retry when its %s",
    async (failure) => {
      const { state, store } = releasingState();
      let at = NOW;
      const claim = store.claimNextReconcilable;
      store.claimNextReconcilable = async (args) =>
        state.row.nextAttemptAt !== undefined && state.row.nextAttemptAt <= at
          ? claim(args)
          : null;
      const options = deps({
        store,
        provisioner: testProvisioner({
          destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
        }),
      });
      options.router.undeployAllocation = sentUndeploy(async () => {
        throw new Error("No cleanup acknowledgement");
      });
      const reconciler = createSidecarAllocationReconciler({
        ...options,
        maxCleanupAttempts: 2,
        now: () => at,
      });
      await reconciler.reconcileNext();
      const retryAt = state.row.nextAttemptAt;
      if (retryAt === undefined) throw new Error("Expected cleanup retry");
      const wake = store.wakeReconciliation;
      store.wakeReconciliation = async (...args) => {
        if (failure === "reply lost") await wake(...args);
        throw new Error("Cleanup wake failed");
      };
      await expect(
        reconciler.handleConnected({
          allocationId: state.row.id,
          generation: state.row.generation,
        }),
      ).rejects.toThrow("Cleanup wake failed");
      await reconciler.repairUnscheduledConnections();
      expect(state.row.nextAttemptAt).toEqual(retryAt);
      expect(await reconciler.reconcileNext()).toBe(false);
      at = retryAt;
      expect(await reconciler.reconcileNext()).toBe(true);
      expect(state.row).toMatchObject({
        status: "destroy_failed",
        destroyAttempts: 2,
      });
      expect(await reconciler.reconcileNext()).toBe(false);
    },
  );

  for (const phase of ["sync", "validation"] as const) {
    test.each(["error", "timeout"] as const)(
      `cleanup ${phase} failure before sending preserves the attempt budget: %s`,
      async (failure) => {
        const { state, store } = releasingState();
        state.row = { ...state.row, destroyAttempts: 9 };
        let at = NOW;
        const claim = store.claimNextReconcilable;
        store.claimNextReconcilable = async (args) =>
          state.row.nextAttemptAt !== undefined && state.row.nextAttemptAt <= at
            ? claim(args)
            : null;
        const options = deps({
          store,
          provisioner: testProvisioner({
            destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
          }),
        });
        const connection = {};
        let healthy = false;
        let sent = 0;
        const failPreparation = async (signal: AbortSignal) => {
          if (healthy) return;
          if (failure === "error")
            throw new SidecarIdentityValidationError(
              "alloc-1",
              2,
              new Error("Database unavailable"),
            );
          signal.throwIfAborted();
          await new Promise<void>((_resolve, reject) => {
            signal.addEventListener("abort", () => reject(signal.reason), {
              once: true,
            });
          });
        };
        options.router.getCleanupConnection = () =>
          phase === "sync" && !healthy ? undefined : connection;
        options.router.syncSidecar = async (_sidecarId, signal) => {
          if (signal === undefined) throw new Error("Expected cleanup signal");
          await failPreparation(signal);
        };
        options.router.undeployAllocation = async (
          _target,
          _timeout,
          signal,
          _connection,
          onSent,
        ) => {
          if (phase === "validation") await failPreparation(signal);
          onSent();
          sent++;
        };
        const reconciler = createSidecarAllocationReconciler({
          ...options,
          operationTimeoutMs: 50,
          now: () => at,
        });
        await reconciler.reconcileNext();
        expect(state.row).toMatchObject({
          status: "releasing",
          destroyAttempts: 9,
        });
        expect(state.row.nextAttemptAt?.getTime()).toBeGreaterThan(
          NOW.getTime(),
        );
        expect(sent).toBe(0);
        expect(await reconciler.reconcileNext()).toBe(false);
        at = new Date(NOW.getTime() + 240_000);
        healthy = true;
        await reconciler.handleConnected({
          allocationId: state.row.id,
          generation: state.row.generation,
        });
        expect(await reconciler.reconcileNext()).toBe(true);
        expect(state.row.status).toBe("released");
        expect(sent).toBe(1);
      },
    );
  }

  test.each([false, true])(
    "a disconnect preserves preparation grace while allowing cleanup to recover: %s",
    async (recovers) => {
      const { state, store } = releasingState();
      let at = NOW;
      let connection: object | undefined = {};
      let preparationFails = true;
      let sent = 0;
      const claim = store.claimNextReconcilable;
      store.claimNextReconcilable = async (args) =>
        state.row.nextAttemptAt !== undefined && state.row.nextAttemptAt <= at
          ? claim(args)
          : null;
      const options = deps({
        store,
        provisioner: testProvisioner({
          destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
        }),
      });
      options.router.getCleanupConnection = () => connection;
      options.router.undeployAllocation = async (
        _target,
        _timeout,
        _signal,
        _connection,
        onSent,
      ) => {
        if (preparationFails) throw new Error("Identity lookup unavailable");
        onSent();
        sent++;
      };
      const reconciler = createSidecarAllocationReconciler({
        ...options,
        now: () => at,
      });
      await reconciler.reconcileNext();
      at = new Date(NOW.getTime() + 240_000);
      connection = undefined;
      await reconciler.reconcileNext();
      const disconnectDeadline = new Date(
        at.getTime() + state.row.maxDisconnectedMs,
      );
      expect(state.row.nextAttemptAt).toEqual(disconnectDeadline);
      // Expired preparation grace does not shorten an ongoing disconnect wait.
      at = new Date(NOW.getTime() + 480_000);
      await reconciler.repairUnscheduledConnections();
      expect(await reconciler.reconcileNext()).toBe(false);
      expect(state.row.connectDeadline).toEqual(disconnectDeadline);
      connection = {};
      preparationFails = !recovers;
      await reconciler.handleConnected({
        allocationId: state.row.id,
        generation: state.row.generation,
      });
      expect(await reconciler.reconcileNext()).toBe(true);
      expect(state.row.status).toBe(recovers ? "released" : "destroy_failed");
      expect(state.row.destroyAttempts).toBe(0);
      expect(sent).toBe(recovers ? 1 : 0);
      if (!recovers) {
        expect(state.row.failureCode).toBe(
          SIDECAR_CLEANUP_PREPARATION_TIMEOUT_FAILURE_CODE,
        );
        expect(state.row.deploymentCleanupConfirmed).toBe(false);
      }
    },
  );

  test("sending an undeploy ends the preparation grace even when its acknowledgement fails", async () => {
    const { state, store } = releasingState();
    let at = NOW;
    let preparationFails = true;
    const options = deps({
      store,
      provisioner: testProvisioner({
        destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
      }),
    });
    options.router.undeployAllocation = async (
      _target,
      _timeout,
      _signal,
      _connection,
      onSent,
    ) => {
      if (preparationFails) throw new Error("Identity lookup unavailable");
      onSent();
      throw new Error("Acknowledgement lost");
    };
    const reconciler = createSidecarAllocationReconciler({
      ...options,
      now: () => at,
    });
    await reconciler.reconcileNext();
    at = new Date(NOW.getTime() + 240_000);
    preparationFails = false;
    await reconciler.reconcileNext();
    expect(state.row.destroyAttempts).toBe(1);

    at = new Date(NOW.getTime() + 330_000);
    preparationFails = true;
    await reconciler.reconcileNext();
    expect(state.row).toMatchObject({
      status: "releasing",
      destroyAttempts: 1,
    });
    at = new Date(NOW.getTime() + 630_000);
    await reconciler.reconcileNext();
    expect(state.row).toMatchObject({
      status: "destroy_failed",
      failureCode: SIDECAR_CLEANUP_PREPARATION_TIMEOUT_FAILURE_CODE,
      destroyAttempts: 1,
    });
  });

  test("a Hub restart gives cleanup preparation a fresh grace period", async () => {
    const { state, store } = releasingState();
    let at = NOW;
    const options = {
      ...deps({
        store,
        ready: false,
        provisioner: testProvisioner({
          destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
        }),
      }),
      now: () => at,
    };
    options.router.syncSidecar = async () => {
      throw new Error("Binding lookup unavailable");
    };
    await createSidecarAllocationReconciler(options).reconcileNext();
    at = new Date(NOW.getTime() + 240_000);
    const restarted = createSidecarAllocationReconciler(options);
    await restarted.initialize();
    await restarted.reconcileNext();
    at = new Date(NOW.getTime() + 300_000);
    await restarted.reconcileNext();
    expect(state.row).toMatchObject({
      status: "releasing",
      destroyAttempts: 0,
    });
    at = new Date(NOW.getTime() + 540_000);
    await restarted.reconcileNext();
    expect(state.row).toMatchObject({
      status: "destroy_failed",
      failureCode: SIDECAR_CLEANUP_PREPARATION_TIMEOUT_FAILURE_CODE,
      destroyAttempts: 0,
    });
  });

  test("an attached cleanup connection does not wait for a binding sync", async () => {
    const { state, store } = releasingState();
    const options = deps({ store });
    let syncs = 0;
    options.router.syncSidecar = async () => {
      syncs++;
      throw new Error("Unrelated frame queue is blocked");
    };
    await createSidecarAllocationReconciler(options).reconcileNext();
    expect(syncs).toBe(0);
    expect(state.row.status).toBe("released");
  });

  test("an outer cleanup timeout after sending spends an attempt", async () => {
    const { state, store } = releasingState();
    state.row = { ...state.row, destroyAttempts: 9 };
    const options = deps({
      store,
      provisioner: testProvisioner({
        destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
      }),
    });
    let sends = 0;
    options.router.undeployAllocation = sentUndeploy(
      async (_target, _timeout, signal) => {
        sends++;
        await new Promise<void>((_resolve, reject) => {
          signal.addEventListener("abort", () => reject(signal.reason), {
            once: true,
          });
        });
      },
    );
    await createSidecarAllocationReconciler({
      ...options,
      operationTimeoutMs: 50,
    }).reconcileNext();
    expect(sends).toBe(1);
    expect(state.row).toMatchObject({
      status: "destroy_failed",
      destroyAttempts: 10,
    });
  });

  test("a later preparation failure cannot erase an earlier failed undeploy", async () => {
    const { state, store } = releasingState();
    state.row = { ...state.row, destroyAttempts: 9 };
    const original = {};
    let connection = original;
    const options = deps({
      store,
      provisioner: testProvisioner({
        destroy: async () => {
          connection = {};
          return { kind: "destroyed", cleanup: "required" };
        },
      }),
    });
    options.router.getCleanupConnection = () => connection;
    options.router.undeployAllocation = async (
      _target,
      _timeout,
      _signal,
      expected,
      onSent,
    ) => {
      if (expected !== original) throw new Error("Identity lookup failed");
      onSent();
      throw new Error("Sidecar refused removal");
    };
    await createSidecarAllocationReconciler(options).reconcileNext();
    expect(state.row).toMatchObject({
      status: "destroy_failed",
      destroyAttempts: 10,
    });
    expect(state.row.failureMessage).toContain("Sidecar refused removal");
  });

  test.each(["throws", "rejects"] as const)(
    "provider failure still spends an attempt when sidecar preparation fails: %s",
    async (outcome) => {
      const { state, store } = releasingState();
      state.row = { ...state.row, destroyAttempts: 9 };
      const options = deps({
        store,
        provisioner: testProvisioner({
          destroy: async () => {
            if (outcome === "throws") throw new Error("Provider unavailable");
            return {
              kind: "rejected",
              retryable: true,
              code: "provider_error",
              message: "Provider unavailable",
            };
          },
        }),
      });
      options.router.undeployAllocation = async () => {
        throw new Error("Identity lookup failed before sending");
      };
      await createSidecarAllocationReconciler(options).reconcileNext();
      expect(state.row).toMatchObject({
        status: "destroy_failed",
        destroyAttempts: 10,
      });
      expect(state.row.failureMessage).toContain("Provider unavailable");
    },
  );

  test("a cleanup deadline after sync fences the queued connection selection", async () => {
    const { state, store } = releasingState();
    state.row = { ...state.row, providerHoldReleased: true };
    const expired = Promise.withResolvers<undefined>();
    const wake = store.wakeReconciliation;
    store.wakeReconciliation = async (...args) => {
      await expired.promise;
      return wake(...args);
    };
    const options = deps({ store });
    options.plugins.getProvisioner = () => null;
    const reconciler = createSidecarAllocationReconciler({
      ...options,
      maxCleanupAttempts: 1,
      operationTimeoutMs: 50,
    });
    let connected: Promise<void> | undefined;
    let undeploys = 0;
    let connection: object | undefined;
    options.router.getCleanupConnection = () => connection;
    options.router.syncSidecar = async (_sidecarId, signal) => {
      if (signal === undefined) throw new Error("Expected cleanup signal");
      // Sync finishes, but connection selection must wait for this wake write.
      signal.addEventListener("abort", () => expired.resolve(undefined), {
        once: true,
      });
      connection = {};
      connected = reconciler.handleConnected({
        allocationId: state.row.id,
        generation: state.row.generation,
      });
    };
    options.router.undeployAllocation = sentUndeploy(async () => {
      undeploys++;
    });
    try {
      await reconciler.reconcileNext();
      await connected;
      expect(undeploys).toBe(0);
      expect(state.row.destroyAttempts).toBe(0);
      expect(state.row.status).toBe("releasing");
    } finally {
      expired.resolve(undefined);
    }
  });

  test("a failing cleanup sync preserves the wake of a replacement connection", async () => {
    const { state, store } = releasingState();
    state.row = { ...state.row, providerHoldReleased: true };
    const claim = store.claimNextReconcilable;
    store.claimNextReconcilable = async (args) =>
      state.row.nextAttemptAt !== undefined && state.row.nextAttemptAt <= NOW
        ? claim(args)
        : null;
    const options = deps({ store });
    options.plugins.getProvisioner = () => null;
    let connection: object | undefined;
    let syncs = 0;
    let undeploys = 0;
    const reconciler = createSidecarAllocationReconciler({
      ...options,
      maxCleanupAttempts: 2,
    });
    options.router.getCleanupConnection = () => connection;
    options.router.syncSidecar = async () => {
      if (++syncs !== 1) return;
      connection = {};
      await reconciler.handleConnected({
        allocationId: state.row.id,
        generation: state.row.generation,
      });
      throw new Error("The previous connection's binding lookup failed");
    };
    options.router.undeployAllocation = sentUndeploy(async () => {
      undeploys++;
    });
    await reconciler.reconcileNext();
    expect(state.row).toMatchObject({
      status: "releasing",
      destroyAttempts: 0,
      nextAttemptAt: NOW,
    });
    await reconciler.reconcileNext();
    expect(undeploys).toBe(1);
    expect(state.row).toMatchObject({
      status: "released",
      destroyAttempts: 0,
      deploymentCleanupConfirmed: true,
    });
    expect(await reconciler.reconcileNext()).toBe(false);
  });

  for (const accepted of [false, true]) {
    test.each([1, 2])(
      `a reconnect during provider failure does not repeat confirmed copy cleanup, accepted = ${String(accepted)}, budget = %s`,
      async (maxCleanupAttempts) => {
        const { state, store } = releasingState();
        let at = NOW;
        if (!accepted) {
          const { ensureAcceptedGeneration: _accepted, ...row } = state.row;
          state.row = { ...row, deploymentCleanupConfirmed: true };
        }
        const claim = store.claimNextReconcilable;
        store.claimNextReconcilable = async (args) =>
          state.row.nextAttemptAt !== undefined && state.row.nextAttemptAt <= at
            ? claim(args)
            : null;
        let destroys = 0;
        let undeploys = 0;
        const target = {
          allocationId: state.row.id,
          generation: state.row.generation,
        };
        const options = deps({
          store,
          provisioner: testProvisioner({
            async destroy() {
              destroys++;
              if (destroys === 1) await reconciler.handleConnected(target);
              return {
                kind: "rejected",
                code: "provider_unavailable",
                message: "Provider unavailable",
                retryable: true,
              };
            },
          }),
        });
        options.router.undeployAllocation = sentUndeploy(async () => {
          undeploys++;
        });
        const reconciler = createSidecarAllocationReconciler({
          ...options,
          maxCleanupAttempts,
          now: () => at,
        });
        await reconciler.reconcileNext();
        expect(state.row.destroyAttempts).toBe(1);
        if (maxCleanupAttempts === 1) {
          expect(state.row.status).toBe("destroy_failed");
          expect(state.row.nextAttemptAt).toBeUndefined();
        } else {
          expect(state.row.status).toBe("releasing");
          expect(state.row.nextAttemptAt?.getTime()).toBeGreaterThan(
            NOW.getTime(),
          );
        }
        expect(await reconciler.reconcileNext()).toBe(false);
        expect(destroys).toBe(1);
        expect(undeploys).toBe(accepted ? 1 : 0);

        // Reconnect preserves backoff and cannot reopen exhausted cleanup.
        await reconciler.handleConnected(target);
        expect(await reconciler.reconcileNext()).toBe(false);
        at = new Date(NOW.getTime() + 1_000);
        expect(await reconciler.reconcileNext()).toBe(maxCleanupAttempts > 1);
        expect(destroys).toBe(maxCleanupAttempts);
        expect(state.row).toMatchObject({
          status: "destroy_failed",
          destroyAttempts: maxCleanupAttempts,
        });
        expect(await reconciler.reconcileNext()).toBe(false);
      },
    );
  }

  test.each(["releasing", "replacing"] as const)(
    "provider grace preserves a reconnect before the retry write while %s",
    async (status) => {
      const { state, store } = releasingState();
      state.row = { ...state.row, status };
      store.claimNextReconcilable = async () =>
        state.row.status === status &&
        state.row.nextAttemptAt !== undefined &&
        state.row.nextAttemptAt <= NOW
          ? state.row
          : null;
      store.wakeReconciliation = async () => {
        state.row = { ...state.row, nextAttemptAt: NOW };
        return true;
      };
      const retries: Parameters<AllocationStore["scheduleRetry"]>[0][] = [];
      const schedule = store.scheduleRetry;
      store.scheduleRetry = async (args) => {
        retries.push(args);
        return schedule(args);
      };
      let connection: object | undefined;
      let connected: Promise<void> | undefined;
      let undeploys = 0;
      const options = deps({ store });
      options.router.getCleanupConnection = () => connection;
      options.router.undeployAllocation = sentUndeploy(async () => {
        undeploys++;
      });
      options.plugins.getProvisioner = () => {
        if (connected === undefined) {
          connection = {};
          connected = reconciler.handleConnected({
            allocationId: state.row.id,
            generation: state.row.generation,
          });
        }
        return null;
      };
      const reconciler = createSidecarAllocationReconciler(options);

      await reconciler.reconcileNext();
      await connected;
      expect(state.row.nextAttemptAt).toEqual(NOW);
      expect(retries[0]?.minimumDelayMs).toBeUndefined();
      expect(undeploys).toBe(0);
      expect(await reconciler.reconcileNext()).toBe(true);
      expect(undeploys).toBe(1);
      expect(state.row).toMatchObject({
        status,
        deploymentCleanupConfirmed: true,
        destroyAttempts: 0,
      });
      expect(retries[1]?.minimumDelayMs).toBe(30_000);
      expect(await reconciler.reconcileNext()).toBe(false);
    },
  );

  test.each(["before", "during", "after", "closed", "none"] as const)(
    "counted cleanup preserves backoff across reconnect timing: %s",
    async (when) => {
      const { state, store } = releasingState();
      state.row = { ...state.row, providerHoldReleased: true };
      const writing = Promise.withResolvers<undefined>();
      const allowWrite = Promise.withResolvers<undefined>();
      if (when === "during" || when === "closed") {
        const schedule = store.scheduleRetry;
        store.scheduleRetry = async (args) => {
          writing.resolve(undefined);
          await allowWrite.promise;
          return schedule(args);
        };
      }
      const options = {
        ...deps({
          store,
          provisioner: testProvisioner({
            destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
          }),
        }),
        maxCleanupAttempts: 10,
      };
      const reconciler = createSidecarAllocationReconciler(options);
      const target = {
        allocationId: state.row.id,
        generation: state.row.generation,
      };
      let connection: object | undefined = {};
      let connectedBefore: Promise<void> | undefined;
      options.router.getCleanupConnection = () => connection;
      options.router.holdsAllocatedBinding = () => false;
      if (when === "before")
        options.plugins.getProvisioner = () => {
          // Arrive after the last cleanup request, leaving this connection unused.
          connection = {};
          connectedBefore = reconciler.handleConnected(target);
          return null;
        };
      let attempts = 0;
      options.router.undeployAllocation = sentUndeploy(async () => {
        attempts++;
        throw new Error("connection changed");
      });
      const running = reconciler.reconcileNext();
      if (when === "during" || when === "closed") {
        await writing.promise;
        connection = {};
        const connected = reconciler.handleConnected(target);
        if (when === "closed") connection = undefined;
        allowWrite.resolve(undefined);
        await connected;
      }
      await running;
      await connectedBefore;
      if (when === "after") {
        connection = {};
        await reconciler.handleConnected(target);
      }
      expect(state.row).toMatchObject({
        status: "releasing",
        destroyAttempts: 1,
      });
      expect(attempts).toBe(1);
      expect(state.row.nextAttemptAt).toEqual(new Date(NOW.getTime() + 1_000));
    },
  );

  test.each(["before", "during"])(
    "a reconnect %s the final failure write cannot reopen exhausted cleanup",
    async (when) => {
      const { state, store } = releasingState();
      const writing = Promise.withResolvers<undefined>();
      const allowWrite = Promise.withResolvers<undefined>();
      if (when === "during") {
        const markFailed = store.markDestroyFailed;
        store.markDestroyFailed = async (args) => {
          writing.resolve(undefined);
          await allowWrite.promise;
          return markFailed(args);
        };
      }
      const options = {
        ...deps({
          store,
          provisioner: testProvisioner({
            destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
          }),
        }),
        maxCleanupAttempts: 1,
      };
      const reconciler = createSidecarAllocationReconciler(options);
      let connection = {};
      let connectedBefore: Promise<void> | undefined;
      options.router.getCleanupConnection = () => connection;
      if (when === "before")
        options.plugins.getProvisioner = () => {
          if (connectedBefore === undefined) {
            connection = {};
            connectedBefore = reconciler.handleConnected({
              allocationId: state.row.id,
              generation: state.row.generation,
            });
          }
          return null;
        };
      options.router.undeployAllocation = sentUndeploy(async () => {
        throw new Error("connection changed");
      });
      const running = reconciler.reconcileNext();
      if (when === "during") {
        await writing.promise;
        connection = {};
        const connected = reconciler.handleConnected({
          allocationId: state.row.id,
          generation: state.row.generation,
        });
        allowWrite.resolve(undefined);
        await connected;
      }
      await running;
      await connectedBefore;
      expect(state.row).toMatchObject({
        status: "destroy_failed",
        destroyAttempts: 1,
      });
      expect(state.row.nextAttemptAt).toBeUndefined();
      expect(await reconciler.reconcileNext()).toBe(false);
    },
  );

  test.each([
    "provider_permission_denied",
    SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE,
    SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
    SIDECAR_CLEANUP_PREPARATION_TIMEOUT_FAILURE_CODE,
  ])(
    "a permanent provider rejection with code %s remains distinct from Hub cleanup failures",
    async (code) => {
      const { state, store } = releasingState();
      const retired: [string, number][] = [];
      const reconciler = createSidecarAllocationReconciler({
        ...deps({
          store,
          retired,
          provisioner: testProvisioner({
            destroy: async () => ({
              kind: "rejected",
              code,
              message: "requires operator recovery",
              retryable: false,
            }),
          }),
        }),
        maxCleanupAttempts: 1,
      });
      await reconciler.reconcileNext();
      expect(state.row.status).toBe("destroy_failed");
      expect(state.row.failureCode).toBe(
        code === "provider_permission_denied"
          ? code
          : "sidecar_provisioner_cleanup_rejected",
      );
      expect(retired).toEqual([]);
      await reconciler.handleConnected({
        allocationId: state.row.id,
        generation: state.row.generation,
      });
      expect(state.row.status).toBe("destroy_failed");
      expect(await reconciler.reconcileNext()).toBe(false);
    },
  );

  test("keeps shared capacity releasing until the sidecar confirms cleanup", async () => {
    const row = allocation({
      status: "releasing",
      generation: 2,
      ensureAcceptedGeneration: 1,
      sidecarId: "sc-shared",
    });
    const started = Promise.withResolvers<undefined>();
    const cleaned = Promise.withResolvers<undefined>();
    const calls: string[] = [];
    const store = fakeStore({
      claimNextReconcilable: async () => row,
      markReleased: async (args) => {
        expect(args).toMatchObject({
          allocationId: row.id,
          generation: 2,
          expectedLeaseId: "lease-1",
        });
        calls.push("released");
        return { ...row, status: "released" };
      },
      // A sidecar the provider keeps running must stay reusable.
      retireSidecar: async () => {
        calls.push("retired");
      },
    });
    const options = deps({
      store,
      provisioner: testProvisioner({
        destroy: async () => {
          calls.push("provider released hold");
          return { kind: "destroyed", cleanup: "required" };
        },
      }),
    });
    options.router.undeployAllocation = sentUndeploy(
      async (target, _timeout, signal) => {
        expect(target).toEqual({ allocationId: row.id, generation: 2 });
        expect(signal?.aborted).toBe(false);
        calls.push("requested cleanup");
        started.resolve(undefined);
        await cleaned.promise;
      },
    );
    const running = createSidecarAllocationReconciler(options).reconcileNext();
    await started.promise;
    expect(calls).toEqual(["requested cleanup"]);
    cleaned.resolve(undefined);
    await running;
    expect(calls).toEqual([
      "requested cleanup",
      "provider released hold",
      "released",
    ]);
  });

  test.each(["reply lost", "cleanup failed"])(
    "retries a releasing allocation after %s and a Hub restart",
    async (failure) => {
      let row = allocation({
        status: "releasing",
        generation: 2,
        ensureAcceptedGeneration: 1,
        sidecarId: "sc-shared",
      });
      let released = false;
      let retry: Parameters<AllocationStore["scheduleRetry"]>[0] | undefined;
      const store = fakeStore({
        claimNextReconcilable: async () => row,
        listActive: async () => [row],
        scheduleRetry: async (args) => {
          retry = args;
          row = { ...row, nextAttemptAt: args.nextAttemptAt };
          return row;
        },
        markReleased: async () => {
          released = true;
          return { ...row, status: "released" };
        },
      });
      let destroys = 0;
      const provisioner = testProvisioner({
        destroy: async () => {
          destroys += 1;
          return { kind: "destroyed", cleanup: "required" };
        },
      });
      const first = deps({ store, provisioner });
      first.router.undeployAllocation = sentUndeploy(async () => {
        throw new Error(failure);
      });
      await createSidecarAllocationReconciler(first).reconcileNext();
      expect(released).toBe(false);
      expect(retry).toMatchObject({
        expectedStatus: "releasing",
        expectedGeneration: 2,
        nextAttemptAt: new Date(NOW.getTime() + 1_000),
      });

      expect(retry?.failure).toBeUndefined();
      let confirmations = 0;
      const restarted = deps({ store, provisioner });
      restarted.router.undeployAllocation = sentUndeploy(async () => {
        confirmations += 1;
      });
      const reconciler = createSidecarAllocationReconciler(restarted);
      await reconciler.initialize();
      await reconciler.reconcileNext();
      expect(destroys).toBe(2);
      expect(confirmations).toBe(1);
      expect(released).toBe(true);
    },
  );

  test("keeps confirmed cleanup when the release database write fails after the acknowledgement", async () => {
    let row = allocation({
      status: "releasing",
      generation: 2,
      ensureAcceptedGeneration: 1,
      sidecarId: "sc-shared",
    });
    let writes = 0;
    let confirmations = 0;
    let released = false;
    const store = fakeStore({
      claimNextReconcilable: async () => row,
      confirmDeploymentCleanup: async () => {
        row = { ...row, deploymentCleanupConfirmed: true };
        return true;
      },
      markReleased: async () => {
        writes += 1;
        if (writes === 1) throw new Error("database unavailable");
        released = true;
        return { ...row, status: "released" };
      },
    });
    const options = deps({
      store,
      provisioner: testProvisioner({
        destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
      }),
    });
    options.router.undeployAllocation = sentUndeploy(async () => {
      confirmations += 1;
    });
    await createSidecarAllocationReconciler(options).reconcileNext();
    expect(released).toBe(false);
    expect(row.deploymentCleanupConfirmed).toBe(true);
    options.router.getCleanupConnection = () => undefined;
    await createSidecarAllocationReconciler(options).reconcileNext();
    expect(confirmations).toBe(1);
    expect(released).toBe(true);
  });

  test.each(["write failed", "reply lost", "lease lost"] as const)(
    "does not treat an acknowledgement as recorded when its confirmation %s",
    async (failure) => {
      const { state, store } = releasingState();
      let connected = true;
      const connection = {};
      let undeploys = 0;
      let destroys = 0;
      const confirm = store.confirmDeploymentCleanup;
      store.confirmDeploymentCleanup = async (...args) => {
        if (failure === "reply lost") await confirm(...args);
        if (failure === "lease lost") return false;
        throw new Error("Cleanup confirmation could not be recorded");
      };
      const options = deps({
        store,
        provisioner: testProvisioner({
          destroy: async () => {
            destroys++;
            return { kind: "destroyed", cleanup: "required" };
          },
        }),
      });
      options.router.getCleanupConnection = () =>
        connected ? connection : undefined;
      options.router.undeployAllocation = sentUndeploy(async () => {
        undeploys++;
      });
      await createSidecarAllocationReconciler({
        ...options,
        maxCleanupAttempts: 1,
      }).reconcileNext();
      expect(state.row.status).toBe("releasing");
      expect(state.row.deploymentCleanupConfirmed).toBe(
        failure === "reply lost",
      );
      expect(destroys).toBe(0);
      expect(state.row.destroyAttempts).toBe(0);
      store.confirmDeploymentCleanup = confirm;
      connected = false;
      // A lost commit response is recovered from the row; a failed write still
      // requires proof and must wait for the sidecar instead of freeing a slot.
      await createSidecarAllocationReconciler(options).reconcileNext();
      expect(state.row.status).toBe(
        failure === "reply lost" ? "released" : "releasing",
      );
      expect(undeploys).toBe(1);
      if (failure !== "reply lost")
        expect(state.row.connectDeadline).toBeDefined();
    },
  );

  test.each(["write failed", "reply lost", "lease lost"] as const)(
    "a provider hold release whose database %s does not spend the cleanup budget",
    async (failure) => {
      const { state, store } = releasingState();
      const confirm = store.confirmProviderRelease;
      store.confirmProviderRelease = async (...args) => {
        if (failure === "reply lost") await confirm(...args);
        if (failure === "lease lost") return false;
        throw new Error("Provider release could not be recorded");
      };
      let destroys = 0;
      const options = deps({
        store,
        provisioner: testProvisioner({
          destroy: async () => {
            destroys++;
            return { kind: "destroyed", cleanup: "required" };
          },
        }),
      });
      await createSidecarAllocationReconciler({
        ...options,
        maxCleanupAttempts: 1,
      }).reconcileNext();
      expect(state.row.status).toBe("releasing");
      expect(state.row.providerHoldReleased).toBe(failure === "reply lost");
      expect(state.row.destroyAttempts).toBe(0);
      expect(destroys).toBe(1);
      store.confirmProviderRelease = confirm;
      await createSidecarAllocationReconciler(options).reconcileNext();
      expect(state.row.status).toBe("released");
      expect(destroys).toBe(failure === "reply lost" ? 1 : 2);
    },
  );

  test.each(["write failed", "reply lost", "lease lost"] as const)(
    "a provider confirmation whose database %s does not spend the cleanup budget",
    async (failure) => {
      const { state, store } = releasingState();
      const confirm = store.confirmDeploymentCleanup;
      store.confirmDeploymentCleanup = async (...args) => {
        if (failure === "reply lost") await confirm(...args);
        if (failure === "lease lost") return false;
        throw new Error("Cleanup confirmation could not be recorded");
      };
      let destroys = 0;
      const options = deps({
        store,
        ready: false,
        provisioner: testProvisioner({
          destroy: async () => {
            destroys++;
            return { kind: "destroyed", cleanup: "confirmed" };
          },
        }),
      });
      await createSidecarAllocationReconciler({
        ...options,
        maxCleanupAttempts: 1,
      }).reconcileNext();
      expect(destroys).toBe(1);
      expect(state.row.status).toBe("releasing");
      expect(state.row.destroyAttempts).toBe(0);
      expect(state.row.deploymentCleanupConfirmed).toBe(
        failure === "reply lost",
      );
      store.confirmDeploymentCleanup = confirm;
      await createSidecarAllocationReconciler(options).reconcileNext();
      expect(state.row.status).toBe("released");
      expect(state.row.deploymentCleanupConfirmed).toBe(true);
      expect(state.row.destroyAttempts).toBe(0);
    },
  );

  test.each(["write failed", "reply lost", "lease lost"] as const)(
    "a cleanup connection whose database %s does not spend the last cleanup attempt",
    async (failure) => {
      const { state, store } = releasingState();
      state.row = { ...state.row, destroyAttempts: 9, connectDeadline: NOW };
      const record = store.recordCleanupConnection;
      store.recordCleanupConnection = async (args) => {
        if (failure === "reply lost") await record(args);
        if (failure === "lease lost") return null;
        throw new Error("Cleanup connection write failed");
      };
      let parked = 0;
      store.parkReconciliation = async () => {
        parked++;
        return true;
      };
      let undeploys = 0;
      let destroys = 0;
      const options = deps({
        store,
        provisioner: testProvisioner({
          destroy: async () => {
            destroys++;
            return { kind: "destroyed", cleanup: "required" };
          },
        }),
      });
      options.router.undeployAllocation = sentUndeploy(async () => {
        undeploys++;
      });
      await createSidecarAllocationReconciler(options).reconcileNext();
      expect(state.row).toMatchObject({
        status: "releasing",
        destroyAttempts: 9,
        deploymentCleanupConfirmed: false,
      });
      expect(undeploys).toBe(0);
      expect(destroys).toBe(0);
      expect(parked).toBe(failure === "lease lost" ? 0 : 1);
      store.recordCleanupConnection = record;
      await createSidecarAllocationReconciler(options).reconcileNext();
      expect(state.row).toMatchObject({
        status: "released",
        deploymentCleanupConfirmed: true,
      });
      expect(undeploys).toBe(1);
      expect(destroys).toBe(1);
    },
  );

  test("provider confirmation is persisted when an undeploy fails and the release write must be retried", async () => {
    const { state, store } = releasingState();
    const release = store.markReleased;
    store.markReleased = async () => {
      throw new Error("Release write failed");
    };
    const options = deps({ store });
    options.router.undeployAllocation = sentUndeploy(async () => {
      throw new Error("Sidecar disconnected");
    });
    await createSidecarAllocationReconciler(options).reconcileNext();
    expect(state.row.status).toBe("releasing");
    expect(state.row.deploymentCleanupConfirmed).toBe(true);
    store.markReleased = release;
    options.router.getCleanupConnection = () => undefined;
    // The current row's proof suffices even if a later provider call can only
    // confirm releasing its own hold.
    options.plugins.getProvisioner = () =>
      testProvisioner({
        destroy: async () => ({ kind: "destroyed", cleanup: "required" }),
      });
    await createSidecarAllocationReconciler(options).reconcileNext();
    expect(state.row.status).toBe("released");
  });

  test.each([
    { cleanup: "confirmed", accepted: true },
    { cleanup: "required", accepted: false },
  ] as const)(
    "does not wait for a nonexistent worker when cleanup is $cleanup and ensure acceptance is $accepted",
    async ({ cleanup, accepted }) => {
      const row = allocation({
        status: "releasing",
        generation: 2,
        sidecarId: "sc-old",
        ...(accepted ? { ensureAcceptedGeneration: 1 } : {}),
        deploymentCleanupConfirmed: !accepted,
      });
      let released = false;
      const store = fakeStore({
        claimNextReconcilable: async () => row,
        markReleased: async () => {
          released = true;
          return { ...row, status: "released" };
        },
      });
      const options = deps({
        store,
        provisioner: testProvisioner({
          destroy: async () => ({ kind: "destroyed", cleanup }),
        }),
      });
      options.router.getCleanupConnection = () => undefined;
      options.router.undeployAllocation = sentUndeploy(async () => {
        throw new Error("must not need a cleanup connection");
      });
      await createSidecarAllocationReconciler(options).reconcileNext();
      expect(released).toBe(true);
    },
  );

  test("one allocation waiting for cleanup does not block another release", async () => {
    const first = allocation({
      status: "releasing",
      generation: 2,
      ensureAcceptedGeneration: 1,
      sidecarId: "sc-shared",
    });
    const second = allocation({
      ...first,
      id: "alloc-2",
      sidecarId: "sc-other",
    });
    const rows = [first, second];
    const released: string[] = [];
    const started = Promise.withResolvers<undefined>();
    const cleaned = Promise.withResolvers<undefined>();
    const store = fakeStore({
      claimNextReconcilable: async () => rows.shift() ?? null,
      markReleased: async ({ allocationId }) => {
        released.push(allocationId);
        return {
          ...(allocationId === first.id ? first : second),
          status: "released",
        };
      },
    });
    const options = deps({
      store,
      provisioner: testProvisioner({
        destroy: async ({ allocationId }) => ({
          kind: "destroyed",
          cleanup: allocationId === first.id ? "required" : "confirmed",
        }),
      }),
    });
    const connection = {};
    options.router.getCleanupConnection = (target) =>
      target.allocationId === first.id ? connection : undefined;
    options.router.undeployAllocation = sentUndeploy(async () => {
      started.resolve(undefined);
      await cleaned.promise;
    });
    const reconciler = createSidecarAllocationReconciler({
      ...options,
      maxConcurrentClaims: 2,
    });
    const waiting = reconciler.reconcileNext();
    await started.promise;
    await reconciler.reconcileNext();
    expect(released).toEqual([second.id]);
    cleaned.resolve(undefined);
    await waiting;
    expect(released).toEqual([second.id, first.id]);
  });

  test("releases an expired or terminal anchor before provisioning another worker", async () => {
    let claimed = false;
    let releaseRequested = false;
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return allocation();
      },
      hasRunnableAnchor: async () => false,
      beginRelease: async () => {
        releaseRequested = true;
        return allocation({ status: "releasing", generation: 1 });
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        provisioner: testProvisioner({
          ensure: async () => {
            throw new Error("must not provision an expired workflow");
          },
        }),
      }),
    );
    expect(await reconciler.reconcileNext()).toBe(true);
    expect(releaseRequested).toBe(true);
  });

  test("persists identity and fence before ensuring infrastructure", async () => {
    const pending = allocation();
    const provisioning = allocation({
      status: "provisioning",
      generation: 1,
      sidecarId: "sc-new",
      connectDeadline: new Date(NOW.getTime() + 120_000),
      reconciliationLeaseId: "lease-1",
    });
    const allocated = allocation({
      ...provisioning,
      status: "allocated",
      ensureAcceptedGeneration: 1,
    });
    const calls: string[] = [];
    let claimed = false;
    let storedHash: Uint8Array | undefined;
    let ensureToken: string | undefined;
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return pending;
      },
      bindInitialSidecar: async (args) => {
        calls.push("bind");
        storedHash = args.tokenHashSha256;
        return provisioning;
      },
      markAllocated: async () => allocated,
      markConnectionReady: async () => allocated,
    });
    const provisioner = testProvisioner({
      async ensure(request) {
        calls.push("ensure");
        ensureToken = request.token;
        return { kind: "accepted", externalRef: "vm-1" };
      },
    });
    const fences: [string, number][] = [];
    const reconciler = createSidecarAllocationReconciler(
      deps({ store, provisioner, fences }),
    );

    expect(await reconciler.reconcileNext()).toBe(true);

    expect(calls).toEqual(["bind", "ensure"]);
    expect(fences).toEqual([
      ["alloc-1", 0],
      ["alloc-1", 1],
    ]);
    expect(ensureToken).toBe("token-new");
    expect(hexEncode(storedHash ?? new Uint8Array())).toBe(
      hexEncode(await sha256("token-new")),
    );
  });

  test("records the existing sidecar a provisioner placed the generation on", async () => {
    const pending = allocation();
    const provisioning = allocation({
      status: "provisioning",
      generation: 1,
      sidecarId: "sc-new",
      connectDeadline: new Date(NOW.getTime() + 120_000),
      reconciliationLeaseId: "lease-1",
    });
    const allocated = allocation({
      ...provisioning,
      status: "allocated",
      sidecarId: "sc-shared",
      ensureAcceptedGeneration: 1,
    });
    let claimed = false;
    const placements: (string | undefined)[] = [];
    const synced: string[] = [];
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return pending;
      },
      bindInitialSidecar: async () => provisioning,
      markAllocated: async (args) => {
        placements.push(args.sidecarId);
        return allocated;
      },
      markConnectionReady: async () => allocated,
    });
    const provisioner = testProvisioner({
      async ensure() {
        return { kind: "accepted", sidecarId: "sc-shared" };
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({ store, provisioner, synced, readyOnlyAfterSync: true }),
    );

    await reconciler.reconcileNext();

    expect(placements).toEqual(["sc-shared"]);
    expect(synced).toContain("sc-shared");
  });

  describe("parked inventory placements", () => {
    function fixture(count = 1) {
      const state = {
        now: NOW,
        databaseClockOffsetMs: 0,
        known: false,
        full: false,
        ensures: 0,
        wakes: 0,
      };
      const rows = new Map(
        Array.from({ length: count }, (_, index) => {
          const id = `inventory-${String(index)}`;
          return [id, allocation({ id, anchorRunId: `run-${id}` })] as const;
        }),
      );
      const parks: Parameters<AllocationStore["scheduleRetry"]>[0][] = [];
      const waiters: {
        signal: AbortSignal;
        announced: boolean;
        resolve(): void;
      }[] = [];
      const row = (id = "inventory-0") => {
        const found = rows.get(id);
        if (found === undefined) throw new Error(`missing allocation ${id}`);
        return found;
      };
      const update = (
        id: string,
        changes: Partial<SidecarAllocation>,
        finish = false,
      ) => {
        const previous = row(id);
        const {
          reconciliationLeaseId: _lease,
          reconciliationLeaseExpiresAt: _expires,
          ...unleased
        } = previous;
        const updated = { ...(finish ? unleased : previous), ...changes };
        rows.set(id, updated);
        return updated;
      };
      const store = fakeStore({
        listActive: async () =>
          [...rows.values()].filter((entry) => entry.status !== "released"),
        claimNextReconcilable: async ({
          leaseId,
          leaseDurationMs,
          excludedAllocationIds = [],
        }) => {
          const next = [...rows.values()].find(
            (entry) =>
              entry.status !== "released" &&
              entry.nextAttemptAt !== undefined &&
              entry.nextAttemptAt.getTime() <=
                state.now.getTime() + state.databaseClockOffsetMs &&
              entry.reconciliationLeaseId === undefined &&
              !excludedAllocationIds.includes(entry.id),
          );
          return next === undefined
            ? null
            : update(next.id, {
                reconciliationLeaseId: leaseId,
                reconciliationLeaseExpiresAt: new Date(
                  state.now.getTime() + leaseDurationMs,
                ),
              });
        },
        bindInitialSidecar: async (args) =>
          update(args.allocationId, {
            status: "provisioning",
            generation: 1,
            sidecarId: args.sidecarId,
            connectDeadline: args.connectDeadline,
          }),
        markAllocated: async (args) => {
          expect(args.expectedLeaseId).toBe(
            row(args.allocationId).reconciliationLeaseId,
          );
          if (!state.known)
            throw new SidecarInventoryUnavailableError("sc-shared");
          if (state.full)
            throw new SidecarReuseRejectedError("sc-shared", "full");
          expect(args.externalRef).toBe(`hold-${args.allocationId}`);
          return update(args.allocationId, {
            status: "allocated",
            sidecarId: args.sidecarId ?? "sc-new",
            ensureAcceptedGeneration: args.generation,
          });
        },
        markConnectionReady: async (args) => {
          const { nextAttemptAt: _next, ...ready } = update(
            args.allocationId,
            {},
            true,
          );
          rows.set(args.allocationId, ready);
          return ready;
        },
        scheduleRetry: async (args) => {
          parks.push(args);
          return update(
            args.allocationId,
            {
              nextAttemptAt:
                args.minimumDelayMs === undefined
                  ? args.nextAttemptAt
                  : new Date(
                      Math.max(
                        args.nextAttemptAt.getTime(),
                        state.now.getTime() +
                          state.databaseClockOffsetMs +
                          args.minimumDelayMs,
                      ),
                    ),
            },
            true,
          );
        },
        wakeReconciliation: async (id, generation) => {
          state.wakes++;
          const found = rows.get(id);
          if (
            found?.generation !== generation ||
            found.status !== "provisioning"
          )
            return false;
          update(id, {
            nextAttemptAt: new Date(
              state.now.getTime() + state.databaseClockOffsetMs,
            ),
          });
          return true;
        },
        beginReplacement: async (args) =>
          update(
            args.allocationId,
            {
              status: "replacing",
              generation: args.expectedGeneration + 1,
              failureCode: args.failureCode,
              nextAttemptAt: args.nextAttemptAt,
            },
            true,
          ),
        beginUnrecoverableRelease: async (args) =>
          update(
            args.allocationId,
            {
              status: "releasing",
              generation: args.expectedGeneration + 1,
              failureCode: args.failureCode,
              failureMessage: args.failureMessage,
              nextAttemptAt: state.now,
            },
            true,
          ),
        markReleased: async (args) =>
          update(args.allocationId, { status: "released" }, true),
      });
      let leaseNumber = 0;
      const options = {
        ...deps({
          store,
          provisioner: testProvisioner({
            ensure: async ({ allocationId }) => {
              state.ensures++;
              return {
                kind: "accepted",
                sidecarId: "sc-shared",
                externalRef: `hold-${allocationId}`,
              };
            },
          }),
        }),
        now: () => state.now,
        createLeaseId: () => `inventory-lease-${String(++leaseNumber)}`,
      };
      options.router.waitForSidecarInventory = async (_sidecarId, signal) => {
        if (state.known) return;
        const waiting = Promise.withResolvers<undefined>();
        const cancel = () => waiting.reject(signal.reason);
        waiters.push({
          signal,
          announced: false,
          resolve: () => waiting.resolve(undefined),
        });
        signal.addEventListener("abort", cancel, { once: true });
        try {
          await waiting.promise;
        } finally {
          signal.removeEventListener("abort", cancel);
        }
      };
      const reconciler = createSidecarAllocationReconciler(options);
      const announce = async (known = true) => {
        state.known = known;
        const pending = waiters.filter(
          (waiting) => !waiting.signal.aborted && !waiting.announced,
        );
        if (pending.length === 0) return;
        const requested = Promise.withResolvers<undefined>();
        const wakes: Promise<undefined>[] = [];
        const wake = store.wakeReconciliation;
        store.wakeReconciliation = (...args) => {
          const result = wake(...args);
          wakes.push(
            result.then(
              () => undefined,
              () => undefined,
            ),
          );
          if (wakes.length === pending.length) requested.resolve(undefined);
          return result;
        };
        try {
          for (const waiting of pending) {
            waiting.announced = true;
            waiting.resolve();
          }
          await requested.promise;
          await Promise.all(wakes);
        } finally {
          store.wakeReconciliation = wake;
        }
      };
      return {
        state,
        rows,
        row,
        update,
        store,
        options,
        parks,
        waiters,
        reconciler,
        announce,
      };
    }

    test("eight inventory waits release their leases and leave capacity for unrelated cleanup", async () => {
      const h = fixture(8);
      await Promise.all(
        Array.from({ length: 8 }, () => h.reconciler.reconcileNext()),
      );
      expect(h.waiters).toHaveLength(8);
      expect(h.state.ensures).toBe(8);
      for (const parked of h.rows.values()) {
        expect(parked.status).toBe("provisioning");
        expect(parked.reconciliationLeaseId).toBeUndefined();
        expect(parked.nextAttemptAt).toEqual(parked.connectDeadline);
      }
      for (const parked of h.parks) {
        expect(parked.attempt).toBeUndefined();
        expect(parked.failure).toBeUndefined();
      }
      h.rows.set(
        "unrelated",
        allocation({ id: "unrelated", status: "releasing", generation: 1 }),
      );
      expect(await h.reconciler.reconcileNext()).toBe(true);
      expect(h.row("unrelated").status).toBe("released");
      expect(await h.reconciler.reconcileNext()).toBe(false);
      await h.announce();
      await Promise.all(
        Array.from({ length: 8 }, () => h.reconciler.reconcileNext()),
      );
      expect(
        [...h.rows.values()].filter((entry) => entry.status === "allocated"),
      ).toHaveLength(8);
      expect(h.state.ensures).toBe(8);
    });

    test.each(["ready", "full", "timeout"])(
      "reclaims the accepted result with its original deadline, outcome = %s",
      async (outcome) => {
        const h = fixture();
        await h.reconciler.reconcileNext();
        const deadline = h.row().connectDeadline;
        h.state.now = new Date(NOW.getTime() + 5_000);
        await h.announce(false);
        await h.reconciler.reconcileNext();
        expect(h.row().nextAttemptAt).toEqual(deadline);
        expect(h.waiters).toHaveLength(2);
        expect(h.waiters[0]?.signal.aborted).toBe(true);
        if (outcome === "timeout")
          h.state.now = new Date(NOW.getTime() + 120_000);
        else {
          h.state.full = outcome === "full";
          await h.announce();
        }
        await h.reconciler.reconcileNext();
        expect(h.state.ensures).toBe(1);
        expect(h.row().status).toBe(
          outcome === "ready"
            ? "allocated"
            : outcome === "timeout"
              ? "releasing"
              : "replacing",
        );
        expect(h.row().failureCode).toBe(
          outcome === "ready"
            ? undefined
            : outcome === "full"
              ? "sidecar_reuse_rejected"
              : "sidecar_inventory_unavailable",
        );
        expect(h.waiters.every((waiting) => waiting.signal.aborted)).toBe(true);
      },
    );

    test.each(["deadline", "hello"])(
      "an early database claim parks without spinning until %s",
      async (outcome) => {
        const h = fixture();
        await h.reconciler.reconcileNext();
        h.state.databaseClockOffsetMs = 2_000;
        h.state.now = new Date(NOW.getTime() + 119_000);
        expect(await h.reconciler.reconcileUntilIdle()).toBe(1);
        expect(h.parks).toHaveLength(2);
        expect(h.row().status).toBe("provisioning");
        if (outcome === "hello") await h.announce();
        else h.state.now = new Date(NOW.getTime() + 120_000);
        expect(await h.reconciler.reconcileNext()).toBe(true);
        expect(h.row().status).toBe(
          outcome === "hello" ? "allocated" : "releasing",
        );
        expect(h.state.ensures).toBe(1);
      },
    );

    test("inventory arriving after the deadline cannot restart placement", async () => {
      const h = fixture();
      await h.reconciler.reconcileNext();
      h.state.now = new Date(NOW.getTime() + 121_000);
      await h.announce();
      await h.reconciler.reconcileNext();
      expect(h.row()).toMatchObject({
        status: "releasing",
        failureCode: "sidecar_inventory_unavailable",
      });
      expect(h.state.ensures).toBe(1);
    });

    test("inventory that arrived before the deadline survives a delayed claim", async () => {
      const h = fixture();
      await h.reconciler.reconcileNext();
      h.state.now = new Date(NOW.getTime() + 119_000);
      await h.announce();
      h.state.now = new Date(NOW.getTime() + 121_000);
      await h.reconciler.reconcileNext();
      expect(h.row().status).toBe("allocated");
      expect(h.row().generation).toBe(1);
      expect(h.state.ensures).toBe(1);
    });

    test.each(["before", "during"])(
      "inventory arriving %s the park write does not lose its wake",
      async (when) => {
        const h = fixture();
        const writing = Promise.withResolvers<undefined>();
        const finish = Promise.withResolvers<undefined>();
        const park = h.store.scheduleRetry;
        h.store.scheduleRetry = async (args) => {
          writing.resolve(undefined);
          if (when === "during") await finish.promise;
          return park(args);
        };
        let announced: Promise<void> | undefined;
        const wait = h.options.router.waitForSidecarInventory;
        if (when === "before")
          h.options.router.waitForSidecarInventory = (...args) => {
            const waiting = wait(...args);
            announced = h.announce();
            return waiting;
          };
        const reconciling = h.reconciler.reconcileNext();
        try {
          await writing.promise;
          announced ??= h.announce();
          finish.resolve(undefined);
          await Promise.all([reconciling, announced]);
          expect(h.row().nextAttemptAt).toEqual(h.state.now);
          await h.reconciler.reconcileNext();
          expect(h.row().status).toBe("allocated");
          expect(h.state.ensures).toBe(1);
        } finally {
          finish.resolve(undefined);
          await Promise.all([reconciling, announced]);
        }
      },
    );

    test("repairs a failed inventory wake without repeating ensure", async () => {
      const h = fixture();
      const wake = h.store.wakeReconciliation;
      let failed = false;
      h.store.wakeReconciliation = async (...args) => {
        if (!failed) {
          failed = true;
          throw new Error("wake write failed");
        }
        return wake(...args);
      };
      await h.reconciler.reconcileNext();
      await h.announce();
      expect(h.row().nextAttemptAt).toEqual(h.row().connectDeadline);
      await h.reconciler.repairUnscheduledConnections();
      await h.reconciler.reconcileNext();
      expect(h.row().status).toBe("allocated");
      expect(h.state.ensures).toBe(1);
    });

    test("an expired lease during parking preserves acceptance for the next claim", async () => {
      const h = fixture();
      const park = h.store.scheduleRetry;
      let expiredLease: string | undefined;
      h.store.scheduleRetry = async (args) => {
        expiredLease = args.expectedLeaseId;
        h.update(args.allocationId, {}, true);
        h.store.scheduleRetry = park;
        return null;
      };
      await h.reconciler.reconcileNext();
      expect(h.waiters[0]?.signal.aborted).toBe(false);
      await h.announce();
      let resumedLease: string | undefined;
      const accept = h.store.markAllocated;
      h.store.markAllocated = async (args) => {
        resumedLease = args.expectedLeaseId;
        return accept(args);
      };
      await h.reconciler.reconcileNext();
      expect(resumedLease).not.toBe(expiredLease);
      expect(h.row().status).toBe("allocated");
      expect(h.state.ensures).toBe(1);
    });

    test.each(["release", "removed"])(
      "repair discards an externally %s parked placement",
      async (change) => {
        const h = fixture();
        await h.reconciler.reconcileNext();
        if (change === "release")
          h.update("inventory-0", { status: "releasing", generation: 2 });
        else h.rows.delete("inventory-0");
        await h.reconciler.repairUnscheduledConnections();
        expect(h.waiters[0]?.signal.aborted).toBe(true);
        await h.announce();
        expect(h.state.wakes).toBe(0);
      },
    );

    test("a restart without the cached acceptance keeps uncertain-ensure recovery", async () => {
      const h = fixture();
      await h.reconciler.reconcileNext();
      h.state.now = new Date(NOW.getTime() + 120_000);
      await createSidecarAllocationReconciler(h.options).reconcileNext();
      expect(h.row().failureCode).toBe("ensure_outcome_unknown");
      expect(h.state.ensures).toBe(1);
      await h.reconciler.repairUnscheduledConnections();
      expect(h.waiters[0]?.signal.aborted).toBe(true);
    });
  });

  test("replaces a generation placed on a sidecar the Hub cannot reuse", async () => {
    const pending = allocation();
    const provisioning = allocation({
      status: "provisioning",
      generation: 1,
      sidecarId: "sc-new",
      connectDeadline: new Date(NOW.getTime() + 120_000),
      reconciliationLeaseId: "lease-1",
    });
    let claimed = false;
    const replacements: string[] = [];
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return pending;
      },
      bindInitialSidecar: async () => provisioning,
      markAllocated: async () => {
        throw new SidecarReuseRejectedError(
          "sc-foreign",
          "it hosts no current probe or allocation of provisioner test",
        );
      },
      beginReplacement: async (args) => {
        replacements.push(args.failureCode);
        return allocation({
          ...provisioning,
          status: "replacing",
          generation: 2,
        });
      },
    });
    const provisioner = testProvisioner({
      async ensure() {
        return { kind: "accepted", sidecarId: "sc-foreign" };
      },
    });
    const fences: [string, number][] = [];
    const reconciler = createSidecarAllocationReconciler(
      deps({ store, provisioner, fences }),
    );

    await reconciler.reconcileNext();

    expect(replacements).toEqual(["sidecar_reuse_rejected"]);
    expect(fences.at(-1)).toEqual(["alloc-1", 2]);
  });

  test("forwards the declared adapter manifest on the ensure request", async () => {
    const pending = allocation();
    const provisioning = allocation({
      status: "provisioning",
      generation: 1,
      sidecarId: "sc-new",
      connectDeadline: new Date(NOW.getTime() + 120_000),
      reconciliationLeaseId: "lease-1",
    });
    const adapterManifest = [
      {
        provider: "openai-responses",
        specifier: "@corbits/openai-responses",
        export: "createAdapter",
      },
    ];
    let claimed = false;
    let recordedDigest: string | undefined;
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return pending;
      },
      bindInitialSidecar: async (args) => {
        recordedDigest = args.adapterManifestDigest;
        return { ...provisioning, adapterManifestDigest: recordedDigest };
      },
      parkReconciliation: async () => true,
    });
    let ensuredManifest: unknown;
    const provisioner = testProvisioner({
      async ensure(request) {
        ensuredManifest = request.adapterManifest;
        return { kind: "accepted" };
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({ store, provisioner, adapterManifest }),
    );

    expect(await reconciler.reconcileNext()).toBe(true);
    expect(ensuredManifest).toEqual(adapterManifest);
    expect(recordedDigest).toBe(await adapterManifestDigest(adapterManifest));
  });

  test("records the adapter manifest digest when it binds a replacement sidecar", async () => {
    const replacing = allocation({
      status: "replacing",
      generation: 2,
      sidecarId: "sc-old",
      externalRef: "vm-old",
    });
    const provisioning = allocation({
      ...replacing,
      status: "provisioning",
      sidecarId: "sc-new",
      connectDeadline: new Date(NOW.getTime() + 120_000),
      reconciliationLeaseId: "lease-1",
    });
    const adapterManifest = [
      {
        provider: "openai-responses",
        specifier: "@corbits/openai-responses",
        export: "createAdapter",
      },
    ];
    let claimed = false;
    let recordedDigest: string | undefined;
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return replacing;
      },
      bindReplacementSidecar: async (args) => {
        recordedDigest = args.adapterManifestDigest;
        return { ...provisioning, adapterManifestDigest: recordedDigest };
      },
      parkReconciliation: async () => true,
    });
    let ensuredManifest: unknown;
    const provisioner = testProvisioner({
      async destroy() {
        return { kind: "destroyed", cleanup: "confirmed" };
      },
      async ensure(request) {
        ensuredManifest = request.adapterManifest;
        return { kind: "accepted" };
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({ store, provisioner, adapterManifest }),
    );

    expect(await reconciler.reconcileNext()).toBe(true);
    expect(ensuredManifest).toEqual(adapterManifest);
    expect(recordedDigest).toBe(await adapterManifestDigest(adapterManifest));
  });

  test("parks an accepted provision without waiting for its websocket", async () => {
    const pending = allocation();
    const provisioning = allocation({
      status: "provisioning",
      generation: 1,
      sidecarId: "sc-new",
      connectDeadline: new Date(NOW.getTime() + 120_000),
      reconciliationLeaseId: "lease-1",
    });
    const allocated = allocation({
      ...provisioning,
      status: "allocated",
      ensureAcceptedGeneration: 1,
    });
    let claimed = false;
    let parked = false;
    let waited = false;
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return pending;
      },
      bindInitialSidecar: async () => provisioning,
      markAllocated: async () => allocated,
      parkReconciliation: async () => {
        parked = true;
        return true;
      },
    });
    const base = deps({ store, ready: false });
    const reconciler = createSidecarAllocationReconciler({
      ...base,
      router: {
        ...base.router,
        waitForAllocatedSidecar: async () => {
          waited = true;
        },
      },
    });

    await reconciler.reconcileNext();

    expect(parked).toBe(true);
    expect(waited).toBe(false);
  });

  test("initializes a worker that connects before ensure is accepted", async () => {
    const pending = allocation();
    const provisioning = allocation({
      status: "provisioning",
      generation: 1,
      sidecarId: "sc-new",
      connectDeadline: new Date(NOW.getTime() + 120_000),
      reconciliationLeaseId: "lease-1",
    });
    const allocated = allocation({
      ...provisioning,
      status: "allocated",
      ensureAcceptedGeneration: 1,
    });
    const calls: string[] = [];
    let connected = false;
    const store = fakeStore({
      claimNextReconcilable: async () => pending,
      bindInitialSidecar: async () => provisioning,
      markAllocated: async () => allocated,
      markConnectionReady: async () => {
        calls.push("ready");
        return allocated;
      },
    });
    const provisioner = testProvisioner({
      async ensure() {
        connected = true;
        return { kind: "accepted" };
      },
    });
    const base = deps({
      store,
      provisioner,
      onReady: async () => {
        calls.push("initialize");
      },
    });
    const reconciler = createSidecarAllocationReconciler({
      ...base,
      router: {
        ...base.router,
        isAllocatedSidecarReady: async () => connected,
      },
    });

    await reconciler.reconcileNext();

    expect(calls).toEqual(["initialize", "ready"]);
  });

  test("fails pending provisioning after the provider grace", async () => {
    const current = allocation();
    const failures: string[] = [];
    const store = fakeStore({
      claimNextReconcilable: async () => current,
      scheduleRetry: async () => current,
      failWithoutInfrastructure: async (args) => {
        failures.push(args.code);
        return { ...current, status: "failed" };
      },
    });
    const options = deps({ store });
    options.plugins.getProvisioner = () => null;
    await reconcileThroughProviderGrace(options);
    expect(failures).toEqual(["provisioner_unavailable"]);
  });

  test("recovers uncertain provisioning before looking up its provider", async () => {
    const current = allocation({
      status: "provisioning",
      generation: 1,
      ensureAttempts: 1,
    });
    let replacement:
      | Parameters<AllocationStore["beginReplacement"]>[0]
      | undefined;
    const store = fakeStore({
      claimNextReconcilable: async () => current,
      beginReplacement: async (args) => {
        replacement = args;
        return { ...current, status: "replacing", generation: 2 };
      },
    });
    const options = deps({ store });
    let lookups = 0;
    options.plugins.getProvisioner = () => {
      lookups++;
      return null;
    };
    await createSidecarAllocationReconciler(options).reconcileNext();
    expect(replacement).toMatchObject({
      expectedStatus: "provisioning",
      failureCode: "ensure_outcome_unknown",
    });
    expect(lookups).toBe(0);
  });

  test.each(["missing", "mismatched"])(
    "a healthy allocated worker recovers after Hub restart with a %s provider",
    async (failure) => {
      const current = allocation({
        status: "allocated",
        generation: 1,
        sidecarId: "sc-running",
        ensureAcceptedGeneration: 1,
      });
      let ready = 0;
      let initialized = 0;
      let recovered = 0;
      let lookups = 0;
      let at = NOW;
      const store = fakeStore({
        listActive: async () => [current],
        scheduleReconnectAfterHubStart: async () => current,
        claimNextReconcilable: async () => current,
        markConnectionReady: async () => {
          ready++;
          return current;
        },
      });
      const options = {
        ...deps({
          store,
          onReady: async () => {
            initialized++;
          },
        }),
        now: () => at,
        onInitializationRecovery: async () => {
          recovered++;
        },
      };
      options.plugins.getProvisioner = () => {
        lookups++;
        return failure === "missing"
          ? null
          : testProvisioner({ bindingFingerprint: "other-backend" });
      };
      const reconciler = createSidecarAllocationReconciler(options);
      await reconciler.initialize();
      await reconciler.reconcileNext();
      expect(ready).toBe(1);
      at = new Date(NOW.getTime() + 600_000);
      await reconciler.reconcileNext();
      expect({ ready, initialized, recovered, lookups }).toEqual({
        ready: 2,
        initialized: 2,
        recovered: 2,
        lookups: 0,
      });
    },
  );

  test("fails terminally when ensure is rejected as non-retryable", async () => {
    const pending = allocation();
    const provisioning = allocation({
      status: "provisioning",
      generation: 1,
      sidecarId: "sc-new",
      connectDeadline: new Date(NOW.getTime() + 120_000),
      reconciliationLeaseId: "lease-1",
    });
    let claimed = false;
    let failed:
      | Parameters<AllocationStore["failWithoutInfrastructure"]>[0]
      | undefined;
    const retired: [string, number][] = [];
    const retiredIdentities: Parameters<AllocationStore["retireSidecar"]>[0][] =
      [];
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return pending;
      },
      bindInitialSidecar: async () => provisioning,
      failWithoutInfrastructure: async (args) => {
        failed = args;
        return allocation({ status: "failed", generation: 1 });
      },
      retireSidecar: async (args) => {
        retiredIdentities.push(args);
      },
    });
    const provisioner = testProvisioner({
      async ensure() {
        return {
          kind: "rejected",
          code: "quota_disabled",
          message: "Provisioning is disabled for this account",
          retryable: false,
        };
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({ store, provisioner, retired }),
    );

    expect(await reconciler.reconcileUntilIdle()).toBe(1);
    expect(failed).toEqual({
      allocationId: "alloc-1",
      expectedStatus: "provisioning",
      expectedGeneration: 1,
      code: "quota_disabled",
      message: "Provisioning is disabled for this account",
      expectedLeaseId: "lease-1",
      now: NOW,
    });
    expect(retired).toEqual([["alloc-1", 1]]);
    expect(retiredIdentities).toEqual([{ sidecarId: "sc-new", now: NOW }]);
  });

  test("retires a fence after releasing destroyed capacity", async () => {
    const releasing = allocation({
      status: "releasing",
      generation: 2,
      sidecarId: "sc-old",
      reconciliationLeaseId: "lease-1",
    });
    const released = allocation({
      ...releasing,
      status: "released",
    });
    let claimed = false;
    const retired: [string, number][] = [];
    const retiredIdentities: Parameters<AllocationStore["retireSidecar"]>[0][] =
      [];
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return releasing;
      },
      markReleased: async () => released,
      retireSidecar: async (args) => {
        retiredIdentities.push(args);
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({ store, retired }),
    );

    await reconciler.reconcileNext();

    expect(retired).toEqual([["alloc-1", 2]]);
    // The provider confirmed the sidecar gone.
    expect(retiredIdentities).toEqual([{ sidecarId: "sc-old", now: NOW }]);
  });

  test("retires a confirmed sidecar before recording its provider release", async () => {
    const releasing = allocation({
      status: "releasing",
      generation: 2,
      sidecarId: "sc-old",
      reconciliationLeaseId: "lease-1",
      deploymentCleanupConfirmed: true,
    });
    let claimed = false;
    const calls: string[] = [];
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return releasing;
      },
      retireSidecar: async ({ sidecarId }) => {
        calls.push(`retire ${sidecarId}`);
      },
      // Removal is already confirmed, so this write would end the retries.
      confirmProviderRelease: async () => {
        calls.push("provider release");
        throw new Error("database unavailable");
      },
    });

    await createSidecarAllocationReconciler(deps({ store }))
      .reconcileNext()
      .catch(() => undefined);

    expect(calls).toEqual(["retire sc-old", "provider release"]);
  });

  for (const status of ["releasing", "replacing"] as const) {
    test(`stops ${status} after a permanent destroy rejection`, async () => {
      const current = allocation({
        status,
        generation: 2,
        sidecarId: "sc-old",
        externalRef: "vm-old",
        reconciliationLeaseId: "lease-1",
      });
      const calls: string[] = [];
      const retired: [string, number][] = [];
      let failed:
        | Parameters<AllocationStore["markDestroyFailed"]>[0]
        | undefined;
      const store = fakeStore({
        claimNextReconcilable: async () => current,
        markDestroyFailed: async (args) => {
          calls.push("fail");
          failed = args;
          return allocation({ ...current, status: "destroy_failed" });
        },
        scheduleRetry: async () => {
          calls.push("retry");
          return null;
        },
        bindReplacementSidecar: async () => {
          calls.push("replace");
          return null;
        },
        markReleased: async () => {
          calls.push("release");
          return null;
        },
        parkReconciliation: async () => {
          calls.push("park");
          return true;
        },
      });
      const provisioner = testProvisioner({
        async destroy() {
          calls.push("destroy");
          return {
            kind: "rejected",
            code: "credentials_revoked",
            message: "Credentials no longer permit deleting this worker",
            retryable: false,
          };
        },
      });
      const options = deps({ store, provisioner, retired });
      const cleanupBindings: boolean[] = [];
      options.router.fenceAllocation = (_id, _generation, flags) => {
        cleanupBindings.push(flags?.cleanup?.sidecarId === current.sidecarId);
      };
      const reconciler = createSidecarAllocationReconciler(options);

      await reconciler.reconcileNext();

      expect(cleanupBindings).toEqual([true, true]);
      expect(calls).toEqual(["destroy", "fail"]);
      expect(failed).toEqual({
        allocationId: "alloc-1",
        expectedGeneration: 2,
        expectedLeaseId: "lease-1",
        code: "credentials_revoked",
        message: "Credentials no longer permit deleting this worker",
        now: NOW,
      });
      expect(retired).toEqual([]);
    });

    for (const failure of ["retryable rejection", "thrown error"] as const) {
      test(`retries ${status} after a destroy ${failure}`, async () => {
        const current = allocation({
          status,
          generation: 2,
          sidecarId: "sc-old",
          destroyAttempts: 3,
          reconciliationLeaseId: "lease-1",
        });
        let scheduled:
          | Parameters<AllocationStore["scheduleRetry"]>[0]
          | undefined;
        const retired: [string, number][] = [];
        const store = fakeStore({
          claimNextReconcilable: async () => current,
          scheduleRetry: async (args) => {
            scheduled = args;
            return current;
          },
        });
        const provisioner = testProvisioner({
          async destroy() {
            if (failure === "thrown error") throw new Error("provider timeout");
            return {
              kind: "rejected",
              code: "provider_unavailable",
              message: "Provider temporarily unavailable",
              retryable: true,
            };
          },
        });
        const reconciler = createSidecarAllocationReconciler(
          deps({ store, provisioner, retired }),
        );

        await reconciler.reconcileNext();

        expect(scheduled).toEqual({
          allocationId: "alloc-1",
          expectedStatus: status,
          expectedGeneration: 2,
          expectedLeaseId: "lease-1",
          nextAttemptAt: new Date(NOW.getTime() + 8_000),
          attempt: "destroy",
          now: NOW,
        });
        expect(retired).toEqual([]);
      });
    }
  }

  describe("provisioner choice after a failed ensure", () => {
    const provisioning = allocation({
      status: "provisioning",
      generation: 1,
      sidecarId: "sc-new",
      ensureAttempts: 1,
      connectDeadline: new Date(NOW.getTime() + 120_000),
      reconciliationLeaseId: "lease-1",
    });
    const full = {
      kind: "rejected",
      code: "capacity_exhausted",
      message: "No capacity left",
      retryable: false,
    } as const;
    const fullAttempt = {
      provisionerId: "test",
      code: "capacity_exhausted",
      message: "No capacity left",
      retryable: false,
    };
    const overflow = (overrides: Partial<SidecarProvisioner> = {}) =>
      testProvisioner({
        id: "overflow",
        bindingFingerprint: "overflow:v1",
        ...overrides,
      });

    type Rebind = Parameters<AllocationStore["rebindAfterEnsureRejection"]>[0];
    type Failure = Parameters<AllocationStore["failWithoutInfrastructure"]>[0];
    type Recorded = Parameters<AllocationStore["recordProvisioningAttempt"]>[0];

    function rejectedEnsure(overrides: Partial<AllocationStore> = {}) {
      const rebinds: Rebind[] = [];
      const failures: Failure[] = [];
      const recorded: Recorded[] = [];
      const writes: string[] = [];
      const store = fakeStore({
        claimNextReconcilable: async () => allocation(),
        bindInitialSidecar: async () => provisioning,
        recordProvisioningAttempt: async (args) => {
          recorded.push(args);
          writes.push("record");
          return [args.attempt];
        },
        retireSidecar: async ({ sidecarId }) => {
          writes.push(`retire:${sidecarId}`);
        },
        rebindAfterEnsureRejection: async (args) => {
          rebinds.push(args);
          return allocation({ generation: 2, ensureAttempts: 1 });
        },
        failWithoutInfrastructure: async (args) => {
          failures.push(args);
          return allocation({ status: "failed", generation: 1 });
        },
        ...overrides,
      });
      return { store, rebinds, failures, recorded, writes };
    }

    test("retries a retryable rejection on the same provisioner without cleanup", async () => {
      const { store, rebinds, recorded, writes } = rejectedEnsure();
      const destroyed: string[] = [];
      const provisioner = testProvisioner({
        async ensure() {
          return { ...full, code: "capacity_unavailable", retryable: true };
        },
        async destroy(request) {
          destroyed.push(request.sidecarId);
          return { kind: "destroyed", cleanup: "confirmed" };
        },
      });
      const reconciler = createSidecarAllocationReconciler({
        ...deps({ store, provisioner }),
        retryDelayMs: () => 5_000,
      });

      await reconciler.reconcileNext();

      expect(recorded).toEqual([
        {
          allocationId: "alloc-1",
          tenantId: "tenant-1",
          anchorRunId: "run-anchor",
          attempt: {
            generation: 1,
            provisionerId: "test",
            code: "capacity_unavailable",
            message: "No capacity left",
            retryable: true,
            cleanupRequired: false,
          },
          now: NOW,
        },
      ]);
      // A Hub that stops after this point still knows nothing was started.
      expect(writes).toEqual(["record", "retire:sc-new"]);
      expect(rebinds).toEqual([
        {
          allocationId: "alloc-1",
          expectedGeneration: 1,
          expectedLeaseId: "lease-1",
          binding: {
            provisionerId: "test",
            provisionerApiVersion: 2,
            provisionerBindingFingerprint: "test:v1",
          },
          nextAttemptAt: new Date(NOW.getTime() + 5_000),
          failureCode: "capacity_unavailable",
          failureMessage: "No capacity left",
          now: NOW,
        },
      ]);
      expect(destroyed).toEqual([]);
    });

    test("moves a rejected ensure to the provisioner the chooser selects", async () => {
      const { store, rebinds, failures } = rejectedEnsure();
      const contexts: unknown[] = [];
      const other = overflow();
      const reconciler = createSidecarAllocationReconciler(
        deps({
          store,
          provisioner: testProvisioner({ ensure: async () => full }),
          otherProvisioners: [other],
          chooser: (candidates, { signal, ...context }) => {
            contexts.push({
              candidates: candidates.map(({ id }) => id),
              aborted: signal.aborted,
              ...context,
            });
            return other;
          },
        }),
      );

      await reconciler.reconcileNext();

      expect(contexts).toEqual([
        {
          candidates: ["test", "overflow"],
          aborted: false,
          purpose: "deployment",
          principalId: "prn_deployer",
          tenantId: "tenant-1",
          anchorRunId: "run-anchor",
          attempts: [fullAttempt],
        },
      ]);
      expect(rebinds.map(({ binding }) => binding)).toEqual([
        {
          provisionerId: "overflow",
          provisionerApiVersion: 2,
          provisionerBindingFingerprint: "overflow:v1",
        },
      ]);
      expect(failures).toEqual([]);
    });

    test.each([
      { tried: "has not failed for this deployment", earlier: [], delayMs: 0 },
      {
        tried: "failed for this deployment before",
        earlier: [
          {
            generation: 0,
            ...fullAttempt,
            provisionerId: "overflow",
            cleanupRequired: false,
          },
        ],
        delayMs: 5_000,
      },
    ])(
      "waits $delayMs ms before an ensure on a provisioner that $tried",
      async ({ earlier, delayMs }) => {
        const { store, rebinds } = rejectedEnsure({
          recordProvisioningAttempt: async ({ attempt }) => [
            ...earlier,
            attempt,
          ],
        });
        const other = overflow();
        const reconciler = createSidecarAllocationReconciler({
          ...deps({
            store,
            provisioner: testProvisioner({ ensure: async () => full }),
            otherProvisioners: [other],
            chooser: () => other,
          }),
          retryDelayMs: () => 5_000,
        });

        await reconciler.reconcileNext();

        expect(rebinds.map(({ nextAttemptAt }) => nextAttemptAt)).toEqual([
          new Date(NOW.getTime() + delayMs),
        ]);
      },
    );

    test("offers the chooser only provisioners that match the policy now", async () => {
      const { store, failures } = rejectedEnsure();
      let asked = false;
      const reconciler = createSidecarAllocationReconciler(
        deps({
          store,
          provisioner: testProvisioner({ ensure: async () => full }),
          otherProvisioners: [overflow()],
          chooser: (candidates) => {
            asked = true;
            return candidates[0] ?? null;
          },
          placementPolicy: async () => ({
            tenantPolicies: [],
            workflowRules: [{ capability: "platform:ios", effect: "require" }],
          }),
        }),
      );

      await reconciler.reconcileNext();

      expect(asked).toBe(false);
      expect(failures).toMatchObject([
        { expectedStatus: "provisioning", code: "provisioner_no_match" },
      ]);
    });

    test("fails for the rejection when the chooser selects nothing", async () => {
      const { store, rebinds, failures } = rejectedEnsure();
      const reconciler = createSidecarAllocationReconciler(
        deps({
          store,
          provisioner: testProvisioner({
            ensure: async () => ({ ...full, retryable: true }),
          }),
          chooser: () => null,
        }),
      );

      await reconciler.reconcileNext();

      expect(rebinds).toEqual([]);
      expect(failures).toMatchObject([
        {
          expectedStatus: "provisioning",
          code: "capacity_exhausted",
          message: "No capacity left",
        },
      ]);
    });

    test("fails the deployment when the chooser throws", async () => {
      const { store, failures } = rejectedEnsure();
      const reconciler = createSidecarAllocationReconciler(
        deps({
          store,
          provisioner: testProvisioner({ ensure: async () => full }),
          chooser: () => {
            throw new Error("Chooser backend unavailable");
          },
        }),
      );

      await reconciler.reconcileNext();

      expect(failures).toMatchObject([
        {
          code: "sidecar_provisioner_choice_failed",
          message: "Chooser backend unavailable",
        },
      ]);
    });

    const kept: {
      retryable: boolean;
      expected: { replaced: string[]; failed: string[] };
    }[] = [
      {
        retryable: true,
        expected: { replaced: ["capacity_exhausted"], failed: [] },
      },
      {
        retryable: false,
        expected: { replaced: [], failed: ["capacity_exhausted"] },
      },
    ];
    test.each(kept)(
      "keeps the provisioner of a deployment that initialized before (retryable: $retryable)",
      async ({ retryable, expected }) => {
        const replaced: string[] = [];
        const { store, rebinds, failures } = rejectedEnsure({
          recordProvisioningAttempt: async () => null,
          beginReplacement: async (args) => {
            replaced.push(args.failureCode);
            return allocation({ status: "replacing", generation: 2 });
          },
        });
        let asked = false;
        const reconciler = createSidecarAllocationReconciler(
          deps({
            store,
            provisioner: testProvisioner({
              ensure: async () => ({ ...full, retryable }),
            }),
            otherProvisioners: [overflow()],
            chooser: (candidates) => {
              asked = true;
              return candidates[1] ?? null;
            },
          }),
        );

        await reconciler.reconcileNext();

        expect(asked).toBe(false);
        expect(rebinds).toEqual([]);
        expect({
          replaced,
          failed: failures.map(({ code }) => code),
        }).toEqual(expected);
      },
    );

    test("stops asking the chooser once the ensure attempts are spent", async () => {
      const released: string[] = [];
      const { store, rebinds, recorded } = rejectedEnsure({
        bindInitialSidecar: async () => ({
          ...provisioning,
          ensureAttempts: 10,
        }),
        beginUnrecoverableRelease: async (args) => {
          released.push(args.failureCode);
          return allocation({ status: "releasing", generation: 2 });
        },
      });
      let asked = false;
      const reconciler = createSidecarAllocationReconciler(
        deps({
          store,
          provisioner: testProvisioner({
            ensure: async () => ({ ...full, retryable: true }),
          }),
          chooser: (candidates) => {
            asked = true;
            return candidates[0] ?? null;
          },
        }),
      );

      await reconciler.reconcileNext();

      expect(asked).toBe(false);
      expect(recorded).toEqual([]);
      expect(rebinds).toEqual([]);
      expect(released).toEqual(["sidecar_provisioning_retry_exhausted"]);
    });

    test.each([
      {
        outcome: "thrown ensure",
        ensure: async (): Promise<EnsureSidecarResult> => {
          throw new Error("Provider timed out");
        },
        code: "ensure_failed",
        message: "Provider timed out",
      },
      {
        outcome: "refused sidecar reuse",
        ensure: async (): Promise<EnsureSidecarResult> => ({
          kind: "accepted",
          sidecarId: "sc-shared",
        }),
        code: "sidecar_reuse_rejected",
        message: "Cannot place work on sidecar sc-shared: it has no free slot",
      },
    ])(
      "records a $outcome and cleans up before another ensure",
      async ({ ensure, code, message }) => {
        const replaced: string[] = [];
        const { store, rebinds, recorded } = rejectedEnsure({
          markAllocated: async () => {
            throw new SidecarReuseRejectedError(
              "sc-shared",
              "it has no free slot",
            );
          },
          beginReplacement: async (args) => {
            replaced.push(args.failureCode);
            return allocation({ status: "replacing", generation: 2 });
          },
        });
        let asked = false;
        const reconciler = createSidecarAllocationReconciler(
          deps({
            store,
            provisioner: testProvisioner({ ensure }),
            chooser: (candidates) => {
              asked = true;
              return candidates[0] ?? null;
            },
          }),
        );

        await reconciler.reconcileNext();

        expect(recorded.map(({ attempt }) => attempt)).toEqual([
          {
            generation: 1,
            provisionerId: "test",
            code,
            message,
            retryable: true,
            cleanupRequired: true,
          },
        ]);
        expect(replaced).toEqual([code]);
        expect(rebinds).toEqual([]);
        expect(asked).toBe(false);
      },
    );

    describe("when the Hub stopped before acting on a failed ensure", () => {
      const rejected = {
        generation: 1,
        ...fullAttempt,
        cleanupRequired: false,
      };

      function interrupted(attempts: readonly (typeof rejected)[] | null) {
        const rebinds: Rebind[] = [];
        const replaced: string[] = [];
        const retired: string[] = [];
        const calls: string[] = [];
        const store = fakeStore({
          claimNextReconcilable: async () => provisioning,
          listProvisioningAttempts: async () => attempts,
          retireSidecar: async ({ sidecarId }) => {
            retired.push(sidecarId);
          },
          rebindAfterEnsureRejection: async (args) => {
            rebinds.push(args);
            return allocation({ generation: 2, ensureAttempts: 1 });
          },
          beginReplacement: async (args) => {
            replaced.push(args.failureCode);
            return allocation({ status: "replacing", generation: 2 });
          },
        });
        const provisioner = testProvisioner({
          async ensure() {
            calls.push("ensure");
            return { kind: "accepted" };
          },
          async destroy() {
            calls.push("destroy");
            return { kind: "destroyed", cleanup: "confirmed" };
          },
        });
        return { store, provisioner, rebinds, replaced, retired, calls };
      }

      test("asks the chooser about a recorded rejection without cleanup", async () => {
        const { store, provisioner, rebinds, replaced, retired, calls } =
          interrupted([rejected]);
        const seen: unknown[] = [];
        const other = overflow();
        const reconciler = createSidecarAllocationReconciler(
          deps({
            store,
            provisioner,
            otherProvisioners: [other],
            chooser: (_candidates, { attempts }) => {
              seen.push(attempts);
              return other;
            },
          }),
        );

        await reconciler.reconcileNext();

        expect(seen).toEqual([[fullAttempt]]);
        expect(retired).toEqual(["sc-new"]);
        expect(rebinds).toMatchObject([
          {
            expectedGeneration: 1,
            binding: { provisionerId: "overflow" },
            failureCode: "capacity_exhausted",
          },
        ]);
        expect(replaced).toEqual([]);
        expect(calls).toEqual([]);
      });

      test("waits for the provisioner of a recorded rejection, then fails with nothing to clean up", async () => {
        const { store, rebinds, replaced, retired } = interrupted([
          { ...rejected, retryable: true },
        ]);
        const waits: string[] = [];
        const failures: Failure[] = [];
        store.scheduleRetry = async (args) => {
          waits.push(args.expectedStatus);
          return provisioning;
        };
        store.failWithoutInfrastructure = async (args) => {
          failures.push(args);
          return allocation({ status: "failed", generation: 1 });
        };
        let at = NOW;
        let asked = false;
        // Only another provisioner is registered; the allocation names "test".
        const reconciler = createSidecarAllocationReconciler({
          ...deps({
            store,
            provisioner: overflow(),
            chooser: (candidates) => {
              asked = true;
              return candidates[0] ?? null;
            },
          }),
          now: () => at,
        });

        await reconciler.reconcileNext();
        expect(waits).toEqual(["provisioning"]);
        expect(failures).toEqual([]);

        at = new Date(NOW.getTime() + 5 * 60_000);
        await reconciler.reconcileNext();

        expect(failures).toMatchObject([
          { expectedStatus: "provisioning", code: "provisioner_unavailable" },
        ]);
        expect(asked).toBe(false);
        expect({ rebinds, replaced }).toEqual({ rebinds: [], replaced: [] });
        expect(retired).toEqual(["sc-new", "sc-new"]);
      });

      test.each([
        { reason: "nothing was recorded", attempts: [] },
        {
          reason: "the record is of an earlier generation",
          attempts: [{ ...rejected, generation: 0 }],
        },
        {
          reason: "the recorded failure may have left capacity",
          attempts: [{ ...rejected, cleanupRequired: true }],
        },
        { reason: "the deployment initialized before", attempts: null },
      ])("cleans up first when $reason", async ({ attempts }) => {
        const { store, provisioner, rebinds, replaced } = interrupted(attempts);
        let asked = false;
        const reconciler = createSidecarAllocationReconciler(
          deps({
            store,
            provisioner,
            chooser: (candidates) => {
              asked = true;
              return candidates[0] ?? null;
            },
          }),
        );

        await reconciler.reconcileNext();

        expect(replaced).toEqual(["ensure_outcome_unknown"]);
        expect(rebinds).toEqual([]);
        expect(asked).toBe(false);
      });
    });

    test.each([
      {
        state: "pending",
        claimed: allocation({
          generation: 2,
          ensureAttempts: 1,
          reconciliationLeaseId: "lease-1",
        }),
        cleanupRequired: false,
      },
      {
        state: "replacing",
        claimed: allocation({
          status: "replacing",
          generation: 2,
          sidecarId: "sc-old",
          ensureAttempts: 1,
          deploymentCleanupConfirmed: true,
          providerHoldReleased: true,
          reconciliationLeaseId: "lease-1",
        }),
        cleanupRequired: true,
      },
    ])(
      "waits for an unavailable provisioner without asking the chooser ($state)",
      async ({ state, claimed, cleanupRequired }) => {
        const waits: string[] = [];
        const store = fakeStore({
          claimNextReconcilable: async () => claimed,
          listProvisioningAttempts: async () => [
            { generation: 1, ...fullAttempt, retryable: true, cleanupRequired },
          ],
          scheduleRetry: async (args) => {
            waits.push(args.expectedStatus);
            return claimed;
          },
        });
        let asked = false;
        // Only another provisioner is registered; the allocation names "test".
        const reconciler = createSidecarAllocationReconciler(
          deps({
            store,
            provisioner: overflow(),
            chooser: (candidates) => {
              asked = true;
              return candidates[0] ?? null;
            },
          }),
        );

        await reconciler.reconcileNext();

        expect(asked).toBe(false);
        expect(waits).toEqual([state]);
      },
    );

    describe("once cleanup of a failed ensure is done", () => {
      const replacing = allocation({
        status: "replacing",
        generation: 2,
        sidecarId: "sc-old",
        ensureAttempts: 1,
        deploymentCleanupConfirmed: true,
        reconciliationLeaseId: "lease-1",
      });
      const thrown = {
        generation: 1,
        provisionerId: "test",
        code: "ensure_failed",
        message: "Provider timed out",
        retryable: true,
        cleanupRequired: true,
      };

      function cleanedUp(attempts: readonly (typeof thrown)[] | null) {
        const bindings: unknown[] = [];
        const failures: Failure[] = [];
        const calls: string[] = [];
        const store = fakeStore({
          claimNextReconcilable: async () => replacing,
          listProvisioningAttempts: async () => attempts,
          bindReplacementSidecar: async (args) => {
            bindings.push(args.binding);
            return allocation({
              ...replacing,
              ...args.binding,
              status: "provisioning",
              generation: 3,
              sidecarId: args.sidecarId,
              connectDeadline: args.connectDeadline,
            });
          },
          markAllocated: async () => null,
          failWithoutInfrastructure: async (args) => {
            failures.push(args);
            return allocation({ status: "failed", generation: 2 });
          },
        });
        const provisioner = testProvisioner({
          async ensure() {
            calls.push("test:ensure");
            return { kind: "accepted" };
          },
          async destroy() {
            calls.push("test:destroy");
            return { kind: "destroyed", cleanup: "confirmed" };
          },
        });
        const other = overflow({
          async ensure() {
            calls.push("overflow:ensure");
            return { kind: "accepted" };
          },
        });
        return { store, provisioner, other, bindings, failures, calls };
      }

      test("ensures on the provisioner the chooser selects", async () => {
        const { store, provisioner, other, bindings, calls } = cleanedUp([
          thrown,
        ]);
        const seen: unknown[] = [];
        const reconciler = createSidecarAllocationReconciler(
          deps({
            store,
            provisioner,
            otherProvisioners: [other],
            chooser: (_candidates, { attempts }) => {
              seen.push(attempts);
              return other;
            },
          }),
        );

        await reconciler.reconcileNext();

        expect(seen).toEqual([
          [
            {
              provisionerId: "test",
              code: "ensure_failed",
              message: "Provider timed out",
              retryable: true,
            },
          ],
        ]);
        expect(bindings).toEqual([
          {
            provisionerId: "overflow",
            provisionerApiVersion: 2,
            provisionerBindingFingerprint: "overflow:v1",
          },
        ]);
        expect(calls).toEqual(["test:destroy", "overflow:ensure"]);
      });

      test("fails for the failed ensure when the chooser selects nothing", async () => {
        const { store, provisioner, bindings, failures, calls } = cleanedUp([
          thrown,
        ]);
        const reconciler = createSidecarAllocationReconciler(
          deps({ store, provisioner, chooser: () => null }),
        );

        await reconciler.reconcileNext();

        expect(failures).toMatchObject([
          {
            expectedStatus: "replacing",
            expectedGeneration: 2,
            code: "ensure_failed",
            message: "Provider timed out",
          },
        ]);
        expect(bindings).toEqual([]);
        expect(calls).toEqual(["test:destroy"]);
      });

      test.each([
        { reason: "the deployment initialized before", attempts: null },
        {
          reason: "the replaced generation's ensure did not fail",
          attempts: [{ ...thrown, generation: 0 }],
        },
      ])("keeps the provisioner when $reason", async ({ attempts }) => {
        const { store, provisioner, other, bindings, calls } =
          cleanedUp(attempts);
        let asked = false;
        const reconciler = createSidecarAllocationReconciler(
          deps({
            store,
            provisioner,
            otherProvisioners: [other],
            chooser: () => {
              asked = true;
              return other;
            },
          }),
        );

        await reconciler.reconcileNext();

        expect(asked).toBe(false);
        expect(bindings).toEqual([
          {
            provisionerId: "test",
            provisionerApiVersion: 2,
            provisionerBindingFingerprint: "test:v1",
          },
        ]);
        expect(calls).toEqual(["test:destroy", "test:ensure"]);
      });
    });
  });

  describe("a paused deployment", () => {
    const overflow = (overrides: Partial<SidecarProvisioner> = {}) =>
      testProvisioner({
        id: "overflow",
        bindingFingerprint: "overflow:v1",
        ...overrides,
      });

    test("is unlinked once its copy is removed, and nothing is placed", async () => {
      const replacing = allocation({
        status: "replacing",
        generation: 2,
        sidecarId: "sc-old",
      });
      const calls: string[] = [];
      const retired: [string, number][] = [];
      let unlinked: unknown;
      const store = fakeStore({
        claimNextReconcilable: async () => replacing,
        getAnchorStandbyState: async () => "paused",
        unlinkPausedDeployment: async (args) => {
          unlinked = args;
          return "unlinked";
        },
      });
      const reconciler = createSidecarAllocationReconciler(
        deps({
          store,
          retired,
          provisioner: testProvisioner({
            async ensure() {
              calls.push("test:ensure");
              return { kind: "accepted" };
            },
            async destroy() {
              calls.push("test:destroy");
              return { kind: "destroyed", cleanup: "confirmed" };
            },
          }),
        }),
      );

      await reconciler.reconcileNext();

      expect(calls).toEqual(["test:destroy"]);
      expect(unlinked).toEqual({
        allocationId: "alloc-1",
        generation: 2,
        expectedLeaseId: "lease-1",
        now: NOW,
      });
      expect(retired).toEqual([["alloc-1", 2]]);
    });

    test("is unlinked once its copy is removed and its hold released, without the provisioner that held it", async () => {
      const removed = allocation({
        status: "replacing",
        generation: 2,
        sidecarId: "sc-old",
        deploymentCleanupConfirmed: true,
        providerHoldReleased: true,
      });
      const retired: [string, number][] = [];
      let unlinked = false;
      const store = fakeStore({
        claimNextReconcilable: async () => removed,
        getAnchorStandbyState: async () => "paused",
        unlinkPausedDeployment: async () => {
          unlinked = true;
          return "unlinked";
        },
      });
      // The provisioner that held the copy is no longer registered.
      const reconciler = createSidecarAllocationReconciler(
        deps({ store, retired, provisioner: overflow() }),
      );

      await reconciler.reconcileNext();

      expect(unlinked).toBe(true);
      expect(retired).toEqual([["alloc-1", 2]]);
    });

    test("waits for its sidecar, not the provisioner, to confirm a removal whose hold is released", async () => {
      const removing = allocation({
        status: "replacing",
        generation: 2,
        sidecarId: "sc-old",
        deploymentCleanupConfirmed: false,
        providerHoldReleased: true,
      });
      const waits: boolean[] = [];
      const store = fakeStore({
        claimNextReconcilable: async () => removing,
        getAnchorStandbyState: async () => "paused",
        recordCleanupConnection: async ({ connected }) => {
          waits.push(connected);
          return allocation({
            ...removing,
            connectDeadline: new Date(NOW.getTime() + 60_000),
          });
        },
      });
      const reconciler = createSidecarAllocationReconciler(
        deps({ store, ready: false, provisioner: overflow() }),
      );

      await reconciler.reconcileNext();

      expect(waits).toEqual([false]);
    });

    // A wake begins as a replacement whose cleanup is done.
    const resuming = allocation({
      status: "replacing",
      generation: 3,
      deploymentCleanupConfirmed: true,
      providerHoldReleased: true,
    });

    function woken(
      attempts: Awaited<
        ReturnType<AllocationStore["listProvisioningAttempts"]>
      > = [],
    ) {
      const bindings: unknown[] = [];
      const failures: Parameters<
        AllocationStore["failWithoutInfrastructure"]
      >[0][] = [];
      const store = fakeStore({
        claimNextReconcilable: async () => resuming,
        getAnchorStandbyState: async () => "resuming",
        listProvisioningAttempts: async () => attempts,
        bindReplacementSidecar: async (args) => {
          bindings.push(args.binding);
          return allocation({
            ...resuming,
            ...args.binding,
            status: "provisioning",
            generation: 4,
            sidecarId: args.sidecarId,
            connectDeadline: args.connectDeadline,
          });
        },
        markAllocated: async () => null,
        failWithoutInfrastructure: async (args) => {
          failures.push(args);
          return allocation({ status: "unlinked", generation: 3 });
        },
      });
      return { store, bindings, failures };
    }

    test("is placed by the chooser when woken, whatever held its last copy", async () => {
      const { store, bindings } = woken();
      const contexts: unknown[] = [];
      const ensured: string[] = [];
      // The provisioner that held the last copy is no longer registered.
      const reconciler = createSidecarAllocationReconciler(
        deps({
          store,
          provisioner: overflow({
            async ensure() {
              ensured.push("overflow");
              return { kind: "accepted" };
            },
          }),
          chooser: (candidates, { purpose, attempts }) => {
            contexts.push({ purpose, attempts });
            return candidates[0] ?? null;
          },
        }),
      );

      await reconciler.reconcileNext();

      expect(contexts).toEqual([{ purpose: "resume", attempts: [] }]);
      expect(bindings).toEqual([
        {
          provisionerId: "overflow",
          provisionerApiVersion: 2,
          provisionerBindingFingerprint: "overflow:v1",
        },
      ]);
      expect(ensured).toEqual(["overflow"]);
    });

    test("tells the chooser which ensures of its wake failed", async () => {
      const { store } = woken([
        {
          generation: 3,
          provisionerId: "test",
          code: "capacity_exhausted",
          message: "No capacity left",
          retryable: false,
          cleanupRequired: false,
        },
      ]);
      const seen: unknown[] = [];
      const reconciler = createSidecarAllocationReconciler(
        deps({
          store,
          otherProvisioners: [overflow()],
          chooser: (candidates, { attempts }) => {
            seen.push(attempts);
            return candidates.find(({ id }) => id === "overflow") ?? null;
          },
        }),
      );

      await reconciler.reconcileNext();

      expect(seen).toEqual([
        [
          {
            provisionerId: "test",
            code: "capacity_exhausted",
            message: "No capacity left",
            retryable: false,
          },
        ],
      ]);
    });

    test("stays without capacity when the chooser selects nothing for its wake", async () => {
      const { store, bindings, failures } = woken();
      const reconciler = createSidecarAllocationReconciler(
        deps({ store, chooser: () => null }),
      );

      await reconciler.reconcileNext();

      // The store leaves it unlinked and paused, since its wake ended.
      expect(failures).toMatchObject([
        {
          expectedStatus: "replacing",
          expectedGeneration: 3,
          code: "provisioner_declined",
        },
      ]);
      expect(bindings).toEqual([]);
    });

    test("is retired, not fenced, when its wake spends the ensure attempts", async () => {
      const { failures } = woken();
      const fences: [string, number][] = [];
      const retired: [string, number][] = [];
      const store = fakeStore({
        claimNextReconcilable: async () => ({
          ...resuming,
          ensureAttempts: 10,
        }),
        getAnchorStandbyState: async () => "resuming",
        failWithoutInfrastructure: async (args) => {
          failures.push(args);
          return allocation({ status: "unlinked", generation: 3 });
        },
      });
      const reconciler = createSidecarAllocationReconciler(
        deps({ store, fences, retired }),
      );

      await reconciler.reconcileNext();

      expect(failures).toMatchObject([
        { code: "sidecar_provisioning_retry_exhausted" },
      ]);
      // The first fence is the reconcile pass's own.
      expect(fences).toEqual([["alloc-1", 3]]);
      expect(retired).toEqual([["alloc-1", 3]]);
    });
  });

  test("backs off before replacing an unknown ensure outcome", async () => {
    const pending = allocation();
    const provisioning = allocation({
      status: "provisioning",
      generation: 1,
      sidecarId: "sc-new",
      connectDeadline: new Date(NOW.getTime() + 120_000),
      reconciliationLeaseId: "lease-1",
    });
    let replacement:
      | Parameters<AllocationStore["beginReplacement"]>[0]
      | undefined;
    const store = fakeStore({
      claimNextReconcilable: async () => pending,
      bindInitialSidecar: async () => provisioning,
      beginReplacement: async (args) => {
        replacement = args;
        return allocation({ status: "replacing", generation: 2 });
      },
    });
    const provisioner = testProvisioner({
      async ensure() {
        throw new Error("provider request timed out");
      },
    });
    const reconciler = createSidecarAllocationReconciler({
      ...deps({ store, provisioner }),
      retryDelayMs: () => 5_000,
    });

    await reconciler.reconcileNext();

    expect(replacement).toMatchObject({
      failureCode: "ensure_failed",
      failureMessage: "provider request timed out",
      nextAttemptAt: new Date(NOW.getTime() + 5_000),
    });
  });

  test("backs off after an unexpected failure before a connection deadline exists", async () => {
    const pending = allocation({ reconciliationLeaseId: "lease-1" });
    let parked:
      | {
          allocationId: string;
          leaseId: string;
          policy: Parameters<SidecarAllocationStore["parkReconciliation"]>[2];
        }
      | undefined;
    const retryAttempts: number[] = [];
    const store = fakeStore({
      claimNextReconcilable: async () => pending,
      bindInitialSidecar: async () => {
        throw new Error("database temporarily unavailable");
      },
      parkReconciliation: async (allocationId, leaseId, policy) => {
        parked = { allocationId, leaseId, policy };
        return true;
      },
    });
    const reconciler = createSidecarAllocationReconciler({
      ...deps({ store }),
      retryDelayMs: (attempt) => {
        retryAttempts.push(attempt);
        return 30_000;
      },
    });

    await reconciler.reconcileNext();

    expect(retryAttempts).toEqual([5]);
    expect(parked).toEqual({
      allocationId: "alloc-1",
      leaseId: "lease-1",
      policy: {
        kind: "retry-after-error",
        notBefore: new Date(NOW.getTime() + 30_000),
      },
    });
  });

  test("advances an uncertain provisioning generation after restart", async () => {
    const provisioning = allocation({
      status: "provisioning",
      generation: 1,
      sidecarId: "sc-old",
    });
    const replacing = allocation({
      ...provisioning,
      status: "replacing",
      generation: 2,
    });
    const fences: [string, number][] = [];
    let replacement:
      | { expectedLeaseId: string; nextAttemptAt: Date }
      | undefined;
    const store = fakeStore({
      claimNextReconcilable: async () => provisioning,
      beginReplacement: async (args) => {
        replacement = {
          expectedLeaseId: args.expectedLeaseId,
          nextAttemptAt: args.nextAttemptAt,
        };
        return replacing;
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({ store, fences }),
    );

    await reconciler.reconcileNext();

    expect(fences).toEqual([
      ["alloc-1", 1],
      ["alloc-1", 2],
    ]);
    expect(replacement).toEqual({
      expectedLeaseId: "lease-1",
      nextAttemptAt: new Date(NOW.getTime() + 1_000),
    });
  });

  test("destroys the old worker before ensuring its replacement", async () => {
    const replacing = allocation({
      status: "replacing",
      generation: 2,
      sidecarId: "sc-old",
      externalRef: "vm-old",
    });
    const provisioning = allocation({
      ...replacing,
      status: "provisioning",
      generation: 3,
      sidecarId: "sc-new",
      connectDeadline: new Date(NOW.getTime() + 120_000),
    });
    const allocated = allocation({
      ...provisioning,
      status: "allocated",
      ensureAcceptedGeneration: 3,
    });
    const calls: string[] = [];
    const provisioner = testProvisioner({
      async destroy(request) {
        expect(request.generation).toBe(2);
        calls.push("destroy");
        return { kind: "destroyed", cleanup: "confirmed" };
      },
      async ensure(request) {
        expect(request.generation).toBe(3);
        calls.push("ensure");
        return { kind: "accepted" };
      },
    });
    const store = fakeStore({
      claimNextReconcilable: async () => replacing,
      bindReplacementSidecar: async () => {
        calls.push("bind");
        return provisioning;
      },
      markAllocated: async () => allocated,
      markConnectionReady: async () => allocated,
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({ store, provisioner }),
    );

    await reconciler.reconcileNext();

    expect(calls).toEqual(["destroy", "bind", "ensure"]);
  });

  test("retries when identity validation fails inside the connection wait", async () => {
    const allocated = allocation({
      status: "allocated",
      generation: 1,
      sidecarId: "sc-current",
      ensureAcceptedGeneration: 1,
      connectDeadline: NOW,
      reconciliationLeaseId: "lease-1",
    });
    let released = false;
    let parked:
      | {
          allocationId: string;
          leaseId: string;
          policy: Parameters<SidecarAllocationStore["parkReconciliation"]>[2];
        }
      | undefined;
    const store = fakeStore({
      claimNextReconcilable: async () => allocated,
      beginReplacement: async () => {
        released = true;
        return null;
      },
      beginUnrecoverableRelease: async () => {
        released = true;
        return null;
      },
      parkReconciliation: async (allocationId, leaseId, policy) => {
        parked = { allocationId, leaseId, policy };
        return true;
      },
    });
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store,
        ready: false,
        waitError: new SidecarIdentityValidationError(
          "alloc-1",
          1,
          new Error("statement timeout"),
        ),
      }),
      retryDelayMs: () => 30_000,
    });

    await reconciler.reconcileNext();

    expect(released).toBe(false);
    expect(parked).toEqual({
      allocationId: "alloc-1",
      leaseId: "lease-1",
      policy: {
        kind: "retry-after-error",
        notBefore: new Date(NOW.getTime() + 30_000),
      },
    });
  });

  test("retries when the initial readiness check cannot validate identity", async () => {
    const allocated = allocation({
      status: "allocated",
      generation: 1,
      sidecarId: "sc-current",
      ensureAcceptedGeneration: 1,
      connectDeadline: NOW,
      reconciliationLeaseId: "lease-1",
    });
    let released = false;
    let parked:
      | {
          allocationId: string;
          leaseId: string;
          policy: Parameters<SidecarAllocationStore["parkReconciliation"]>[2];
        }
      | undefined;
    const store = fakeStore({
      claimNextReconcilable: async () => allocated,
      beginReplacement: async () => {
        released = true;
        return null;
      },
      beginUnrecoverableRelease: async () => {
        released = true;
        return null;
      },
      parkReconciliation: async (allocationId, leaseId, policy) => {
        parked = { allocationId, leaseId, policy };
        return true;
      },
    });
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store,
        readyError: new SidecarIdentityValidationError(
          "alloc-1",
          1,
          new Error("statement timeout"),
        ),
      }),
      retryDelayMs: () => 30_000,
    });

    await reconciler.reconcileNext();

    expect(released).toBe(false);
    expect(parked).toEqual({
      allocationId: "alloc-1",
      leaseId: "lease-1",
      policy: {
        kind: "retry-after-error",
        notBefore: new Date(NOW.getTime() + 30_000),
      },
    });
  });

  test("retries initialization without replacing a connected generation", async () => {
    const allocated = allocation({
      status: "allocated",
      generation: 1,
      sidecarId: "sc-current",
      ensureAcceptedGeneration: 1,
      connectDeadline: NOW,
      ensureAttempts: 1,
      reconciliationLeaseId: "lease-1",
    });
    let claimed = false;
    let scheduled: Parameters<AllocationStore["scheduleRetry"]>[0] | undefined;
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return allocated;
      },
      scheduleRetry: async (args) => {
        scheduled = args;
        return allocated;
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        ready: true,
        onReady: async () => {
          throw new Error("catalog temporarily unavailable");
        },
      }),
    );

    await reconciler.reconcileNext();

    expect(scheduled).toEqual({
      allocationId: "alloc-1",
      expectedStatus: "allocated",
      expectedGeneration: 1,
      nextAttemptAt: new Date(NOW.getTime() + 30_000),
      expectedLeaseId: "lease-1",
      failure: {
        code: "sidecar_initialization_failed",
        message: "catalog temporarily unavailable",
      },
      now: NOW,
    });
  });

  test("retries a first deploy that failed before its frame was sent, from its first failure", async () => {
    for (const firstDeployFailedAt of [
      undefined,
      new Date(NOW.getTime() - 30_000),
    ]) {
      const allocated = allocation({
        status: "allocated",
        generation: 1,
        sidecarId: "sc-current",
        ensureAcceptedGeneration: 1,
        reconciliationLeaseId: "lease-1",
        ...(firstDeployFailedAt !== undefined ? { firstDeployFailedAt } : {}),
      });
      let claimed = false;
      let scheduled:
        | Parameters<AllocationStore["scheduleRetry"]>[0]
        | undefined;
      const store = fakeStore({
        claimNextReconcilable: async () => {
          if (claimed) return null;
          claimed = true;
          return allocated;
        },
        scheduleRetry: async (args) => {
          scheduled = args;
          return allocated;
        },
      });
      const reconciler = createSidecarAllocationReconciler(
        deps({
          store,
          ready: true,
          onReady: async () => {
            throw new SidecarFirstDeployError(
              new Error("catalog temporarily unavailable"),
            );
          },
        }),
      );

      await reconciler.reconcileNext();

      expect(scheduled).toEqual({
        allocationId: "alloc-1",
        expectedStatus: "allocated",
        expectedGeneration: 1,
        nextAttemptAt: new Date(NOW.getTime() + 30_000),
        expectedLeaseId: "lease-1",
        failure: {
          code: "sidecar_initialization_failed",
          message: "catalog temporarily unavailable",
        },
        firstDeployFailedAt: firstDeployFailedAt ?? NOW,
        now: NOW,
      });
    }
  });

  test("fails a first deploy that keeps failing for a minute", async () => {
    const allocated = allocation({
      status: "allocated",
      generation: 1,
      sidecarId: "sc-current",
      ensureAcceptedGeneration: 1,
      reconciliationLeaseId: "lease-1",
      firstDeployFailedAt: new Date(NOW.getTime() - 60_000),
    });
    const releasing = allocation({
      status: "releasing",
      generation: 2,
      sidecarId: "sc-current",
    });
    let claimed = false;
    let released:
      | Parameters<AllocationStore["beginUnrecoverableRelease"]>[0]
      | undefined;
    const fences: [string, number][] = [];
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return allocated;
      },
      beginUnrecoverableRelease: async (args) => {
        released = args;
        return releasing;
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        fences,
        ready: true,
        onReady: async () => {
          throw new SidecarFirstDeployError(
            new Error("catalog temporarily unavailable"),
          );
        },
      }),
    );

    await reconciler.reconcileNext();

    expect(released).toMatchObject({
      allocationId: "alloc-1",
      expectedGeneration: 1,
      expectedLeaseId: "lease-1",
      failureCode: "sidecar_initialization_failed",
      failureMessage:
        "The first deploy kept failing for 60 seconds: catalog temporarily unavailable",
    });
    expect(fences).toEqual([
      ["alloc-1", 1],
      ["alloc-1", 2],
    ]);
  });

  test.each(["uncertain", "rejected"] as const)(
    "releases a generation after an %s initialization with its actual cause",
    async (outcome) => {
      const allocated = allocation({
        status: "allocated",
        generation: 1,
        sidecarId: "sc-current",
        ensureAcceptedGeneration: 1,
        connectDeadline: NOW,
        reconciliationLeaseId: "lease-1",
      });
      const releasing = allocation({
        status: "releasing",
        generation: 2,
        sidecarId: "sc-current",
      });
      let claimed = false;
      let released:
        | Parameters<AllocationStore["beginUnrecoverableRelease"]>[0]
        | undefined;
      const fences: [string, number][] = [];
      const store = fakeStore({
        claimNextReconcilable: async () => {
          if (claimed) return null;
          claimed = true;
          return allocated;
        },
        beginUnrecoverableRelease: async (args) => {
          released = args;
          return releasing;
        },
      });
      const reconciler = createSidecarAllocationReconciler(
        deps({
          store,
          fences,
          ready: true,
          onReady: async () => {
            if (outcome === "rejected")
              throw new DeploymentRejectedError(
                "capacity_full",
                "No active slot",
              );
            throw new SessionLaunchError(new Error("deploy failed"), true);
          },
        }),
      );

      await reconciler.reconcileNext();

      expect(released).toMatchObject({
        allocationId: "alloc-1",
        expectedGeneration: 1,
        expectedLeaseId: "lease-1",
        failureCode:
          outcome === "rejected"
            ? "sidecar_deployment_rejected"
            : "sidecar_initialization_uncertain",
        failureMessage:
          outcome === "rejected" ? "No active slot" : "deploy failed",
        onlyIfInitializationIncomplete: true,
      });
      expect(fences).toEqual([
        ["alloc-1", 1],
        ["alloc-1", 2],
      ]);
    },
  );

  test("releases a generation whose sidecar no longer holds its deployment", async () => {
    const allocated = allocation({
      status: "allocated",
      generation: 1,
      sidecarId: "sc-current",
      ensureAcceptedGeneration: 1,
      connectDeadline: NOW,
      reconciliationLeaseId: "lease-1",
    });
    let claimed = false;
    let released:
      | Parameters<AllocationStore["beginUnrecoverableRelease"]>[0]
      | undefined;
    const fences: [string, number][] = [];
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return allocated;
      },
      beginUnrecoverableRelease: async (args) => {
        released = args;
        return allocation({ status: "releasing", generation: 2 });
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        fences,
        ready: true,
        onReady: async () => {
          throw new SidecarDeploymentMissingError("alloc-1", 1);
        },
      }),
    );

    await reconciler.reconcileNext();

    // A completed initialization is no reason to keep it: the sidecar's own
    // report says the deployment is gone.
    expect(released).toEqual({
      expectedStatus: "allocated",
      allocationId: "alloc-1",
      expectedGeneration: 1,
      expectedLeaseId: "lease-1",
      failureCode: "sidecar_deployment_missing",
      failureMessage:
        "The sidecar of allocation alloc-1 generation 1 no longer holds its deployment",
      now: NOW,
    });
    expect(fences).toEqual([
      ["alloc-1", 1],
      ["alloc-1", 2],
    ]);
  });

  test("fails a deployment its sidecar reports stopped and keeps the capacity", async () => {
    const allocated = allocation({
      status: "allocated",
      generation: 1,
      sidecarId: "sc-current",
      ensureAcceptedGeneration: 1,
      connectDeadline: NOW,
      reconciliationLeaseId: "lease-1",
    });
    let claimed = false;
    const calls: unknown[] = [];
    const fences: [string, number][] = [];
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return allocated;
      },
      failStoppedDeployment: async (args) => {
        calls.push(["fail", args]);
        return allocated;
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        fences,
        ready: true,
        onReady: async () => {
          throw new SidecarDeploymentStoppedError("The child ended itself");
        },
      }),
    );

    await reconciler.reconcileNext();

    // One store call fails it and settles it, keeping the reason: marking the
    // connection ready separately would clear it.
    expect(calls).toEqual([
      [
        "fail",
        {
          allocationId: "alloc-1",
          expectedGeneration: 1,
          expectedLeaseId: "lease-1",
          failureCode: "sidecar_deployment_stopped",
          failureMessage: "The child ended itself",
          now: NOW,
        },
      ],
    ]);
    // The generation is not fenced: its stopped copy stays for inspection.
    expect(fences).toEqual([["alloc-1", 1]]);
  });

  test("fences the generation a paused deployment's stopped copy leaves", async () => {
    const allocated = allocation({
      status: "allocated",
      generation: 1,
      sidecarId: "sc-current",
      ensureAcceptedGeneration: 1,
      connectDeadline: NOW,
      reconciliationLeaseId: "lease-1",
    });
    let claimed = false;
    const fences: [string, number][] = [];
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return allocated;
      },
      // The store removes a paused deployment's copy instead of failing it.
      failStoppedDeployment: async () =>
        allocation({
          status: "replacing",
          generation: 2,
          sidecarId: "sc-current",
        }),
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        fences,
        ready: true,
        onReady: async () => {
          throw new SidecarDeploymentStoppedError("The child ended itself");
        },
      }),
    );

    await reconciler.reconcileNext();

    expect(fences).toEqual([
      ["alloc-1", 1],
      ["alloc-1", 2],
    ]);
  });

  test("looks again while the Hub waits for a stopped deployment's history", async () => {
    const allocated = allocation({
      status: "allocated",
      generation: 1,
      sidecarId: "sc-current",
      ensureAcceptedGeneration: 1,
      connectDeadline: NOW,
      reconciliationLeaseId: "lease-1",
    });
    let claimed = false;
    const calls: unknown[] = [];
    const retryAt = new Date(NOW.getTime() + 1_000);
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return allocated;
      },
      scheduleRetry: async (args) => {
        calls.push(["retry", args]);
        return allocated;
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        ready: true,
        onReady: async () => {
          throw new SidecarDeploymentHistoryPendingError(
            "refs/heads/main is at b on the Hub and c on the worker",
            retryAt,
          );
        },
      }),
    );

    await reconciler.reconcileNext();

    expect(calls).toEqual([
      [
        "retry",
        {
          allocationId: "alloc-1",
          expectedStatus: "allocated",
          expectedGeneration: 1,
          expectedLeaseId: "lease-1",
          nextAttemptAt: retryAt,
          now: NOW,
        },
      ],
    ]);
  });

  test("does not fence a newer generation after losing the release race", async () => {
    const allocated = allocation({
      status: "allocated",
      generation: 1,
      sidecarId: "sc-current",
      ensureAcceptedGeneration: 1,
      connectDeadline: NOW,
      reconciliationLeaseId: "lease-1",
    });
    let claimed = false;
    const fences: [string, number][] = [];
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return allocated;
      },
      beginUnrecoverableRelease: async () => null,
      scheduleRetry: async () => null,
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        fences,
        ready: true,
        onReady: async () => {
          throw new SessionLaunchError(new Error("deploy failed"), true);
        },
      }),
    );

    await reconciler.reconcileNext();

    expect(fences).toEqual([["alloc-1", 1]]);
  });

  test("marks a connected generation ready after initialization succeeds", async () => {
    const allocated = allocation({
      status: "allocated",
      generation: 1,
      sidecarId: "sc-current",
      ensureAcceptedGeneration: 1,
      connectDeadline: NOW,
      reconciliationLeaseId: "lease-1",
    });
    let claimed = false;
    const calls: string[] = [];
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return allocated;
      },
      markConnectionReady: async () => {
        calls.push("ready");
        return allocated;
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        ready: true,
        onReady: async () => {
          calls.push("initialize");
        },
      }),
    );

    await reconciler.reconcileNext();

    expect(calls).toEqual(["initialize", "ready"]);
  });

  test("syncs the sidecar's bindings only for a binding not yet attached", async () => {
    const allocated = allocation({
      status: "allocated",
      generation: 1,
      sidecarId: "sc-connected",
      ensureAcceptedGeneration: 1,
      connectDeadline: NOW,
      reconciliationLeaseId: "lease-1",
    });
    for (const { readyOnlyAfterSync, expected } of [
      // The sync queues behind the sidecar's other frames, so an attached
      // binding skips it.
      { readyOnlyAfterSync: false, expected: ["ready"] },
      {
        readyOnlyAfterSync: true,
        expected: ["sync:sc-connected", "ready"],
      },
    ]) {
      let claimed = false;
      const checks: string[] = [];
      const store = fakeStore({
        claimNextReconcilable: async () => {
          if (claimed) return null;
          claimed = true;
          return allocated;
        },
        markConnectionReady: async () => allocated,
      });
      const reconciler = createSidecarAllocationReconciler(
        deps({ store, ready: true, readyOnlyAfterSync, checks }),
      );

      await reconciler.reconcileNext();

      expect(checks).toEqual(expected);
    }
  });

  test("does not release capacity when the final ready write fails", async () => {
    const allocated = allocation({
      status: "allocated",
      generation: 1,
      sidecarId: "sc-current",
      ensureAcceptedGeneration: 1,
      connectDeadline: NOW,
      reconciliationLeaseId: "lease-1",
    });
    let claimed = false;
    let releaseStarted = false;
    let parked = false;
    const store = fakeStore({
      claimNextReconcilable: async () => {
        if (claimed) return null;
        claimed = true;
        return allocated;
      },
      beginUnrecoverableRelease: async () => {
        releaseStarted = true;
        return allocation({ status: "releasing", generation: 2 });
      },
      markConnectionReady: async () => {
        throw new Error("database temporarily unavailable");
      },
      parkReconciliation: async () => {
        parked = true;
        return true;
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({ store, ready: true, onReady: () => Promise.resolve() }),
    );

    await reconciler.reconcileNext();

    expect(releaseStarted).toBe(false);
    expect(parked).toBe(true);
  });

  test("fails a lost worker that reported its deployment stopped for the reason it gave", async () => {
    const allocated = allocation({
      status: "allocated",
      generation: 1,
      sidecarId: "sc-old",
      ensureAcceptedGeneration: 1,
      connectDeadline: NOW,
    });
    let failure:
      | Parameters<AllocationStore["beginUnrecoverableRelease"]>[0]
      | undefined;
    const store = fakeStore({
      claimNextReconcilable: async () => allocated,
      beginUnrecoverableRelease: async (args) => {
        failure = args;
        return allocation({
          status: "releasing",
          generation: 2,
          sidecarId: "sc-old",
        });
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        ready: false,
        waitError: new Error("connect timeout"),
        reportedStop: "Its workflow child ended itself (running): crash loop",
      }),
    );

    await reconciler.reconcileNext();

    expect(failure).toMatchObject({
      failureCode: "sidecar_deployment_stopped",
      failureMessage:
        "Its workflow child ended itself (running): crash loop; its sidecar disconnected, and history the Hub never received may be lost",
    });
  });

  test("fails a lost allocated worker", async () => {
    const allocated = allocation({
      status: "allocated",
      generation: 1,
      sidecarId: "sc-old",
      ensureAcceptedGeneration: 1,
      connectDeadline: NOW,
    });
    const releasing = allocation({
      status: "releasing",
      generation: 2,
      sidecarId: "sc-old",
    });
    let failure:
      | { failureCode: string; failureMessage: string; expectedLeaseId: string }
      | undefined;
    const fences: [string, number][] = [];
    const store = fakeStore({
      claimNextReconcilable: async () => allocated,
      beginUnrecoverableRelease: async (args) => {
        failure = {
          failureCode: args.failureCode,
          failureMessage: args.failureMessage,
          expectedLeaseId: args.expectedLeaseId,
        };
        return releasing;
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        fences,
        ready: false,
        waitError: new Error("connect timeout"),
      }),
    );

    await reconciler.reconcileNext();

    expect(failure).toEqual({
      failureCode: "sidecar_connect_failed",
      failureMessage: "connect timeout",
      expectedLeaseId: "lease-1",
    });
    expect(fences).toEqual([
      ["alloc-1", 1],
      ["alloc-1", 2],
    ]);
  });

  test("replaces a lost allocated worker when the run is parked", async () => {
    const allocated = allocation({
      status: "allocated",
      generation: 1,
      sidecarId: "sc-old",
      ensureAcceptedGeneration: 1,
      connectDeadline: NOW,
    });
    let replacement:
      | Parameters<AllocationStore["beginReplacement"]>[0]
      | undefined;
    const fences: [string, number][] = [];
    const store = fakeStore({
      claimNextReconcilable: async () => allocated,
      beginReplacement: async (args) => {
        replacement = args;
        return allocation({
          status: "replacing",
          generation: 2,
          sidecarId: "sc-old",
        });
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        fences,
        ready: false,
        waitError: new Error("connect timeout"),
        classifyParkedRun: async () => ({
          verdict: "parked",
          reason: "resume guard would re-attach a park",
        }),
      }),
    );

    await reconciler.reconcileNext();

    expect(replacement).toMatchObject({
      allocationId: "alloc-1",
      expectedStatus: "allocated",
      expectedGeneration: 1,
      expectedLeaseId: "lease-1",
      failureCode: "sidecar_connect_failed",
      failureMessage: "connect timeout",
    });
    expect(replacement?.onlyIfInitializationIncomplete).toBeUndefined();
    expect(fences).toEqual([
      ["alloc-1", 1],
      ["alloc-1", 2],
    ]);
  });

  test("ends a wake whose new copy never connects, though its run is parked", async () => {
    const woken = allocation({
      status: "allocated",
      generation: 2,
      sidecarId: "sc-new",
      ensureAcceptedGeneration: 2,
      connectDeadline: NOW,
    });
    let released:
      | Parameters<AllocationStore["beginUnrecoverableRelease"]>[0]
      | undefined;
    let replaced = false;
    let classified = false;
    const store = fakeStore({
      claimNextReconcilable: async () => woken,
      getAnchorStandbyState: async () => "resuming",
      beginUnrecoverableRelease: async (args) => {
        released = args;
        return allocation({ status: "replacing", generation: 3 });
      },
      beginReplacement: async () => {
        replaced = true;
        return null;
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        ready: false,
        waitError: new Error("connect timeout"),
        classifyParkedRun: async () => {
          classified = true;
          return { verdict: "parked", reason: "parked before the pause" };
        },
      }),
    );

    await reconciler.reconcileNext();

    expect(released).toMatchObject({
      allocationId: "alloc-1",
      expectedStatus: "allocated",
      expectedGeneration: 2,
      expectedLeaseId: "lease-1",
      failureCode: "sidecar_connect_failed",
      failureMessage: "connect timeout",
    });
    expect(replaced).toBe(false);
    expect(classified).toBe(false);
  });

  test.each(["not-parked", "unknown"] as const)(
    "releases a lost allocated worker when classification is %s",
    async (verdict) => {
      const allocated = allocation({
        status: "allocated",
        generation: 1,
        sidecarId: "sc-old",
        ensureAcceptedGeneration: 1,
        connectDeadline: NOW,
      });
      let failure:
        | {
            failureCode: string;
            failureMessage: string;
            expectedLeaseId: string;
          }
        | undefined;
      const store = fakeStore({
        claimNextReconcilable: async () => allocated,
        beginUnrecoverableRelease: async (args) => {
          failure = {
            failureCode: args.failureCode,
            failureMessage: args.failureMessage,
            expectedLeaseId: args.expectedLeaseId,
          };
          return allocation({ status: "releasing", generation: 2 });
        },
      });
      const reconciler = createSidecarAllocationReconciler(
        deps({
          store,
          ready: false,
          waitError: new Error("connect timeout"),
          classifyParkedRun: async () => ({
            verdict,
            reason: "resume guard found no re-attachable park",
          }),
        }),
      );

      await reconciler.reconcileNext();

      expect(failure).toEqual({
        failureCode: "sidecar_connect_failed",
        failureMessage: "connect timeout",
        expectedLeaseId: "lease-1",
      });
    },
  );

  test("an initialization lease does not ask whether the run is parked", async () => {
    const current = allocation({
      status: "allocated",
      generation: 1,
      ensureAcceptedGeneration: 1,
      initializationLeaseId: "old-owner",
    });
    let asked = false;
    let released:
      | Parameters<AllocationStore["beginUnrecoverableRelease"]>[0]
      | undefined;
    const store = fakeStore({
      claimNextReconcilable: async () => current,
      beginUnrecoverableRelease: async (args) => {
        released = args;
        return { ...current, status: "releasing", generation: 2 };
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        ready: false,
        waitError: new Error("must not wait"),
        classifyParkedRun: async () => {
          asked = true;
          return { verdict: "parked", reason: "would have replaced" };
        },
      }),
    );

    await reconciler.reconcileNext();

    expect(asked).toBe(false);
    expect(released).toMatchObject({
      onlyIfInitializationIncomplete: true,
      expectedInitializationLeaseId: "old-owner",
      failureCode: "sidecar_initialization_uncertain",
    });
  });

  test("rebuilds fences without erasing durable retry schedules", async () => {
    const { nextAttemptAt: _nextAttemptAt, ...unscheduled } = allocation({
      id: "alloc-unscheduled",
      generation: 2,
      status: "replacing",
    });
    const active = [
      allocation({
        id: "alloc-a",
        generation: 1,
        status: "replacing",
        nextAttemptAt: new Date(NOW.getTime() + 30_000),
      }),
      unscheduled,
      allocation({
        id: "alloc-b",
        status: "allocated",
        generation: 4,
        connectDeadline: new Date(NOW.getTime() - 60_000),
      }),
    ];
    const wakes: [string, number][] = [];
    const reconnects: unknown[] = [];
    const fences: [string, number][] = [];
    const store = fakeStore({
      listActive: async () => active,
      wakeReconciliation: async (id, generation) => {
        wakes.push([id, generation]);
        return true;
      },
      scheduleReconnectAfterHubStart: async (args) => {
        reconnects.push(args);
        return active[2] ?? null;
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({ store, fences }),
    );

    await reconciler.initialize();

    expect(fences).toEqual([
      ["alloc-a", 1],
      ["alloc-unscheduled", 2],
      ["alloc-b", 4],
    ]);
    expect(wakes).toEqual([["alloc-unscheduled", 2]]);
    // Both windows count from Hub start; the store picks the one that applies.
    expect(reconnects).toEqual([
      {
        allocationId: "alloc-b",
        generation: 4,
        now: NOW,
        firstConnectDeadline: new Date(NOW.getTime() + 120_000),
      },
    ]);
  });

  test("only startup loads all failed cleanup obligations to rebuild their fences", async () => {
    let startupReads = 0;
    let repairReads = 0;
    const failed = allocation({
      status: "destroy_failed",
      failureCode: SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE,
      generation: 2,
      sidecarId: "sc-shared",
    });
    const fences: [string, number][] = [];
    const store = fakeStore({
      listActive: async () => {
        startupReads++;
        return [failed];
      },
      listForConnectionRepair: async () => {
        repairReads++;
        return [];
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({ store, fences }),
    );
    await reconciler.initialize();
    await reconciler.repairUnscheduledConnections();
    await reconciler.repairUnscheduledConnections();
    expect(startupReads).toBe(1);
    expect(repairReads).toBe(2);
    expect(fences).toEqual([[failed.id, failed.generation]]);
  });

  test("durably starts the disconnect limit and wakes the exact generation on reconnect", async () => {
    const calls: string[] = [];
    const store = fakeStore({
      markConnectionLost: async (args) => {
        calls.push(
          `lost:${args.allocationId}:${String(args.generation)}:${String(args.now?.toISOString())}`,
        );
        return allocation({ status: "allocated", generation: args.generation });
      },
      wakeReconciliation: async (id, generation) => {
        calls.push(`connected:${id}:${String(generation)}`);
        return true;
      },
    });
    const reconciler = createSidecarAllocationReconciler(deps({ store }));

    await reconciler.handleDisconnect({
      allocationId: "alloc-1",
      generation: 3,
    });
    await reconciler.handleConnected({
      allocationId: "alloc-1",
      generation: 3,
    });

    expect(calls).toEqual([
      `lost:alloc-1:3:${NOW.toISOString()}`,
      "connected:alloc-1:3",
    ]);
  });

  test("repairs an unscheduled allocation after its disconnect write fails", async () => {
    const { nextAttemptAt: _nextAttemptAt, ...unscheduled } = allocation({
      status: "allocated",
      generation: 3,
      ensureAcceptedGeneration: 3,
    });
    const repairs: [string, number, Date | undefined][] = [];
    const store = fakeStore({
      listActive: async () => [unscheduled],
      markConnectionLost: async () => {
        throw new Error("database unavailable");
      },
      scheduleReconnectIfUnscheduled: async (args) => {
        repairs.push([args.allocationId, args.generation, args.now]);
        return unscheduled;
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({ store, ready: false }),
    );

    await expect(
      reconciler.handleDisconnect({
        allocationId: "alloc-1",
        generation: 3,
      }),
    ).rejects.toThrow("database unavailable");
    await reconciler.repairUnscheduledConnections();

    expect(repairs).toEqual([["alloc-1", 3, NOW]]);
  });

  test("does not repair an allocation with a ready connection", async () => {
    const { nextAttemptAt: _nextAttemptAt, ...unscheduled } = allocation({
      status: "allocated",
      generation: 1,
      ensureAcceptedGeneration: 1,
    });
    const repairs: string[] = [];
    const store = fakeStore({
      listActive: async () => [unscheduled],
      scheduleReconnectIfUnscheduled: async (args) => {
        repairs.push(args.allocationId);
        return unscheduled;
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({ store, ready: true }),
    );

    await reconciler.repairUnscheduledConnections();

    expect(repairs).toEqual([]);
  });

  test("wakes a ready allocation whose reported stop the Hub has not recorded", async () => {
    for (const { failureCode, runnable, woken } of [
      { failureCode: undefined, runnable: true, woken: true },
      {
        failureCode: "sidecar_deployment_stopped",
        runnable: true,
        woken: false,
      },
      // A cancel that raced the report left nothing for a wake to fail.
      { failureCode: undefined, runnable: false, woken: false },
    ]) {
      const { nextAttemptAt: _nextAttemptAt, ...unscheduled } = allocation({
        status: "allocated",
        generation: 1,
        ensureAcceptedGeneration: 1,
        ...(failureCode !== undefined ? { failureCode } : {}),
      });
      const wakes: [string, number][] = [];
      const store = fakeStore({
        listActive: async () => [unscheduled],
        hasRunnableAnchor: async () => runnable,
        wakeReconciliation: async (id, generation) => {
          wakes.push([id, generation]);
          return true;
        },
      });
      const reconciler = createSidecarAllocationReconciler(
        deps({ store, ready: true, reportedStop: "The child ended itself" }),
      );

      await reconciler.repairUnscheduledConnections();

      expect(wakes).toEqual(woken ? [["alloc-1", 1]] : []);
    }
  });

  test("leaves an allocation with inconclusive readiness for the next repair sweep", async () => {
    const { nextAttemptAt: _nextAttemptAt, ...unscheduled } = allocation({
      status: "allocated",
      generation: 1,
      ensureAcceptedGeneration: 1,
    });
    const repairs: string[] = [];
    const store = fakeStore({
      listActive: async () => [unscheduled],
      scheduleReconnectIfUnscheduled: async (args) => {
        repairs.push(args.allocationId);
        return unscheduled;
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        readyError: new SidecarIdentityValidationError(
          "alloc-1",
          1,
          new Error("statement timeout"),
        ),
      }),
    );

    await reconciler.repairUnscheduledConnections();

    expect(repairs).toEqual([]);
  });
});

describe("durable initialization outcomes", () => {
  test("a late claim cannot overtake cancelled cleanup or park behind it", async () => {
    const current = allocation({
      status: "allocated",
      generation: 1,
      ensureAcceptedGeneration: 1,
      initializationLeaseId: "old-initializer",
    });
    const transitioned = allocation({ status: "releasing", generation: 2 });
    const entered = Promise.withResolvers<boolean>();
    const response = Promise.withResolvers<SidecarAllocation | null>();
    const lateClaim = Promise.withResolvers<SidecarAllocation | null>();
    const exclusions: (readonly string[])[] = [];
    const fences: [string, number][] = [];
    let claims = 0;
    let lateFinished = false;
    const writes: string[] = [];
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        fences,
        store: fakeStore({
          claimNextReconcilable: (args) => {
            exclusions.push(args.excludedAllocationIds ?? []);
            return ++claims === 1
              ? Promise.resolve(current)
              : lateClaim.promise;
          },
          beginUnrecoverableRelease: () => {
            entered.resolve(true);
            return response.promise;
          },
          extendReconciliationLease: async () => false,
          parkReconciliation: async () => {
            writes.push("park");
            await response.promise;
            return true;
          },
          markReleased: async () => {
            writes.push("release");
            return null;
          },
        }),
      }),
      leaseDurationMs: 60,
    });
    const first = reconciler.reconcileNext();
    const late = reconciler.reconcileNext().then(() => {
      lateFinished = true;
    });
    await entered.promise;
    try {
      await first;
      // Its exclusion snapshot predates cleanup; its row reflects the commit
      // whose response the first claim is still waiting for.
      lateClaim.resolve(transitioned);
      await tick();
      expect(lateFinished).toBe(true);
      expect(exclusions).toEqual([[], []]);
      expect(writes).toEqual([]);
      expect(fences).toEqual([[current.id, 1]]);
    } finally {
      lateClaim.resolve(null);
      response.resolve(transitioned);
      await Promise.all([first, late]);
    }
    await tick();
    expect(fences).toEqual([
      [current.id, 1],
      [current.id, 2],
    ]);
  });

  for (const scenario of [
    { interruption: "lease loss", outcome: "committed" },
    { interruption: "renewal failure", outcome: "committed" },
    { interruption: "lease expiry", outcome: "committed" },
    { interruption: "operation deadline", outcome: "committed" },
    { interruption: "operation deadline", outcome: "unchanged" },
    { interruption: "operation deadline", outcome: "rejected" },
  ] as const) {
    test(`releases a cleanup slot on ${scenario.interruption} before its ${scenario.outcome} response`, async () => {
      const current = allocation({
        status: "allocated",
        generation: 1,
        ensureAcceptedGeneration: 1,
        initializationLeaseId: "old-initializer",
      });
      const other = allocation({
        id: "alloc-2",
        status: "allocated",
        generation: 1,
        ensureAcceptedGeneration: 1,
      });
      const transitioned = allocation({
        status: "releasing",
        generation: 2,
      });
      const entered = Promise.withResolvers<boolean>();
      const response = Promise.withResolvers<SidecarAllocation | null>();
      const renewal = Promise.withResolvers<boolean>();
      const exclusions: (readonly string[])[] = [];
      const fences: [string, number][] = [];
      const ready: string[] = [];
      let cleanupSettled = false;
      let cleanupCalls = 0;
      let parked = false;
      let finished = false;
      const cleanup: AllocationStore["beginUnrecoverableRelease"] = async (
        args,
      ) => {
        expect(args).toMatchObject({
          expectedGeneration: 1,
          expectedLeaseId: "lease-1",
          onlyIfInitializationIncomplete: true,
          expectedInitializationLeaseId: "old-initializer",
        });
        cleanupCalls += 1;
        entered.resolve(true);
        try {
          return await response.promise;
        } finally {
          cleanupSettled = true;
        }
      };
      const reconciler = createSidecarAllocationReconciler({
        ...deps({
          fences,
          store: fakeStore({
            claimNextReconcilable: async (args) => {
              const excluded = args.excludedAllocationIds ?? [];
              exclusions.push(excluded);
              if (!cleanupSettled && !excluded.includes(current.id))
                return current;
              return ready.includes(other.id) ? null : other;
            },
            beginUnrecoverableRelease: cleanup,
            extendReconciliationLease: async (id) => {
              if (id !== current.id) return true;
              switch (scenario.interruption) {
                case "lease loss":
                  return false;
                case "renewal failure":
                  throw new Error("Renewal connection failed");
                case "lease expiry":
                  return renewal.promise;
                case "operation deadline":
                  return true;
              }
            },
            parkReconciliation: async () => {
              parked = true;
              // A fallback write would wait behind the same stalled cleanup.
              await response.promise;
              return true;
            },
            markConnectionReady: async (args) => {
              ready.push(args.allocationId);
              return other;
            },
          }),
        }),
        leaseDurationMs:
          scenario.interruption === "operation deadline" ? 1_000 : 60,
        operationTimeoutMs:
          scenario.interruption === "operation deadline" ? 30 : 1_000,
      });
      const work = reconciler.reconcileNext().then(() => {
        finished = true;
      });
      await entered.promise;
      try {
        await new Promise((resolve) => setTimeout(resolve, 150));
        expect(finished).toBe(true);
        expect(parked).toBe(false);
        expect(await reconciler.reconcileNext()).toBe(true);
        expect(exclusions[1]).toContain(current.id);
        expect(ready).toEqual([other.id]);
        expect(await reconciler.reconcileNext()).toBe(false);
        expect(cleanupCalls).toBe(1);
        expect(fences).not.toContainEqual([current.id, 2]);
      } finally {
        if (scenario.outcome === "rejected")
          response.reject(new Error("Cleanup response lost"));
        else
          response.resolve(
            scenario.outcome === "committed" ? transitioned : null,
          );
        renewal.resolve(false);
        await work;
      }
      await tick();
      const expectedFences: [string, number][] = [
        [current.id, 1],
        [other.id, 1],
      ];
      if (scenario.outcome === "committed")
        expectedFences.push([current.id, 2]);
      expect(fences).toEqual(expectedFences);
      expect(await reconciler.reconcileNext()).toBe(false);
      expect(exclusions.at(-1)).not.toContain(current.id);
      expect(ready).toEqual([other.id]);
      expect(parked).toBe(false);
    });
  }

  test("recovers deferred mail before waiting for a disconnected worker", async () => {
    const calls: string[] = [];
    const base = deps({
      store: fakeStore({
        claimNextReconcilable: async () =>
          allocation({
            status: "allocated",
            generation: 1,
            ensureAcceptedGeneration: 1,
          }),
        beginUnrecoverableRelease: async () => {
          calls.push("release");
          return allocation({ status: "releasing", generation: 2 });
        },
      }),
      ready: false,
    });
    const reconciler = createSidecarAllocationReconciler({
      ...base,
      router: {
        ...base.router,
        waitForAllocatedSidecar: async () => {
          calls.push("wait");
          throw new Error("worker never reconnected");
        },
      },
      onInitializationRecovery: async (_allocation, { signal, leaseId }) => {
        expect(signal.aborted).toBe(false);
        expect(leaseId).toBe("lease-1");
        calls.push("recover");
      },
    });
    await reconciler.reconcileNext();
    expect(calls).toEqual(["recover", "wait", "release"]);
  });

  test("a timed-out error park stays inside the claim", async () => {
    const parked = Promise.withResolvers<boolean>();
    let parkCalls = 0;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: async () =>
            allocation({
              status: "allocated",
              generation: 1,
              ensureAcceptedGeneration: 1,
            }),
          parkReconciliation: async () => {
            parkCalls += 1;
            await parked.promise;
            return true;
          },
        }),
      }),
      operationTimeoutMs: 30,
      onInitializationRecovery: () => new Promise<void>(() => undefined),
    });

    try {
      await expect(reconciler.reconcileNext()).resolves.toBe(true);
      expect(parkCalls).toBe(1);
    } finally {
      parked.resolve(true);
    }
  });

  test(`a cancelled deploy with a late acknowledgement is fenced before retry`, async () => {
    let current = allocation({
      id: TEST_TARGET.allocationId,
      status: "allocated",
      generation: TEST_TARGET.generation,
      anchorRunId: TEST_IDENTITY.anchorRunId,
      tenantId: TEST_IDENTITY.tenantId,
      ensureAcceptedGeneration: TEST_TARGET.generation,
      sidecarId: TEST_IDENTITY.sidecarId,
    });
    const router = createAllocatedRouter({ requestTimeoutMs: 80 });
    const ws = await connectAllocated(router);
    const timedOut = Promise.withResolvers<boolean>();
    let claims = 0;
    let initialized = 0;
    let cleanedUp = false;
    const transition = async () => {
      cleanedUp = true;
      current = {
        ...current,
        status: "releasing",
        generation: current.generation + 1,
      };
      return current;
    };
    const store = fakeStore({
      claimNextReconcilable: async () => (claims++ < 2 ? current : null),
      extendReconciliationLease: async () => {
        throw new Error("transient renewal failure");
      },
      beginUnrecoverableRelease: transition,
    });
    const reconciler = createSidecarAllocationReconciler({
      ...deps({ store }),
      router,
      leaseDurationMs: 60,
      retryDelayMs: () => 1,
      onReady: async (_row, { signal, leaseId }) => {
        initialized += 1;
        try {
          await router.sendAgentDeployToAllocation(
            TEST_TARGET,
            TEST_IDENTITY.workflowRunAddress,
            TEST_CONFIG,
            TEST_WORKFLOW,
            signal,
            async () => {
              current = { ...current, initializationLeaseId: leaseId };
            },
          );
        } catch (cause) {
          if (!isDeployFrameFailure(cause)) throw cause;
          expect(cause.frameSent).toBe(true);
          timedOut.resolve(true);
          throw new SessionLaunchError(cause, true);
        }
      },
    });
    await reconciler.reconcileNext();
    expect(current.initializationLeaseId).toBe("lease-1");
    await timedOut.promise;
    router.handleMessage(ws, deployReply(ws, { publicKey: "c".repeat(64) }));
    await tick();
    expect(await router.isAllocatedWorkflowActive(TEST_TARGET)).toBe(false);
    await reconciler.reconcileNext();
    expect(initialized).toBe(1);
    expect(cleanedUp).toBe(true);
    expect(ws.closed).toBe(false);
    expect(router.getRoutableAddresses()).toEqual([]);
    expect(
      ws.sent.some((frame) => frame.includes('"type":"repo.pack.push"')),
    ).toBe(false);
    router.handleClose(ws);
  });

  test(`rechecks readiness after the observed initialization is rolled back`, async () => {
    const current = allocation({
      status: "allocated",
      generation: 1,
      ensureAcceptedGeneration: 1,
    });
    const calls: string[] = [];
    let claims = 0;
    const cleanup: AllocationStore["beginUnrecoverableRelease"] = async (
      args,
    ) => {
      expect(args).toMatchObject({
        onlyIfInitializationIncomplete: true,
        expectedInitializationLeaseId: "old-owner",
      });
      calls.push("rollback observed");
      return null;
    };
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: async () =>
            claims++ === 0
              ? { ...current, initializationLeaseId: "old-owner" }
              : current,
          beginUnrecoverableRelease: cleanup,
          scheduleRetry: async () => {
            calls.push("retry");
            return current;
          },
          markConnectionReady: async () => {
            calls.push("ready");
            return current;
          },
        }),
        onReady: async () => {
          calls.push("initialize");
        },
      }),
    });
    await reconciler.reconcileNext();
    expect(calls).toEqual(["rollback observed", "retry"]);
    await reconciler.reconcileNext();
    expect(calls).toEqual([
      "rollback observed",
      "retry",
      "initialize",
      "ready",
    ]);
  });

  test("an interrupted initialization is released without waiting for a socket", async () => {
    const current = allocation({
      status: "allocated",
      generation: 1,
      ensureAcceptedGeneration: 1,
      initializationLeaseId: "old-owner",
    });
    let released = false;
    const store = fakeStore({
      claimNextReconcilable: async () => current,
      beginUnrecoverableRelease: async () => {
        released = true;
        return { ...current, status: "releasing", generation: 2 };
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        ready: false,
        waitError: new Error("must not wait"),
        onReady: async () => {
          throw new Error("must not initialize");
        },
      }),
    );
    await reconciler.reconcileNext();
    expect(released).toBe(true);
  });

  test("a committed initialization re-enters the callback after its response is lost", async () => {
    const current = allocation({
      status: "allocated",
      generation: 1,
      ensureAcceptedGeneration: 1,
    });
    let initialized = 0;
    let ready = false;
    let retried = false;
    const store = fakeStore({
      claimNextReconcilable: async () => current,
      beginUnrecoverableRelease: async (args) => {
        expect(args.onlyIfInitializationIncomplete).toBe(true);
        return null; // The DB observed committed completion under the lock.
      },
      scheduleRetry: async (args) => {
        expect(args.nextAttemptAt).toEqual(NOW);
        retried = true;
        return current;
      },
      markConnectionReady: async () => {
        ready = true;
        return current;
      },
    });
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store,
        onReady: async () => {
          if (++initialized === 1)
            throw new SessionLaunchError(
              new Error("commit response lost"),
              true,
            );
        },
      }),
    );
    await reconciler.reconcileNext();
    expect(retried).toBe(true);
    expect(ready).toBe(false);
    await reconciler.reconcileNext();
    expect(initialized).toBe(2);
    expect(ready).toBe(true);
  });
});

describe("provisioner operation deadlines", () => {
  test.each(["operation timeout", "lease expiry"] as const)(
    "retries a nested readiness lookup after %s without releasing the connected worker",
    async (interruption) => {
      const current = allocation({
        status: "allocated",
        generation: TEST_TARGET.generation,
        ensureAcceptedGeneration: TEST_TARGET.generation,
        connectDeadline: new Date(0),
      });
      const lookup = Promise.withResolvers<boolean>();
      const renewal = Promise.withResolvers<boolean>();
      let blockLookup = false;
      let nestedLookups = 0;
      const router = createAllocatedRouter({
        validateSidecarIdentity: async (_identity, use) => {
          if (blockLookup && use === "readiness") {
            nestedLookups += 1;
            return lookup.promise;
          }
          return true;
        },
      });
      let socket: Awaited<ReturnType<typeof connectAllocated>> | undefined;
      let parked = false;
      let released = false;
      let initialized = false;
      let ready = false;
      const reconciler = createSidecarAllocationReconciler({
        ...deps({
          store: fakeStore({
            claimNextReconcilable: async (args) =>
              args.excludedAllocationIds?.includes(current.id) ? null : current,
            extendReconciliationLease: () => renewal.promise,
            isReconciliationLeaseCurrent: async () => {
              if (socket === undefined) {
                socket = await connectAllocated(router);
                blockLookup = true;
              }
              return true;
            },
            parkReconciliation: async () => {
              parked = true;
              return true;
            },
            beginUnrecoverableRelease: async () => {
              released = true;
              return { ...current, status: "releasing", generation: 2 };
            },
            markConnectionReady: async () => {
              ready = true;
              return current;
            },
          }),
        }),
        router,
        operationTimeoutMs: interruption === "operation timeout" ? 50 : 1_000,
        leaseDurationMs: interruption === "lease expiry" ? 50 : 1_000,
        onReady: async () => {
          initialized = true;
        },
      });
      router.events.on("sidecar.allocated.connected", (target) =>
        reconciler.handleConnected(target),
      );
      try {
        await reconciler.reconcileNext();
        expect(released).toBe(false);
        expect(socket?.closed).toBe(false);
        expect(parked).toBe(interruption === "operation timeout");
        expect(initialized).toBe(false);
        expect(await reconciler.reconcileNext()).toBe(false);
        expect(nestedLookups).toBe(1);

        blockLookup = false;
        lookup.resolve(true);
        renewal.resolve(true);
        await tick();
        expect(initialized).toBe(false);
        expect(ready).toBe(false);
        expect(await reconciler.reconcileNext()).toBe(true);
        expect(initialized).toBe(true);
        expect(ready).toBe(true);
      } finally {
        lookup.resolve(true);
        renewal.resolve(true);
        if (socket !== undefined) router.handleClose(socket);
      }
    },
  );

  test("still releases a missing worker after its connection deadline expires", async () => {
    const current = allocation({
      status: "allocated",
      generation: TEST_TARGET.generation,
      ensureAcceptedGeneration: TEST_TARGET.generation,
      connectDeadline: new Date(0),
    });
    let released = false;
    let initialized = false;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: async () => current,
          beginUnrecoverableRelease: async () => {
            released = true;
            return { ...current, status: "releasing", generation: 2 };
          },
        }),
      }),
      router: createAllocatedRouter(),
      operationTimeoutMs: 30,
      onReady: async () => {
        initialized = true;
      },
    });
    await reconciler.reconcileNext();
    expect(released).toBe(true);
    expect(initialized).toBe(false);
  });

  test("fences a timed out ensure and ignores its late acceptance", async () => {
    const provisioning = allocation({
      status: "provisioning",
      generation: 1,
      sidecarId: "sc-new",
    });
    const completion = Promise.withResolvers<EnsureSidecarResult>();
    let signal: AbortSignal | undefined;
    let accepted = false;
    let replaced = false;
    const fences: [string, number][] = [];
    const store = fakeStore({
      claimNextReconcilable: async () => allocation(),
      bindInitialSidecar: async () => provisioning,
      markAllocated: async () => {
        accepted = true;
        return null;
      },
      beginReplacement: async (args) => {
        replaced = true;
        expect(args.expectedGeneration).toBe(1);
        expect(args.expectedLeaseId).toBe("lease-1");
        return allocation({ status: "replacing", generation: 2 });
      },
    });
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store,
        fences,
        provisioner: testProvisioner({
          ensure(request) {
            signal = request.signal;
            return completion.promise;
          },
        }),
      }),
      operationTimeoutMs: 10,
    });

    await reconciler.reconcileNext();
    expect(signal?.aborted).toBe(true);
    expect(replaced).toBe(true);
    expect(fences).toContainEqual(["alloc-1", 2]);
    completion.resolve({ kind: "accepted", externalRef: "late-worker" });
    await completion.promise;
    expect(accepted).toBe(false);
  });

  test("keeps replacement pending when destruction times out", async () => {
    let retried = false;
    let ensured = false;
    let signal: AbortSignal | undefined;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: async () =>
            allocation({
              status: "replacing",
              generation: 2,
              sidecarId: "sc-old",
            }),
          scheduleRetry: async (args) => {
            expect(args.expectedStatus).toBe("replacing");
            expect(args.attempt).toBe("destroy");
            retried = true;
            return null;
          },
        }),
        provisioner: testProvisioner({
          destroy(request) {
            signal = request.signal;
            return new Promise(() => {
              // This provider never acknowledges cancellation or destruction.
            });
          },
          async ensure() {
            ensured = true;
            return { kind: "accepted" };
          },
        }),
      }),
      operationTimeoutMs: 10,
    });

    await reconciler.reconcileNext();
    expect(signal?.aborted).toBe(true);
    expect(retried).toBe(true);
    expect(ensured).toBe(false);
  });
});

describe("reconciliation ownership", () => {
  test("renews the lease while binding a replacement between provider operations", async () => {
    const binding = Promise.withResolvers<SidecarAllocation>();
    const renewedWhileBinding = Promise.withResolvers<boolean>();
    const provisioning = allocation({
      status: "provisioning",
      generation: 3,
      sidecarId: "sc-new",
    });
    const calls: string[] = [];
    let isBinding = false;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: async () =>
            allocation({
              status: "replacing",
              generation: 2,
              sidecarId: "sc-old",
            }),
          bindReplacementSidecar: () => {
            isBinding = true;
            return binding.promise;
          },
          extendReconciliationLease: async () => {
            if (isBinding) renewedWhileBinding.resolve(true);
            return true;
          },
          markAllocated: async () => ({
            ...provisioning,
            status: "allocated",
            ensureAcceptedGeneration: 3,
          }),
          markConnectionReady: async () => {
            calls.push("ready");
            return null;
          },
        }),
        onReady: async () => {
          calls.push("initialize");
        },
      }),
      leaseDurationMs: 600,
    });
    const work = reconciler.reconcileNext();
    const deadline = setTimeout(
      () => renewedWhileBinding.resolve(false),
      1_000,
    );
    try {
      expect(await renewedWhileBinding.promise).toBe(true);
    } finally {
      clearTimeout(deadline);
      isBinding = false;
      binding.resolve(provisioning);
      await work;
    }
    expect(calls).toEqual(["initialize", "ready"]);
  });

  test.each(["accepted", "rejected", "error"] as const)(
    "retains a completed claim's pending renewal until it settles with %s",
    async (outcome) => {
      const renewalEntered = Promise.withResolvers<boolean>();
      const renewal = Promise.withResolvers<boolean>();
      const firstInitialization = Promise.withResolvers<boolean>();
      const nextEntered = Promise.withResolvers<boolean>();
      const nextInitialization = Promise.withResolvers<boolean>();
      const readyLeases: (string | undefined)[] = [];
      const signals: AbortSignal[] = [];
      let leases = 0;
      const reconciler = createSidecarAllocationReconciler({
        ...deps({
          store: fakeStore({
            claimNextReconcilable: async ({ excludedAllocationIds = [] }) =>
              excludedAllocationIds.includes("alloc-1")
                ? null
                : allocation({ status: "allocated", generation: 1 }),
            extendReconciliationLease: (_id, leaseId) => {
              if (leaseId !== "lease-1") return Promise.resolve(true);
              renewalEntered.resolve(true);
              return renewal.promise;
            },
            markConnectionReady: async (args) => {
              readyLeases.push(args.expectedLeaseId);
              return null;
            },
          }),
        }),
        createLeaseId: () => `lease-${String(++leases)}`,
        leaseDurationMs: 300,
        onReady: async (_row, { signal, leaseId }) => {
          signals.push(signal);
          if (leaseId === "lease-1") {
            await firstInitialization.promise;
          } else {
            nextEntered.resolve(true);
            await nextInitialization.promise;
          }
          signal.throwIfAborted();
        },
      });
      const first = reconciler.reconcileNext();
      await renewalEntered.promise;
      firstInitialization.resolve(true);
      await first;
      expect(readyLeases).toEqual(["lease-1"]);

      try {
        expect(await reconciler.reconcileNext()).toBe(false);
        if (outcome === "error")
          renewal.reject(new Error("old connection lost"));
        else renewal.resolve(outcome === "accepted");
        await tick();
        expect(signals.map((signal) => signal.aborted)).toEqual([false]);
        const next = reconciler.reconcileNext();
        await nextEntered.promise;
        nextInitialization.resolve(true);
        await next;
        expect(signals.map((signal) => signal.aborted)).toEqual([false, false]);
      } finally {
        renewal.resolve(true);
        nextInitialization.resolve(true);
      }
      expect(readyLeases).toEqual(["lease-1", "lease-3"]);
    },
  );

  test("keeps a committed ready write ordered before reconnect after renewal observes lease release", async () => {
    const writeEntered = Promise.withResolvers<boolean>();
    const readyResponse = Promise.withResolvers<SidecarAllocation | null>();
    const current = allocation({ status: "allocated", generation: 1 });
    const other = allocation({ ...current, id: "alloc-2" });
    const exclusions: (readonly string[])[] = [];
    const calls: string[] = [];
    let readyCommitted = false;
    let otherReady = false;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: async (args) => {
            const excluded = args.excludedAllocationIds ?? [];
            exclusions.push(excluded);
            if (!excluded.includes(current.id)) return current;
            return otherReady ? null : other;
          },
          extendReconciliationLease: async (id) =>
            id !== current.id || !readyCommitted,
          markConnectionReady: async (args) => {
            if (args.allocationId === current.id && !readyCommitted) {
              readyCommitted = true;
              writeEntered.resolve(true);
              return readyResponse.promise;
            }
            if (args.allocationId === other.id) otherReady = true;
            calls.push(`ready:${args.allocationId}`);
            return current;
          },
          wakeReconciliation: async () => {
            calls.push("wake");
            return true;
          },
        }),
      }),
      leaseDurationMs: 300,
    });
    const work = reconciler.reconcileNext();
    await writeEntered.promise;
    const connected = reconciler.handleConnected({
      allocationId: current.id,
      generation: current.generation,
    });
    try {
      await work;
      expect(calls).toEqual([]);
      expect(await reconciler.reconcileNext()).toBe(true);
      expect(exclusions[1]).toContain(current.id);
      expect(calls).toEqual(["ready:alloc-2"]);
    } finally {
      readyResponse.resolve(current);
      await Promise.all([connected, work]);
    }
    expect(calls).toEqual(["ready:alloc-2", "wake"]);
    expect(await reconciler.reconcileNext()).toBe(true);
    expect(calls).toEqual(["ready:alloc-2", "wake", "ready:alloc-1"]);
  });

  for (const phase of ["allocated", "ensure accepted", "recovery"] as const) {
    test.each(["disconnect", "operation deadline", "lease expiry"] as const)(
      `releases a slot during ${phase} queries on %s and ignores the late result`,
      async (interruption) => {
        const entered = Promise.withResolvers<boolean>();
        const readiness = Promise.withResolvers<boolean>();
        const renewal = Promise.withResolvers<boolean>();
        const current = allocation({
          status: "allocated",
          generation: 1,
          ensureAcceptedGeneration: 1,
          sidecarId: "sc-current",
        });
        const other = allocation({ ...current, id: "alloc-2" });
        const calls: string[] = [];
        const exclusions: (readonly string[])[] = [];
        let claims = 0;
        let readinessChecks = 0;
        let settled = false;
        const dependencies = deps({
          store: fakeStore({
            claimNextReconcilable: async (args) => {
              exclusions.push(args.excludedAllocationIds ?? []);
              if (++claims === 2) return other;
              if (claims > 2) return current;
              return phase === "ensure accepted" ? allocation() : current;
            },
            bindInitialSidecar: async () => ({
              ...current,
              status: "provisioning",
            }),
            markAllocated: async () => current,
            extendReconciliationLease: (id) =>
              id === current.id && interruption === "lease expiry"
                ? renewal.promise
                : Promise.resolve(true),
            markConnectionLost: async () => current,
            parkReconciliation: async (id) => {
              calls.push(`park:${id}`);
              return true;
            },
            markConnectionReady: async (args) => {
              calls.push(`ready:${args.allocationId}`);
              return null;
            },
          }),
        });
        const query = (allocationId: string) => {
          if (allocationId !== current.id) return Promise.resolve(true);
          readinessChecks += 1;
          entered.resolve(true);
          return readiness.promise;
        };
        const reconciler = createSidecarAllocationReconciler({
          ...dependencies,
          leaseDurationMs: interruption === "lease expiry" ? 40 : 1_000,
          operationTimeoutMs:
            interruption === "operation deadline" ? 30 : 1_000,
          router: {
            ...dependencies.router,
            isAllocatedSidecarReady: (target) =>
              phase === "recovery"
                ? Promise.resolve(true)
                : query(target.allocationId),
          },
          ...(phase === "recovery"
            ? {
                onInitializationRecovery: async (row: SidecarAllocation) => {
                  await query(row.id);
                },
              }
            : {}),
          onReady: async (row) => {
            calls.push(`initialize:${row.id}`);
          },
        });
        const work = reconciler.reconcileNext().then(() => {
          settled = true;
        });
        await entered.promise;
        if (interruption === "disconnect") {
          await reconciler.handleDisconnect({
            allocationId: current.id,
            generation: current.generation,
          });
        }
        try {
          await new Promise((resolve) => setTimeout(resolve, 100));
          expect(settled).toBe(true);
          expect(calls).toEqual(
            interruption === "operation deadline" ? ["park:alloc-1"] : [],
          );
          expect(await reconciler.reconcileNext()).toBe(true);
          expect(exclusions[1]).toContain(current.id);
          expect(readinessChecks).toBe(1);
          expect(calls.slice(-2)).toEqual([
            "initialize:alloc-2",
            "ready:alloc-2",
          ]);
        } finally {
          renewal.resolve(true);
          readiness.resolve(true);
          await work;
        }
        await tick();
        expect(calls).not.toContain("initialize:alloc-1");
        expect(calls).not.toContain("ready:alloc-1");
        expect(await reconciler.reconcileNext()).toBe(true);
        expect(exclusions[2]).not.toContain(current.id);
        expect(readinessChecks).toBe(2);
        expect(calls.slice(-2)).toEqual([
          "initialize:alloc-1",
          "ready:alloc-1",
        ]);
      },
    );
  }

  test.each(["readiness", "recovery"] as const)(
    "a late claim cannot duplicate a cancelled %s query and a rejected query permits retry",
    async (phase) => {
      const current = allocation({ status: "allocated", generation: 1 });
      const lateClaim = Promise.withResolvers<SidecarAllocation>();
      const entered = Promise.withResolvers<boolean>();
      const readiness = Promise.withResolvers<boolean>();
      const exclusions: (readonly string[])[] = [];
      let claims = 0;
      let readinessChecks = 0;
      let initialized = 0;
      let parks = 0;
      const dependencies = deps({
        store: fakeStore({
          claimNextReconcilable: (args) => {
            exclusions.push(args.excludedAllocationIds ?? []);
            return ++claims === 2
              ? lateClaim.promise
              : Promise.resolve(current);
          },
          markConnectionLost: async () => current,
          markConnectionReady: async () => null,
          parkReconciliation: async () => {
            parks += 1;
            return true;
          },
        }),
      });
      const query = () => {
        if (++readinessChecks > 1) return Promise.resolve(true);
        entered.resolve(true);
        return readiness.promise;
      };
      const reconciler = createSidecarAllocationReconciler({
        ...dependencies,
        router: {
          ...dependencies.router,
          isAllocatedSidecarReady: () =>
            phase === "recovery" ? Promise.resolve(true) : query(),
        },
        ...(phase === "recovery"
          ? {
              onInitializationRecovery: async () => {
                await query();
              },
            }
          : {}),
        onReady: async () => {
          initialized += 1;
        },
      });
      // Both claims take their exclusion snapshot before either response arrives.
      const first = reconciler.reconcileNext();
      const second = reconciler.reconcileNext();
      await entered.promise;
      try {
        await reconciler.handleDisconnect({
          allocationId: current.id,
          generation: current.generation,
        });
        await first;
        lateClaim.resolve(current);
        await second;
        expect(exclusions).toEqual([[], []]);
        expect(readinessChecks).toBe(1);
        expect(initialized).toBe(0);
        expect(parks).toBe(0);
      } finally {
        lateClaim.resolve(current);
        readiness.reject(new Error("old database connection closed"));
        await Promise.all([first, second]);
      }
      await tick();
      expect(await reconciler.reconcileNext()).toBe(true);
      expect(readinessChecks).toBe(2);
      expect(initialized).toBe(1);
    },
  );

  for (const phase of ["initialization", "completion"] as const) {
    test.each(["lease expiry", "disconnect", "operation deadline"] as const)(
      `releases a slot waiting for ${phase} on %s without overtaking connection writes`,
      async (interruption) => {
        const entered = Promise.withResolvers<boolean>();
        const proceed = Promise.withResolvers<boolean>();
        const wakeEntered = Promise.withResolvers<boolean>();
        const wake = Promise.withResolvers<boolean>();
        const current = allocation({ status: "allocated", generation: 1 });
        const other = allocation({
          id: "alloc-2",
          status: "allocated",
          generation: 1,
        });
        const ready: string[] = [];
        const initialized: string[] = [];
        const exclusions: (readonly string[])[] = [];
        let paused = false;
        let lease = 0;
        let finished = false;
        const pauseOnce = async () => {
          if (paused) return;
          paused = true;
          entered.resolve(true);
          await proceed.promise;
        };
        const dependencies = deps({
          store: fakeStore({
            claimNextReconcilable: async (args) => {
              const excluded = args.excludedAllocationIds ?? [];
              exclusions.push(excluded);
              return (
                [current, other].find(
                  (candidate) =>
                    !excluded.includes(candidate.id) &&
                    !ready.includes(candidate.id),
                ) ?? null
              );
            },
            wakeReconciliation: () => {
              wakeEntered.resolve(true);
              return wake.promise;
            },
            // Renewal of this row waits behind its blocked connection write.
            extendReconciliationLease: (id) =>
              id === current.id ? wake.promise : Promise.resolve(true),
            markConnectionLost: async () => current,
            markConnectionReady: async (args) => {
              ready.push(args.allocationId);
              return current;
            },
          }),
        });
        const reconciler = createSidecarAllocationReconciler({
          ...dependencies,
          createLeaseId: () => `lease-${String(++lease)}`,
          leaseDurationMs: interruption === "lease expiry" ? 40 : 1_000,
          operationTimeoutMs:
            interruption === "operation deadline" ? 30 : 1_000,
          router: {
            ...dependencies.router,
            isAllocatedSidecarReady: async (target) => {
              if (
                target.allocationId === current.id &&
                phase === "initialization"
              ) {
                await pauseOnce();
              }
              return true;
            },
          },
          onReady: async (row) => {
            initialized.push(row.id);
            if (row.id === current.id && phase === "completion") {
              await pauseOnce();
            }
          },
        });
        const work = reconciler.reconcileNext().then(() => {
          finished = true;
        });
        await entered.promise;
        const target = { allocationId: current.id, generation: 1 };
        const connected = reconciler.handleConnected(target);
        await wakeEntered.promise;
        proceed.resolve(true);
        await tick();
        const disconnected =
          interruption === "disconnect"
            ? reconciler.handleDisconnect(target)
            : Promise.resolve();
        try {
          await new Promise((resolve) => setTimeout(resolve, 100));
          expect(finished).toBe(true);
          expect(ready).toEqual([]);

          expect(await reconciler.reconcileNext()).toBe(true);
          expect(exclusions[1]).toContain(current.id);
          expect(ready).toEqual([other.id]);
          expect(initialized).toEqual(
            phase === "initialization" ? [other.id] : [current.id, other.id],
          );
        } finally {
          wake.resolve(true);
          await Promise.all([connected, disconnected, work]);
        }
        await tick();

        // The abandoned queued callback must not initialize or publish readiness
        // when the old connection write finally returns. A fresh claim may retry.
        expect(ready).toEqual([other.id]);
        expect(await reconciler.reconcileNext()).toBe(true);
        expect(ready).toEqual([other.id, current.id]);
      },
    );
  }

  test.each(["ensure", "destroy", "initialize"] as const)(
    "does not %s when the claimed lease is no longer current",
    async (operation) => {
      const claimed =
        operation === "ensure"
          ? allocation({ reconciliationLeaseId: "lease-1" })
          : allocation({
              status: operation === "destroy" ? "releasing" : "allocated",
              generation: 1,
              sidecarId: "sc-current",
              ensureAcceptedGeneration: 1,
              reconciliationLeaseId: "lease-1",
            });
      const leaseChecks: Parameters<
        AllocationStore["isReconciliationLeaseCurrent"]
      >[] = [];
      const calls: string[] = [];
      const recordWrite = async () => {
        calls.push("write");
        return null;
      };
      const reconciler = createSidecarAllocationReconciler({
        ...deps({
          store: fakeStore({
            claimNextReconcilable: async () => claimed,
            bindInitialSidecar: async () =>
              allocation({
                status: "provisioning",
                generation: 1,
                sidecarId: "sc-new",
                reconciliationLeaseId: "lease-1",
              }),
            isReconciliationLeaseCurrent: async (...args) => {
              leaseChecks.push(args);
              return false;
            },
            markAllocated: recordWrite,
            markReleased: recordWrite,
            markConnectionReady: recordWrite,
            scheduleRetry: recordWrite,
            beginReplacement: recordWrite,
            beginUnrecoverableRelease: recordWrite,
            parkReconciliation: async () => {
              calls.push("park");
              return true;
            },
          }),
          provisioner: testProvisioner({
            async ensure() {
              calls.push("ensure");
              return { kind: "accepted" };
            },
            async destroy() {
              calls.push("destroy");
              return { kind: "destroyed", cleanup: "confirmed" };
            },
          }),
        }),
        onReady: async () => {
          calls.push("initialize");
        },
      });

      await reconciler.reconcileNext();

      expect(calls).toEqual([]);
      expect(leaseChecks).toEqual([["alloc-1", 1, "lease-1"]]);
    },
  );

  for (const phase of ["readiness", "recovery", "lease validation"] as const) {
    for (const settlement of ["resolve", "reject"] as const) {
      test(`bounds abandoned ${phase} queries across allocations until they ${settlement}`, async () => {
        const firstRead = Promise.withResolvers<boolean>();
        const secondRead = Promise.withResolvers<boolean>();
        const firstEntered = Promise.withResolvers<boolean>();
        const secondEntered = Promise.withResolvers<boolean>();
        const thirdClaim = Promise.withResolvers<SidecarAllocation | null>();
        const thirdClaimEntered = Promise.withResolvers<boolean>();
        const rows = ["alloc-1", "alloc-2", "alloc-3"].map((id) =>
          allocation({ id, status: "allocated", generation: 1 }),
        );
        let claims = 0;
        const initialized: string[] = [];
        const dependencies = deps({
          store: fakeStore({
            claimNextReconcilable: async () => {
              const row = rows[claims++] ?? null;
              if (claims === 3) {
                thirdClaimEntered.resolve(true);
                return thirdClaim.promise;
              }
              return row;
            },
            markConnectionReady: async () => null,
            scheduleRetry: async () => null,
          }),
        });
        const query = (allocationId: string) => {
          if (allocationId === "alloc-1") {
            firstEntered.resolve(true);
            return firstRead.promise;
          }
          if (allocationId === "alloc-2") {
            secondEntered.resolve(true);
            return secondRead.promise;
          }
          return Promise.resolve(true);
        };
        const reconciler = createSidecarAllocationReconciler({
          ...dependencies,
          maxConcurrentClaims: 2,
          operationTimeoutMs: 30,
          leaseDurationMs: 1_000,
          allocationStore: {
            ...dependencies.allocationStore,
            isReconciliationLeaseCurrent: (allocationId) =>
              phase === "lease validation"
                ? query(allocationId)
                : Promise.resolve(true),
          },
          router: {
            ...dependencies.router,
            isAllocatedSidecarReady: (target) =>
              phase === "readiness"
                ? query(target.allocationId)
                : Promise.resolve(true),
          },
          ...(phase === "recovery"
            ? {
                onInitializationRecovery: async (row: SidecarAllocation) => {
                  await query(row.id);
                },
              }
            : {}),
          onReady: async (row) => {
            initialized.push(row.id);
          },
        });
        const first = reconciler.reconcileNext();
        const work = [first];
        try {
          await firstEntered.promise;
          // One active allocation with a pending query occupies one slot.
          const second = reconciler.reconcileNext();
          work.push(second);
          expect(
            await Promise.race([
              secondEntered.promise,
              second.then(() => false),
            ]),
          ).toBe(true);
          await Promise.all(work);

          for (let attempt = 0; attempt < 10; attempt += 1) {
            expect(await reconciler.reconcileNext()).toBe(false);
          }
          expect(claims).toBe(2);
          expect(initialized).toEqual([]);

          if (settlement === "resolve") firstRead.resolve(true);
          else firstRead.reject(new Error("Old database connection closed"));
          await tick();
          const third = reconciler.reconcileNext();
          work.push(third);
          await thirdClaimEntered.promise;
          // The remaining abandoned read and this pending claim share the limit.
          expect(await reconciler.reconcileNext()).toBe(false);
          expect(claims).toBe(3);
          thirdClaim.resolve(rows[2] ?? null);
          expect(await third).toBe(true);
          expect(claims).toBe(3);
          expect(initialized).toEqual(["alloc-3"]);
        } finally {
          firstRead.resolve(true);
          secondRead.resolve(true);
          thirdClaim.resolve(null);
          await Promise.allSettled(work);
          await tick();
        }
      });
    }
  }

  for (const firstSettled of ["readiness", "renewal"] as const) {
    test(`retains overlapping queries after ${firstSettled} settles`, async () => {
      const readiness = Promise.withResolvers<boolean>();
      const renewal = Promise.withResolvers<boolean>();
      const renewalEntered = Promise.withResolvers<boolean>();
      let claims = 0;
      const initialized: string[] = [];
      const dependencies = deps({
        store: fakeStore({
          claimNextReconcilable: async () =>
            allocation({
              id: `alloc-${String(++claims)}`,
              status: "allocated",
              generation: 1,
            }),
          extendReconciliationLease: () => {
            renewalEntered.resolve(true);
            return renewal.promise;
          },
          markConnectionReady: async () => null,
        }),
      });
      const reconciler = createSidecarAllocationReconciler({
        ...dependencies,
        maxConcurrentClaims: 1,
        leaseDurationMs: 90,
        router: {
          ...dependencies.router,
          isAllocatedSidecarReady: ({ allocationId }) =>
            allocationId === "alloc-1"
              ? readiness.promise
              : Promise.resolve(true),
        },
        onReady: async (row) => {
          initialized.push(row.id);
        },
      });
      const first = reconciler.reconcileNext();
      try {
        await renewalEntered.promise;
        await first;
        expect(await reconciler.reconcileNext()).toBe(false);
        if (firstSettled === "readiness") readiness.resolve(true);
        else renewal.resolve(true);
        await tick();
        expect(await reconciler.reconcileNext()).toBe(false);
        expect(claims).toBe(1);

        readiness.resolve(true);
        renewal.resolve(true);
        await tick();
        expect(await reconciler.reconcileNext()).toBe(true);
        expect(claims).toBe(2);
        expect(initialized).toEqual(["alloc-2"]);
      } finally {
        readiness.resolve(true);
        renewal.resolve(true);
        await first;
      }
    });
  }

  test("retains capacity until a timed-out connection write settles", async () => {
    const write = Promise.withResolvers<SidecarAllocation | null>();
    let claims = 0;
    let writes = 0;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: async () =>
            allocation({
              id: `alloc-${String(++claims)}`,
              status: "allocated",
              generation: 1,
            }),
          markConnectionReady: () =>
            ++writes === 1 ? write.promise : Promise.resolve(null),
        }),
      }),
      maxConcurrentClaims: 1,
      operationTimeoutMs: 30,
    });
    try {
      expect(await reconciler.reconcileNext()).toBe(true);
      expect(writes).toBe(1);
      expect(await reconciler.reconcileNext()).toBe(false);
      expect(claims).toBe(1);
      write.resolve(null);
      await tick();
      expect(await reconciler.reconcileNext()).toBe(true);
      expect(claims).toBe(2);
      expect(writes).toBe(2);
    } finally {
      write.resolve(null);
      await tick();
    }
  });

  test("keeps capacity reserved while a claim becomes active reconciliation", async () => {
    const claim = Promise.withResolvers<SidecarAllocation | null>();
    const claimEntered = Promise.withResolvers<boolean>();
    const finish = Promise.withResolvers<boolean>();
    let claims = 0;
    let initialized = false;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: () => {
            claims += 1;
            claimEntered.resolve(true);
            return claims === 1 ? claim.promise : Promise.resolve(null);
          },
          markConnectionReady: async () => null,
        }),
      }),
      maxConcurrentClaims: 1,
      onReady: async () => {
        initialized = true;
        await finish.promise;
      },
    });
    const work = reconciler.reconcileNext();
    await claimEntered.promise;
    const competing = claim.promise.then(async () => {
      for (let attempt = 0; attempt < 50 && !initialized; attempt += 1) {
        expect(await reconciler.reconcileNext()).toBe(false);
      }
      expect(initialized).toBe(true);
    });
    try {
      claim.resolve(allocation({ status: "allocated", generation: 1 }));
      await competing;
      expect(claims).toBe(1);
      expect(await reconciler.reconcileNext()).toBe(false);
      expect(claims).toBe(1);
    } finally {
      claim.resolve(null);
      finish.resolve(true);
      await Promise.allSettled([work, competing]);
    }
    expect(await reconciler.reconcileNext()).toBe(false);
    expect(claims).toBe(2);
  });

  test("releases capacity after empty, rejected, and synchronously thrown claims", async () => {
    let claims = 0;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: () => {
            claims += 1;
            if (claims === 2)
              return Promise.reject(new Error("Rejected claim"));
            if (claims === 3) throw new Error("Thrown claim");
            return Promise.resolve(null);
          },
        }),
      }),
      maxConcurrentClaims: 1,
    });
    expect(await reconciler.reconcileNext()).toBe(false);
    await expect(reconciler.reconcileNext()).rejects.toThrow("Rejected claim");
    await expect(reconciler.reconcileNext()).rejects.toThrow("Thrown claim");
    expect(await reconciler.reconcileNext()).toBe(false);
    expect(claims).toBe(4);
  });

  test("times out a hung claim without initializing its late result", async () => {
    const claim = Promise.withResolvers<SidecarAllocation | null>();
    let initialized = false;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({ claimNextReconcilable: () => claim.promise }),
      }),
      operationTimeoutMs: 10,
      onReady: async () => {
        initialized = true;
      },
    });
    try {
      await expect(reconciler.reconcileNext()).rejects.toThrow(
        "Sidecar allocation claim timed out",
      );
    } finally {
      claim.resolve(allocation({ status: "allocated", generation: 1 }));
      await claim.promise;
    }
    expect(initialized).toBe(false);
  });

  for (const settlement of ["resolve", "reject"] as const) {
    test(`bounds outstanding claims across timeouts and resumes after they ${settlement}`, async () => {
      const claims = Array.from({ length: 2 }, () =>
        Promise.withResolvers<SidecarAllocation | null>(),
      );
      let started = 0;
      let initialized = false;
      const reconciler = createSidecarAllocationReconciler({
        ...deps({
          store: fakeStore({
            claimNextReconcilable: () => {
              const claim = claims[started++];
              return claim?.promise ?? Promise.resolve(null);
            },
          }),
        }),
        operationTimeoutMs: 10,
        maxConcurrentClaims: 2,
        onReady: async () => {
          initialized = true;
        },
      });
      try {
        const results = await Promise.allSettled([
          reconciler.reconcileNext(),
          reconciler.reconcileNext(),
          reconciler.reconcileNext(),
        ]);
        expect(results.map((result) => result.status)).toEqual([
          "rejected",
          "rejected",
          "fulfilled",
        ]);
        expect(results[2]).toEqual({ status: "fulfilled", value: false });
        expect(await reconciler.reconcileNext()).toBe(false);
        expect(await reconciler.reconcileNext()).toBe(false);
        expect(started).toBe(2);
        const first = claims[0];
        if (first === undefined) throw new Error("Missing first claim");
        if (settlement === "resolve")
          first.resolve(allocation({ status: "allocated", generation: 1 }));
        else first.reject(new Error("delayed database failure"));
        await tick();
        expect(await reconciler.reconcileNext()).toBe(false);
        expect(started).toBe(3);
        expect(initialized).toBe(false);
      } finally {
        for (const claim of claims) claim.resolve(null);
        await Promise.allSettled(claims.map((claim) => claim.promise));
      }
    });
  }

  test("retries a lease query failure when the worker reconnects during validation", async () => {
    const current = allocation({
      status: "allocated",
      generation: TEST_TARGET.generation,
      ensureAcceptedGeneration: TEST_TARGET.generation,
      connectDeadline: new Date(0),
    });
    const router = createAllocatedRouter();
    const calls: string[] = [];
    let validations = 0;
    let socket: Awaited<ReturnType<typeof connectAllocated>> | undefined;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: async () => current,
          isReconciliationLeaseCurrent: async () => {
            validations += 1;
            if (validations === 2) {
              socket = await connectAllocated(router);
              throw new Error("Database connection terminated unexpectedly");
            }
            return true;
          },
          parkReconciliation: async () => {
            calls.push("park");
            return true;
          },
          beginUnrecoverableRelease: async () => {
            calls.push("release");
            return { ...current, status: "releasing", generation: 2 };
          },
          markConnectionReady: async () => {
            calls.push("ready");
            return current;
          },
        }),
      }),
      router,
      onInitializationRecovery: async () => {
        calls.push("recover");
      },
      onReady: async () => {
        calls.push("initialize");
      },
    });
    router.events.on("sidecar.allocated.connected", (target) =>
      reconciler.handleConnected(target),
    );
    try {
      await reconciler.reconcileNext();
      expect(calls).toEqual(["recover"]);
      expect(socket?.closed).toBe(false);
      expect(await router.isAllocatedSidecarReady(TEST_TARGET)).toBe(true);

      await reconciler.reconcileNext();
      expect(calls).toEqual(["recover", "recover", "initialize", "ready"]);
      expect(socket?.closed).toBe(false);
    } finally {
      if (socket !== undefined) router.handleClose(socket);
    }
  });

  test("retries an identity validation failure for a connected worker past its deadline", async () => {
    const current = allocation({
      status: "allocated",
      generation: TEST_TARGET.generation,
      ensureAcceptedGeneration: TEST_TARGET.generation,
      connectDeadline: new Date(0),
    });
    let failValidation = false;
    const router = createAllocatedRouter({
      validateSidecarIdentity: async () => {
        if (failValidation) throw new Error("statement timeout");
        return true;
      },
    });
    const calls: string[] = [];
    let parkKind: string | undefined;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: async () => current,
          parkReconciliation: async (_allocationId, _leaseId, policy) => {
            calls.push("park");
            parkKind = policy.kind;
            return true;
          },
          beginReplacement: async () => {
            calls.push("release");
            return null;
          },
          beginUnrecoverableRelease: async () => {
            calls.push("release");
            return null;
          },
          markConnectionReady: async () => {
            calls.push("ready");
            return current;
          },
        }),
      }),
      router,
      onInitializationRecovery: async () => {
        calls.push("recover");
      },
      onReady: async () => {
        calls.push("initialize");
      },
    });
    const socket = await connectAllocated(router);
    failValidation = true;
    try {
      await reconciler.reconcileNext();
      expect(calls).toEqual(["recover", "park"]);
      expect(parkKind).toBe("retry-after-error");
      expect(socket.closed).toBe(false);

      failValidation = false;
      await reconciler.reconcileNext();
      expect(calls).toEqual([
        "recover",
        "park",
        "recover",
        "initialize",
        "ready",
      ]);
      expect(socket.closed).toBe(false);
      expect(await router.isAllocatedSidecarReady(TEST_TARGET)).toBe(true);
    } finally {
      router.handleClose(socket);
    }
  });

  for (const settlement of ["resolve", "reject"] as const) {
    test(`retains a notification lookup after the connection deadline until it ${settlement}s`, async () => {
      const validation = Promise.withResolvers<boolean>();
      const entered = Promise.withResolvers<boolean>();
      let checking = true;
      const router = createAllocatedRouter({
        validateSidecarIdentity: async (_identity, use) => {
          if (checking && use === "readiness") {
            entered.resolve(true);
            return validation.promise;
          }
          return true;
        },
      });
      const current = allocation({
        status: "allocated",
        generation: TEST_TARGET.generation,
        ensureAcceptedGeneration: TEST_TARGET.generation,
        connectDeadline: new Date(NOW.getTime() + 50),
      });
      const calls: string[] = [];
      let claims = 0;
      const reconciler = createSidecarAllocationReconciler({
        ...deps({
          store: fakeStore({
            claimNextReconcilable: async () => {
              claims += 1;
              return current;
            },
            parkReconciliation: async (_id, _leaseId, policy) => {
              expect(policy.kind).toBe("retry-after-error");
              calls.push("park");
              return true;
            },
            beginUnrecoverableRelease: async () => {
              calls.push("release");
              return { ...current, status: "releasing", generation: 2 };
            },
            markConnectionReady: async () => {
              calls.push("ready");
              return current;
            },
          }),
        }),
        router,
        maxConcurrentClaims: 1,
        leaseDurationMs: 1_000,
        operationTimeoutMs: 500,
        onReady: async () => {
          calls.push("initialize");
        },
      });
      router.events.on("sidecar.allocated.connected", (target) =>
        reconciler.handleConnected(target),
      );

      const reconciling = reconciler.reconcileNext();
      await tick();
      const socket = await connectAllocated(router, [
        TEST_IDENTITY.workflowRunAddress,
      ]);
      try {
        await entered.promise;
        await reconciling;
        expect(calls).toEqual(["park"]);
        expect(socket.closed).toBe(false);
        expect(await reconciler.reconcileNext()).toBe(false);
        expect(claims).toBe(1);

        checking = false;
        if (settlement === "resolve") validation.resolve(true);
        else validation.reject(new Error("statement timeout"));
        await tick();
        expect(calls).toEqual(["park"]);

        expect(await reconciler.reconcileNext()).toBe(true);
        expect(claims).toBe(2);
        expect(calls).toEqual(["park", "initialize", "ready"]);
        expect(socket.closed).toBe(false);
      } finally {
        checking = false;
        validation.resolve(true);
        await reconciling;
        await tick();
        router.handleClose(socket);
      }
    });
  }

  test("retries a hung lease validation without starting initialization", async () => {
    const validation = Promise.withResolvers<boolean>();
    const calls: string[] = [];
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: async () =>
            allocation({ status: "allocated", generation: 1 }),
          isReconciliationLeaseCurrent: () => validation.promise,
          scheduleRetry: async () => {
            calls.push("retry");
            return null;
          },
        }),
      }),
      operationTimeoutMs: 10,
      onReady: async () => {
        calls.push("initialize");
      },
    });
    try {
      await reconciler.reconcileNext();
    } finally {
      validation.resolve(true);
      await validation.promise;
    }
    expect(calls).toEqual(["retry"]);
  });

  test("cancels initialization when its lease cannot be renewed", async () => {
    let signal: AbortSignal | undefined;
    let ready = false;
    let retried = false;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: async () =>
            allocation({ status: "allocated", generation: 1 }),
          extendReconciliationLease: async () => false,
          markConnectionReady: async () => {
            ready = true;
            return null;
          },
          scheduleRetry: async () => {
            retried = true;
            return null;
          },
        }),
      }),
      leaseDurationMs: 30,
      onReady: (_allocation, context) => {
        signal = context.signal;
        return new Promise(() => {
          // The interrupted initialization never completes on its own.
        });
      },
    });
    await reconciler.reconcileNext();
    expect(signal?.aborted).toBe(true);
    expect(ready).toBe(false);
    expect(retried).toBe(false);
  });

  test("a renewal failure finishes without parking while its read retains capacity", async () => {
    const readiness = Promise.withResolvers<boolean>();
    const park = Promise.withResolvers<boolean>();
    const parkEntered = Promise.withResolvers<string>();
    let claims = 0;
    let renewals = 0;
    let reads = 0;
    let initialized = 0;
    const dependencies = deps({
      store: fakeStore({
        claimNextReconcilable: async () => {
          claims += 1;
          return allocation({ status: "allocated", generation: 1 });
        },
        extendReconciliationLease: async () => {
          renewals += 1;
          throw new Error("Database connection failed");
        },
        parkReconciliation: () => {
          parkEntered.resolve("park");
          return park.promise;
        },
        markConnectionReady: async () => null,
      }),
    });
    const reconciler = createSidecarAllocationReconciler({
      ...dependencies,
      maxConcurrentClaims: 1,
      leaseDurationMs: 90,
      router: {
        ...dependencies.router,
        isAllocatedSidecarReady: () =>
          ++reads === 1 ? readiness.promise : Promise.resolve(true),
      },
      onReady: async () => {
        initialized += 1;
      },
    });
    const work = reconciler.reconcileNext();
    try {
      expect(
        await Promise.race([work.then(() => "finished"), parkEntered.promise]),
      ).toBe("finished");
      expect(renewals).toBe(1);
      expect(initialized).toBe(0);
      expect(await reconciler.reconcileNext()).toBe(false);
      expect(claims).toBe(1);

      readiness.resolve(true);
      await tick();
      expect(initialized).toBe(0);
      expect(await reconciler.reconcileNext()).toBe(true);
      expect(claims).toBe(2);
      expect(initialized).toBe(1);
    } finally {
      readiness.resolve(true);
      park.resolve(false);
      await work;
    }
  });

  test("initialization can finish after the provider operation deadline", async () => {
    const calls: string[] = [];
    const secondRenewal = Promise.withResolvers<boolean>();
    let renewals = 0;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: async () =>
            allocation({ status: "allocated", generation: 1 }),
          extendReconciliationLease: async () => {
            renewals += 1;
            if (renewals === 2) secondRenewal.resolve(true);
            return true;
          },
          markConnectionReady: async () => {
            calls.push("ready");
            return null;
          },
          beginUnrecoverableRelease: async () => {
            calls.push("release");
            return allocation({ status: "releasing", generation: 2 });
          },
        }),
      }),
      operationTimeoutMs: 10,
      // The lease is scaffolding here, and it sets a real deadline against a
      // real timer: the heartbeat schedules its first renewal one third of
      // the lease after it starts, and that renewal must land before the
      // lease itself elapses or the reconciliation aborts as lease-lost. The
      // slack is the remaining two thirds -- twenty milliseconds at a lease
      // of thirty, which a loaded machine spends on scheduling delay alone,
      // and then nothing reaches `calls`. Three hundred keeps the same ratio
      // and makes that slack two hundred milliseconds, while the deadline
      // this test is about stays at ten.
      leaseDurationMs: 300,
      onReady: async (_allocation, { signal }) => {
        // The subject is that initialization may outlast the operation
        // deadline while lease renewals keep the claim alive. The renewals
        // run through the store double, so it reports the second one and
        // this awaits that report rather than polling for it.
        await secondRenewal.promise;
        signal.throwIfAborted();
        calls.push("initialized");
      },
    });
    await reconciler.reconcileNext();
    // Two renewals were reported before initialization returned, and both
    // fell after the ten-millisecond operation deadline -- so "initialized"
    // here is initialization surviving that deadline, not merely running.
    expect(calls).toEqual(["initialized", "ready"]);
  });

  test("cancels initialization when renewal hangs and ignores its late success", async () => {
    const renewalEntered = Promise.withResolvers<boolean>();
    const renewal = Promise.withResolvers<boolean>();
    const preparation = Promise.withResolvers<boolean>();
    const resumed = Promise.withResolvers<boolean>();
    const calls: string[] = [];
    let signal: AbortSignal | undefined;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: async () =>
            allocation({ status: "allocated", generation: 1 }),
          extendReconciliationLease: () => {
            renewalEntered.resolve(true);
            return renewal.promise;
          },
          markConnectionReady: async () => {
            calls.push("ready");
            return null;
          },
          scheduleRetry: async () => {
            calls.push("retry");
            return null;
          },
          beginUnrecoverableRelease: async () => {
            calls.push("release");
            return null;
          },
        }),
      }),
      leaseDurationMs: 30,
      onReady: async (_allocation, context) => {
        signal = context.signal;
        await preparation.promise;
        try {
          context.signal.throwIfAborted();
          calls.push("deploy");
        } finally {
          // Reported from a `finally`, so the report is ordered after the
          // hook has decided whether to record the deploy.
          resumed.resolve(true);
        }
      },
    });
    const work = reconciler.reconcileNext();
    try {
      await renewalEntered.promise;
      // The renewal never reports, so the lease expires and the controller
      // aborts. `runSidecarOperation` races the initialization against that
      // abort, so `reconcileNext` returns on it without waiting for the hung
      // renewal or the pending preparation -- and awaiting it is what
      // establishes that the abort was carried all the way out.
      // `signal.aborted` says only that the abort was raised.
      await work;
      expect(signal?.aborted).toBe(true);
      expect(calls).toEqual([]);
    } finally {
      renewal.resolve(true);
      preparation.resolve(true);
    }
    // Both late arrivals are queued by the two lines above, the renewal's
    // continuation first. The hook's report is queued behind its own
    // resumption, so this await sits after every effect either could have
    // had, and the empty `calls` is the late success being ignored.
    await resumed.promise;
    expect(signal?.aborted).toBe(true);
    expect(calls).toEqual([]);
  });

  test("a late claim leaves active initialization alone without parking", async () => {
    const current = allocation({ status: "allocated", generation: 1 });
    const entered = Promise.withResolvers<boolean>();
    const finish = Promise.withResolvers<boolean>();
    const lateClaim = Promise.withResolvers<SidecarAllocation>();
    const exclusions: (readonly string[])[] = [];
    let claims = 0;
    let initialized = 0;
    let parks = 0;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: ({ excludedAllocationIds = [] }) => {
            exclusions.push(excludedAllocationIds);
            if (++claims === 1) return Promise.resolve(current);
            return lateClaim.promise;
          },
          parkReconciliation: async () => {
            parks += 1;
            return true;
          },
          markConnectionReady: async () => null,
        }),
      }),
      onReady: async () => {
        initialized += 1;
        entered.resolve(true);
        await finish.promise;
      },
    });
    const first = reconciler.reconcileNext();
    const late = reconciler.reconcileNext();
    try {
      await entered.promise;
      lateClaim.resolve(current);
      expect(await late).toBe(true);
      expect(exclusions).toEqual([[], []]);
      expect(initialized).toBe(1);
      expect(parks).toBe(0);
    } finally {
      lateClaim.resolve(current);
      finish.resolve(true);
      await Promise.all([first, late]);
    }
  });

  test("excludes an allocation until its local initialization has finished", async () => {
    const entered = Promise.withResolvers<boolean>();
    const finish = Promise.withResolvers<boolean>();
    const exclusions: (readonly string[])[] = [];
    let claimed = false;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: async (args) => {
            exclusions.push(args.excludedAllocationIds ?? []);
            if (claimed) return null;
            claimed = true;
            return allocation({ status: "allocated", generation: 1 });
          },
          markConnectionReady: async () => null,
        }),
      }),
      onReady: async () => {
        entered.resolve(true);
        await finish.promise;
      },
    });
    const first = reconciler.reconcileNext();
    try {
      await entered.promise;
      expect(await reconciler.reconcileNext()).toBe(false);
    } finally {
      finish.resolve(true);
      await first;
    }
    expect(await reconciler.reconcileNext()).toBe(false);
    expect(exclusions).toEqual([[], ["alloc-1"], []]);
  });

  for (const connectedFirst of [false, true]) {
    test(`disconnect cancels initialization before its database write finishes${connectedFirst ? " after a connect" : ""}`, async () => {
      const entered = Promise.withResolvers<boolean>();
      const write = Promise.withResolvers<SidecarAllocation | null>();
      const late = Promise.withResolvers<boolean>();
      const calls: string[] = [];
      let signal: AbortSignal | undefined;
      const reconciler = createSidecarAllocationReconciler({
        ...deps({
          store: fakeStore({
            claimNextReconcilable: async () =>
              allocation({ status: "allocated", generation: 1 }),
            markConnectionLost: () => write.promise,
            markConnectionReady: async () => {
              calls.push("ready");
              return null;
            },
            scheduleRetry: async () => {
              calls.push("retry");
              return null;
            },
            beginUnrecoverableRelease: async () => {
              calls.push("release");
              return null;
            },
          }),
        }),
        onReady: async (_allocation, context) => {
          signal = context.signal;
          entered.resolve(true);
          await late.promise;
          context.signal.throwIfAborted();
        },
      });
      const work = reconciler.reconcileNext();
      await entered.promise;
      const target = { allocationId: "alloc-1", generation: 1 };
      if (connectedFirst) await reconciler.handleConnected(target);
      const disconnect = reconciler.handleDisconnect(target);
      try {
        expect(signal?.aborted).toBe(true);
        await work;
        expect(calls).toEqual([]);
      } finally {
        write.resolve(null);
        late.resolve(true);
        await disconnect;
      }
    });
  }

  test("excludes an allocation until its cancelled initialization settles", async () => {
    const entered = Promise.withResolvers<boolean>();
    const init = Promise.withResolvers<boolean>();
    const exclusions: (readonly string[])[] = [];
    const calls: string[] = [];
    let allowClaim = true;
    const reconciler = createSidecarAllocationReconciler({
      ...deps({
        store: fakeStore({
          claimNextReconcilable: async (args) => {
            exclusions.push(args.excludedAllocationIds ?? []);
            if (!allowClaim) return null;
            allowClaim = false;
            return allocation({ status: "allocated", generation: 1 });
          },
          markConnectionLost: async () => null,
          markConnectionReady: async () => {
            calls.push("ready");
            return allocation({ status: "allocated", generation: 1 });
          },
        }),
      }),
      maxConcurrentClaims: 1,
      onReady: async (_allocation, context) => {
        entered.resolve(true);
        await init.promise;
        context.signal.throwIfAborted();
        calls.push("initialize");
      },
    });
    const work = reconciler.reconcileNext();
    await entered.promise;
    const disconnect = reconciler.handleDisconnect({
      allocationId: "alloc-1",
      generation: 1,
    });
    try {
      await disconnect;
      await work;
      expect(calls).toEqual([]);
      expect(await reconciler.reconcileNext()).toBe(false);
      expect(exclusions).toEqual([[]]);

      init.resolve(true);
      await tick();
      allowClaim = true;
      expect(await reconciler.reconcileNext()).toBe(true);
      expect(exclusions).toEqual([[], []]);
      expect(calls).toEqual(["initialize", "ready"]);
    } finally {
      init.resolve(true);
      await work;
    }
  });

  test("a disconnect during ensure clears an earlier slow connect notification", async () => {
    const entered = Promise.withResolvers<boolean>();
    const ensure = Promise.withResolvers<EnsureSidecarResult>();
    const wake = Promise.withResolvers<boolean>();
    const provisioning = allocation({
      status: "provisioning",
      generation: 1,
      sidecarId: "sc-new",
      connectDeadline: new Date(NOW.getTime() + 120_000),
    });
    const calls: string[] = [];
    const reconciler = createSidecarAllocationReconciler(
      deps({
        ready: false,
        store: fakeStore({
          claimNextReconcilable: async () => allocation(),
          bindInitialSidecar: async () => provisioning,
          markAllocated: async () =>
            allocation({
              ...provisioning,
              status: "allocated",
              ensureAcceptedGeneration: 1,
            }),
          wakeReconciliation: () => wake.promise,
          markConnectionLost: async () => null,
          parkReconciliation: async () => {
            calls.push("park");
            return true;
          },
          scheduleRetry: async () => {
            calls.push("retry");
            return null;
          },
        }),
        provisioner: testProvisioner({
          ensure() {
            entered.resolve(true);
            return ensure.promise;
          },
        }),
      }),
    );
    const work = reconciler.reconcileNext();
    await entered.promise;
    const target = { allocationId: "alloc-1", generation: 1 };
    const connected = reconciler.handleConnected(target);
    const disconnected = reconciler.handleDisconnect(target);
    try {
      wake.resolve(true);
      await Promise.all([connected, disconnected]);
    } finally {
      ensure.resolve({ kind: "accepted" });
      await work;
    }
    expect(calls).toEqual(["park"]);
  });

  test.each(["success", "failure"] as const)(
    "consumes the initial connect before initialization reports %s",
    async (outcome) => {
      const entered = Promise.withResolvers<boolean>();
      const ensure = Promise.withResolvers<EnsureSidecarResult>();
      const wake = Promise.withResolvers<boolean>();
      const readinessChecked = Promise.withResolvers<boolean>();
      const provisioning = allocation({
        status: "provisioning",
        generation: 1,
        sidecarId: "sc-new",
      });
      const allocated = allocation({
        ...provisioning,
        status: "allocated",
        ensureAcceptedGeneration: 1,
      });
      const calls: string[] = [];
      let scheduled:
        | Parameters<AllocationStore["scheduleRetry"]>[0]
        | undefined;
      let initializations = 0;
      const dependencies = deps({
        store: fakeStore({
          claimNextReconcilable: async () => allocation(),
          bindInitialSidecar: async () => provisioning,
          markAllocated: async () => allocated,
          wakeReconciliation: () => wake.promise,
          scheduleRetry: async (args) => {
            scheduled = args;
            calls.push("retry");
            return allocated;
          },
          markConnectionReady: async () => {
            calls.push("ready");
            return allocated;
          },
        }),
        provisioner: testProvisioner({
          ensure() {
            entered.resolve(true);
            return ensure.promise;
          },
        }),
      });
      const reconciler = createSidecarAllocationReconciler({
        ...dependencies,
        router: {
          ...dependencies.router,
          isAllocatedSidecarReady: async () => {
            readinessChecked.resolve(true);
            return true;
          },
        },
        onReady: async () => {
          initializations += 1;
          if (outcome === "failure") {
            throw new Error("catalog temporarily unavailable");
          }
        },
      });
      const work = reconciler.reconcileNext();
      await entered.promise;
      const connected = reconciler.handleConnected({
        allocationId: "alloc-1",
        generation: 1,
      });
      try {
        ensure.resolve({ kind: "accepted" });
        await readinessChecked.promise;
      } finally {
        wake.resolve(true);
        await Promise.all([connected, work]);
      }

      expect(initializations).toBe(1);
      if (outcome === "success") {
        expect(calls).toEqual(["ready"]);
        expect(scheduled).toBeUndefined();
      } else {
        expect(calls).toEqual(["retry"]);
        expect(scheduled).toMatchObject({
          expectedLeaseId: "lease-1",
          nextAttemptAt: new Date(NOW.getTime() + 30_000),
          failure: {
            code: "sidecar_initialization_failed",
            message: "catalog temporarily unavailable",
          },
        });
      }
    },
  );

  test.each(["success", "failure"] as const)(
    "preserves a later connect and the initialization %s",
    async (outcome) => {
      const entered = Promise.withResolvers<boolean>();
      const initialized = Promise.withResolvers<boolean>();
      const provisioning = allocation({
        status: "provisioning",
        generation: 1,
        sidecarId: "sc-new",
      });
      const allocated = allocation({
        ...provisioning,
        status: "allocated",
        ensureAcceptedGeneration: 1,
      });
      const calls: string[] = [];
      let claims = 0;
      let initializations = 0;
      const reconciler = createSidecarAllocationReconciler({
        ...deps({
          store: fakeStore({
            claimNextReconcilable: async () =>
              claims++ === 0 ? allocation() : allocated,
            bindInitialSidecar: async () => provisioning,
            markAllocated: async () => allocated,
            scheduleRetry: async (args) => {
              expect(args.expectedGeneration).toBe(1);
              if (outcome === "failure") {
                expect(args.nextAttemptAt).toEqual(
                  new Date(NOW.getTime() + 30_000),
                );
                expect(args.failure).toEqual({
                  code: "sidecar_initialization_failed",
                  message: "catalog temporarily unavailable",
                });
              } else {
                expect(args.nextAttemptAt).toEqual(NOW);
              }
              calls.push("retry");
              return allocated;
            },
            markConnectionReady: async () => {
              calls.push("ready");
              return allocated;
            },
          }),
        }),
        onReady: async () => {
          if (initializations++ === 0) {
            entered.resolve(true);
            await initialized.promise;
            if (outcome === "failure") {
              throw new Error("catalog temporarily unavailable");
            }
          }
        },
      });
      const first = reconciler.reconcileNext();
      await entered.promise;
      try {
        await reconciler.handleConnected({
          allocationId: "alloc-1",
          generation: 1,
        });
      } finally {
        initialized.resolve(true);
        await first;
      }
      // A late connect schedules an immediate follow-up however the
      // initialization went: the follow-up fails a deployment a restarted
      // worker no longer holds and is a no-op when the worker is unchanged.
      expect(calls).toEqual(["retry"]);
      await reconciler.reconcileNext();
      expect(calls).toEqual(["retry", "ready"]);
    },
  );

  test("applies reconnect after an earlier disconnect write completes", async () => {
    const disconnectWrite = Promise.withResolvers<SidecarAllocation | null>();
    const calls: string[] = [];
    const reconciler = createSidecarAllocationReconciler(
      deps({
        store: fakeStore({
          markConnectionLost: () => {
            calls.push("disconnect");
            return disconnectWrite.promise;
          },
          wakeReconciliation: async () => {
            calls.push("connect");
            return true;
          },
        }),
      }),
    );
    const target = { allocationId: "alloc-1", generation: 1 };
    const disconnected = reconciler.handleDisconnect(target);
    const connected = reconciler.handleConnected(target);
    await Promise.resolve();
    await Promise.resolve();
    expect(calls).toEqual(["disconnect"]);
    disconnectWrite.resolve(null);
    await Promise.all([disconnected, connected]);
    expect(calls).toEqual(["disconnect", "connect"]);
  });
});

describe("the placement frozen with a deployment", () => {
  const placed = {
    principalId: "prn_deployer",
    placementHint: "laptop",
  };
  const deploymentFor = async () => placed;
  // Only a choice reads tenant policy, so one that no longer parses holds up
  // no placement that keeps its provisioner.
  const placementPolicy = async (): Promise<never> => {
    throw new Error("The tenant's sidecar policy does not parse");
  };

  function recording(ensured: unknown[]): SidecarProvisioner {
    return testProvisioner({
      async ensure(request) {
        ensured.push(request);
        return { kind: "accepted", scope: "scope-from-provisioner" };
      },
    });
  }

  function claimOnce(row: SidecarAllocation) {
    let claimed = false;
    return async () => {
      if (claimed) return null;
      claimed = true;
      return row;
    };
  }

  test("reaches the ensure of a first placement", async () => {
    const ensured: unknown[] = [];
    const scopes: (string | undefined)[] = [];
    const store = fakeStore({
      claimNextReconcilable: claimOnce(allocation()),
      bindInitialSidecar: async () =>
        allocation({
          status: "provisioning",
          generation: 1,
          sidecarId: "sc-new",
          connectDeadline: new Date(NOW.getTime() + 120_000),
          reconciliationLeaseId: "lease-1",
        }),
      markAllocated: async (args) => {
        scopes.push(args.scope);
        return null;
      },
    });

    await createSidecarAllocationReconciler(
      deps({
        store,
        provisioner: recording(ensured),
        deploymentFor,
        placementPolicy,
      }),
    ).reconcileNext();

    expect(ensured).toEqual([expect.objectContaining(placed)]);
    expect(scopes).toEqual(["scope-from-provisioner"]);
  });

  test("reaches the ensure of a replacement", async () => {
    const ensured: unknown[] = [];
    const replacing = allocation({
      status: "replacing",
      generation: 2,
      sidecarId: "sc-old",
      externalRef: "vm-old",
    });
    const store = fakeStore({
      claimNextReconcilable: claimOnce(replacing),
      bindReplacementSidecar: async () =>
        allocation({
          ...replacing,
          status: "provisioning",
          sidecarId: "sc-new",
          connectDeadline: new Date(NOW.getTime() + 120_000),
          reconciliationLeaseId: "lease-1",
        }),
      markAllocated: async () => null,
    });

    await createSidecarAllocationReconciler(
      deps({
        store,
        provisioner: recording(ensured),
        deploymentFor,
        placementPolicy,
      }),
    ).reconcileNext();

    expect(ensured).toEqual([expect.objectContaining(placed)]);
  });

  test("reaches the chooser and the ensure of a wake", async () => {
    const ensured: unknown[] = [];
    const contexts: unknown[] = [];
    const resuming = allocation({
      status: "replacing",
      generation: 3,
      deploymentCleanupConfirmed: true,
      providerHoldReleased: true,
    });
    const store = fakeStore({
      claimNextReconcilable: claimOnce(resuming),
      getAnchorStandbyState: async () => "resuming",
      bindReplacementSidecar: async (args) =>
        allocation({
          ...resuming,
          ...args.binding,
          status: "provisioning",
          generation: 4,
          sidecarId: args.sidecarId,
          connectDeadline: args.connectDeadline,
        }),
      markAllocated: async () => null,
    });

    await createSidecarAllocationReconciler(
      deps({
        store,
        provisioner: recording(ensured),
        deploymentFor,
        chooser: (candidates, { purpose, principalId, placementHint }) => {
          contexts.push({ purpose, principalId, placementHint });
          return candidates[0] ?? null;
        },
      }),
    ).reconcileNext();

    expect(contexts).toEqual([{ purpose: "resume", ...placed }]);
    expect(ensured).toEqual([expect.objectContaining(placed)]);
  });
});
