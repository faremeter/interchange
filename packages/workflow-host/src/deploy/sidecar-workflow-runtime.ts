// The sidecar's workflow side of the hub link, built in one place: the
// deploy router, the inbound routers it registers deployments with, the
// workflow-run pack client, restorer and pushing store, and the routing
// of deployment addresses on `welcome` and disconnect.
//
// The host supplies every concrete part. The link side arrives when the
// host's orchestrator builds the runtime: the sessions and key store, the
// outbound sinks, and the inbound mail policy registry whose lookup the
// orchestrator's hub link reads. This module names no orchestrator type: it
// meets one structurally.

import type { LocalRepoStore } from "@intx/hub-sessions/substrate";
import type {
  HostedIncarnation,
  WorkflowRunRefTips,
} from "@intx/types/sidecar";

import {
  createDeploymentAddressRegistry,
  createMultistepCredentialsRouter,
  createMultistepDrainRouter,
  createMultistepGrantsRouter,
  createMultistepMailRouter,
  createMultistepSignalRouter,
  createWorkflowRunPackClient,
  createWorkflowRunPackPushingRepoStore,
  type CreateWorkflowRunPackClientOpts,
  type MultistepCredentialsRouter,
  type MultistepDrainRouter,
  type MultistepGrantsRouter,
  type MultistepMailRouter,
  type MultistepSignalRouter,
} from "./workflow-run-pack-client";
import {
  createWorkflowRunPackRestorer,
  type WorkflowRunPackRestorer,
} from "./workflow-run-pack-restore";
import { createWorkflowRunLinkRouting } from "./workflow-run-link-routing";
import { WORKFLOW_RUN_RECORD_FILENAME } from "./workflow-run-record";
import {
  createSidecarDeployRouter,
  type SidecarDeployRouter,
  type SidecarDeployRouterDeps,
} from "./workflow-host-wiring";

// `Omit` accepts any key, so a renamed router dependency would slip through
// it silently; this one does not.
type StrictOmit<T, K extends keyof T> = Omit<T, K>;

/** What the host's orchestrator hands the runtime when it builds it. */
export type SidecarWorkflowLink = Pick<
  SidecarDeployRouterDeps,
  | "sessions"
  | "keyStore"
  | "publishDeploymentStopped"
  | "publishDeploymentWoken"
> & {
  publishWorkflowInferenceEvent: NonNullable<
    SidecarDeployRouterDeps["publishWorkflowInferenceEvent"]
  >;
  publishWorkflowSuspension: NonNullable<
    SidecarDeployRouterDeps["publishWorkflowSuspension"]
  >;
  publishWorkflowSuspensionRelease: NonNullable<
    SidecarDeployRouterDeps["publishWorkflowSuspensionRelease"]
  >;
  pushWorkflowRunPack: CreateWorkflowRunPackClientOpts["hubLink"]["pushWorkflowRunPack"];
  inboundMailPolicyRegistry: NonNullable<
    SidecarDeployRouterDeps["inboundMailPolicyRegistry"]
  >;
};

/** What the host process supplies: the router's concrete parts. */
export type SidecarWorkflowRuntimeOptions = StrictOmit<
  SidecarDeployRouterDeps,
  | "sessions"
  | "keyStore"
  | "repoStore"
  | "registerDeployment"
  | "unregisterDeployment"
  | "reportDeploymentRefTips"
  | "removeRunRepository"
  | "multistepMailRouter"
  | "multistepSignalRouter"
  | "multistepDrainRouter"
  | "multistepGrantsRouter"
  | "multistepCredentialsRouter"
  | "inboundMailPolicyRegistry"
  | "publishWorkflowInferenceEvent"
  | "publishWorkflowSuspension"
  | "publishWorkflowSuspensionRelease"
  | "publishDeploymentStopped"
  | "publishDeploymentWoken"
> & {
  /**
   * The workflow-run repo store without the pack-pushing wrapper. The
   * restorer and repository removal use it as is; the router writes
   * through the wrapper this module builds over it.
   */
  repoStore: LocalRepoStore;
  /** Whether a pack push failed because the hub link went down. */
  isConnectionLost: (error: unknown) => boolean;
};

/** The sidecar's workflow side of the hub link. */
export type SidecarWorkflowRuntime = {
  deployRouter: SidecarDeployRouter;
  applyWorkflowRunPack: WorkflowRunPackRestorer;
  mailInboundRouter: MultistepMailRouter;
  signalInboundRouter: MultistepSignalRouter;
  drainInboundRouter: MultistepDrainRouter;
  grantsInboundRouter: MultistepGrantsRouter;
  credentialsInboundRouter: MultistepCredentialsRouter;
  getIncarnations: () => HostedIncarnation[];
  onWorkflowAddressesRoutable: (
    addresses: readonly string[],
    refTips: ReadonlyMap<string, WorkflowRunRefTips>,
  ) => void;
  onWorkflowAddressesUnroutable: (addresses: readonly string[]) => void;
  /**
   * Restore the deployments a prior process persisted, then treat the link
   * as started. The host connects right after this resolves: a deployment
   * registered before then pushes only once a `welcome` routes it. If this
   * rejects, the boot fails, so no deployment is held unroutable for good.
   */
  restore(): Promise<void>;
};

export function createSidecarWorkflowRuntime(
  options: SidecarWorkflowRuntimeOptions,
): (link: SidecarWorkflowLink) => SidecarWorkflowRuntime {
  const { repoStore, isConnectionLost, ...routerOptions } = options;
  return (link) => {
    const registry = createDeploymentAddressRegistry();
    const mailRouter = createMultistepMailRouter();
    const signalRouter = createMultistepSignalRouter();
    const drainRouter = createMultistepDrainRouter();
    const grantsRouter = createMultistepGrantsRouter();
    const credentialsRouter = createMultistepCredentialsRouter();

    const packClient = createWorkflowRunPackClient({
      substrate: repoStore,
      hubLink: { pushWorkflowRunPack: link.pushWorkflowRunPack },
    });
    const applyWorkflowRunPack = createWorkflowRunPackRestorer({
      // Restore into the unwrapped store. Running Hub-authored history
      // through the pushing wrapper would echo the same pack straight back
      // to the Hub and present it as a new supervisor write.
      substrate: repoStore,
      markRestored: packClient.markRestored,
    });
    // A successful supervisor write against a workflow-run repo fires the
    // pack push before its Promise resolves; other writes pass through.
    const pushes = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      underlying: repoStore,
      packClient,
      registry,
      scheduleRetry: (callback, delayMs) => {
        const handle = setTimeout(callback, delayMs);
        return () => {
          clearTimeout(handle);
        };
      },
    });

    // The router registers deployments with the routing, and the routing
    // calls back into the router on `welcome`, so the routing reads the
    // router through a getter.
    const routing = createWorkflowRunLinkRouting({
      pushes,
      deployRouter: () => router,
    });

    const router = createSidecarDeployRouter({
      ...routerOptions,
      sessions: link.sessions,
      keyStore: link.keyStore,
      repoStore: pushes,
      registerDeployment: ({ runId, agentAddress, generation }) => {
        registry.record(runId, { agentAddress, generation });
        routing.deploymentRegistered(agentAddress);
      },
      unregisterDeployment: ({ runId, agentAddress }) => {
        registry.unregister(runId);
        pushes.forgetDeployment(runId, agentAddress);
      },
      reportDeploymentRefTips: (incarnation) =>
        pushes.reportWorkflowRunRefTips(incarnation),
      // The run record lives in the repository and goes last, so a crash
      // partway through leaves it for the next boot to report.
      removeRunRepository: (runId) =>
        repoStore.removeRepo(
          { kind: "workflow-run", id: runId },
          { last: WORKFLOW_RUN_RECORD_FILENAME },
        ),
      multistepMailRouter: mailRouter,
      inboundMailPolicyRegistry: link.inboundMailPolicyRegistry,
      multistepSignalRouter: signalRouter,
      multistepDrainRouter: drainRouter,
      multistepGrantsRouter: grantsRouter,
      multistepCredentialsRouter: credentialsRouter,
      publishWorkflowInferenceEvent: link.publishWorkflowInferenceEvent,
      publishWorkflowSuspension: link.publishWorkflowSuspension,
      publishWorkflowSuspensionRelease: link.publishWorkflowSuspensionRelease,
      ...(link.publishDeploymentStopped !== undefined
        ? { publishDeploymentStopped: link.publishDeploymentStopped }
        : {}),
      ...(link.publishDeploymentWoken !== undefined
        ? { publishDeploymentWoken: link.publishDeploymentWoken }
        : {}),
    });

    return {
      deployRouter: router,
      applyWorkflowRunPack,
      mailInboundRouter: mailRouter,
      signalInboundRouter: signalRouter,
      drainInboundRouter: drainRouter,
      grantsInboundRouter: grantsRouter,
      credentialsInboundRouter: credentialsRouter,
      getIncarnations: () => router.incarnations(),
      onWorkflowAddressesRoutable: routing.addressesRoutable,
      onWorkflowAddressesUnroutable: routing.addressesUnroutable,
      restore: async () => {
        await router.restoreWorkflowRuns();
        routing.linkStarting();
      },
    };
  };
}
