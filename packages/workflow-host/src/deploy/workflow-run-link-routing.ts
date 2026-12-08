import type { WorkflowRunRefTips } from "@intx/types/sidecar";

import type { WorkflowRunPackPushingRepoStore } from "./workflow-run-pack-client";
import type { SidecarDeployRouter } from "./workflow-host-wiring";

/**
 * Carry the hub link's routing of deployment addresses to the workflow-run
 * pack pusher and the deploy router. `deployRouter` is read only once a
 * `welcome` arrives, since the router is built after this.
 */
export function createWorkflowRunLinkRouting(opts: {
  pushes: Pick<
    WorkflowRunPackPushingRepoStore,
    "adoptHubRefTips" | "notifyAddressRoutable" | "markAddressUnroutable"
  >;
  deployRouter: () => Pick<
    SidecarDeployRouter,
    "reEmitParkedCorrelations" | "reportStoppedDeployments"
  >;
}) {
  const { pushes, deployRouter } = opts;
  // Until the link starts, no Hub routes a deployment or has said which tips
  // it holds, so a deployment restored before then pushes only once a
  // `welcome` routes it, from the tips that `welcome` reports.
  let linkStarted = false;
  return {
    /** Called just before the hub link starts. */
    linkStarting: (): void => {
      linkStarted = true;
    },
    /** Called when the deploy router registers a deployment. */
    deploymentRegistered: (agentAddress: string): void => {
      if (!linkStarted) pushes.markAddressUnroutable(agentAddress);
    },
    /**
     * On `welcome`: re-drive any workflow-run pack the disconnect cancelled,
     * and ship whatever the Hub's history lacks, as after a restore from a
     * backup. The Hub has routed each address by the time it sends `welcome`,
     * so it accepts the re-shipped pack. Without this, a synchronous
     * single-step run whose only pack was interrupted mid-transfer never
     * re-ships, because it has no later local write to re-arm the coalescing
     * loop.
     */
    addressesRoutable: (
      addresses: readonly string[],
      refTips: ReadonlyMap<string, WorkflowRunRefTips>,
    ): void => {
      const router = deployRouter();
      // Where each held deployment's pushes start, a stopped one's included,
      // is set before any of them resumes.
      for (const [address, tips] of refTips) {
        pushes.adoptHubRefTips(address, tips);
      }
      for (const address of addresses) {
        pushes.notifyAddressRoutable(address);
        // Trigger B: re-register the deployment's parked correlations. A long hub
        // outage can evict a `signal.correlation.register` frame from the link's
        // bounded send queue; re-driving it on reconnect recovers the parked
        // run's approvability. Two independent facts make this safe:
        //   - The hub-side co-write's `registerSignalCorrelation` throws only when
        //     the deployment has no `status = "deployed"` row. That row is written
        //     at DEPLOY time and persists across the outage -- the reconnect
        //     re-routes the address in the hub's in-memory index but writes no DB
        //     status, so the lookup already resolves. (The frame also lands after
        //     the address is routable: the link fires this on `welcome`, which
        //     the Hub sends once it has routed the address.)
        //   - A sidecar restart re-emits the parked set twice (child
        //     re-establishment fires Trigger A too), but the co-write dedups on
        //     the `correlationId` PK/unique constraints via `onConflictDoNothing`,
        //     so the duplicate is a no-op. The pre-existing non-transactional
        //     status-check window in `registerSignalCorrelation` that this
        //     widened concurrency exercises is tracked in INTR-338, out of scope
        //     here.
        router.reEmitParkedCorrelations(address);
      }
      // A stopped deployment pushes from the tips this welcome gave it, so its
      // stop report goes after every deployment's tips are adopted.
      router.reportStoppedDeployments();
    },
    /**
     * When a connection opens or closes, block the deployment addresses'
     * workflow-run pushes until the next `welcome` routes them, which also
     * says where the Hub's history stands. Without the block, the coalescing
     * pusher keeps trying to send packs the link cannot carry until then.
     */
    addressesUnroutable: (addresses: readonly string[]): void => {
      for (const address of addresses) pushes.markAddressUnroutable(address);
    },
  };
}
