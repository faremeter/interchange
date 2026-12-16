import type { WorkflowRunRefTips } from "@intx/types/sidecar";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";

import type { AgentRepoStore } from "./agent-repo";
import type { RepoStore } from "./repo-store";
import { WORKFLOW_RUN_RESTORE_REFS } from "./workflow-run-layout";
import type {
  AllocatedSidecarTarget,
  SidecarAllocationRouter,
} from "./ws/sidecar-contracts";

/**
 * Read the Hub's tip of each authoritative ref of a deployment's history.
 * Read durably when the Hub confirms from them that it holds a worker's whole
 * history, after which the worker may let its copy go. A `welcome` reads them
 * as they stand: they only say where the sidecar's next push starts, and a
 * crash that loses one also ends the connection that carried it.
 */
export async function readWorkflowRunRefTips(
  repoStore: Pick<RepoStore, "resolveRef">,
  agentAddress: string,
  { durable }: { readonly durable: boolean },
): Promise<WorkflowRunRefTips> {
  const repoId = workflowRunRepoIdForAddress(agentAddress);
  const tips: WorkflowRunRefTips = {};
  for (const ref of WORKFLOW_RUN_RESTORE_REFS)
    tips[ref] = await repoStore.resolveRef({ kind: "hub" }, repoId, ref, {
      durable,
    });
  return tips;
}

/**
 * Describe the first ref whose tip the worker reports differently from the
 * Hub, or return null when the Hub holds the worker's whole history. Only
 * the Hub's refs count: they are the authoritative set, so a ref only the
 * worker reports is ignored, and one the worker leaves out differs.
 */
export function describeUnreceivedWorkflowHistory(
  hub: WorkflowRunRefTips,
  worker: WorkflowRunRefTips,
): string | null {
  for (const [ref, tip] of Object.entries(hub)) {
    const workerTip = worker[ref];
    if (workerTip !== tip)
      return `${ref} is at ${tip ?? "no commit"} on the Hub and ${workerTip ?? "no commit"} on the worker`;
  }
  return null;
}

/**
 * Seed a first deploy on its exact allocation with every workflow-run ref the
 * Hub holds for the deployment. The Hub holds none unless the deployment was
 * seeded, since its own copy only grows from the worker's pushes. Refs are
 * sent sequentially and the function resolves only after the worker
 * acknowledges each one, making it a barrier the deploy path can place before
 * supervisor spawn.
 */
export async function restoreWorkflowRunToAllocation(args: {
  agentRepoStore: AgentRepoStore;
  allocationRouter: Pick<
    SidecarAllocationRouter,
    "sendWorkflowRunPackToAllocation"
  >;
  allocationTarget: AllocatedSidecarTarget;
  agentAddress: string;
  signal?: AbortSignal;
}): Promise<void> {
  const { agentRepoStore, allocationRouter, allocationTarget, agentAddress } =
    args;
  const principal = { kind: "hub" } as const;
  const repoId = workflowRunRepoIdForAddress(agentAddress);

  for (const ref of WORKFLOW_RUN_RESTORE_REFS) {
    args.signal?.throwIfAborted();
    const tip = await agentRepoStore.repoStore.resolveRef(
      principal,
      repoId,
      ref,
      { durable: true },
    );
    args.signal?.throwIfAborted();
    if (tip === null) continue;

    const pack = await agentRepoStore.repoStore.createPack(
      principal,
      repoId,
      ref,
      { commitSha: tip, retain: false },
    );
    args.signal?.throwIfAborted();
    await allocationRouter.sendWorkflowRunPackToAllocation(
      allocationTarget,
      agentAddress,
      pack.pack,
      pack.ref,
      pack.commitSha,
      args.signal,
    );
  }
  args.signal?.throwIfAborted();
}
