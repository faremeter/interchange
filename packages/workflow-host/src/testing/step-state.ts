import type {
  Principal,
  RepoId,
  RepoStore,
} from "@intx/hub-sessions/substrate";
import type { StepStateDelta } from "@intx/workflow";

/**
 * Commit a step-state change on its own, as the runtime would commit it with
 * the event that records its turn. For tests that drive a conversation store
 * without a run.
 */
export async function commitStepStateDelta(
  target: {
    substrate: RepoStore;
    workflowRunRepoId: RepoId;
    workflowRunRef: string;
    principal: Principal;
  },
  delta: StepStateDelta,
): Promise<void> {
  await target.substrate.writeTreeDelta(
    target.principal,
    target.workflowRunRepoId,
    target.workflowRunRef,
    {
      changedPathPrefixes: new Set(delta.changedPathPrefixes),
      computeDelta: (_parentCommitSha, prior) => delta.compute(prior),
      message: "commit a step-state change",
    },
  );
}
