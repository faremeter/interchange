import type { StoragePath } from "@intx/storage-isogit";

/**
 * The directory of a deployment's local durable-conversation stores, one per
 * agent key, under the sidecar data dir, joined with `path`. No current code
 * writes it; the deploy router removes any copies it holds at undeploy.
 */
export function conversationStateRoot(
  path: Pick<StoragePath, "join">,
  dataDir: string,
  workflowRunRepoId: string,
): string {
  return path.join(dataDir, "agent-conversation-state", workflowRunRepoId);
}
