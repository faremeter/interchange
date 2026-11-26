import path from "node:path";

/**
 * The directory of a deployment's local durable-conversation stores, one per
 * agent key, under the sidecar data dir. No current code writes it; the
 * deploy router removes any copies it holds at undeploy.
 */
export function conversationStateRoot(
  dataDir: string,
  workflowRunRepoId: string,
): string {
  return path.join(dataDir, "agent-conversation-state", workflowRunRepoId);
}
