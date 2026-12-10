import { getLogger } from "@intx/log";
import { createPackReceiver } from "@intx/pack-transport";
import type { RepoId } from "@intx/types/repo";
import type {
  PackDoneFrame,
  PackPushFrame,
  PackRejectFrame,
} from "@intx/types/sidecar";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";
import {
  deploymentBinding,
  type AllocatedIdentity,
  type Connection,
  type LinkState,
} from "./link-state";
import type { SidecarLookups } from "./sidecar-events";
import type { WsHandle } from "./pending-tracker";

const logger = getLogger(["hub", "ws", "sidecar"]);

/**
 * Bind pack writes to the repository implied by the authenticated
 * incarnation: an allocation may only write its own deployment's workflow-run
 * repository, and only as the generation this connection hosts. It authorizes
 * the write even when the address is not routed: a stopped worker is not
 * routed, but its stop is confirmed only once its remaining history reaches
 * the Hub.
 */
function connCanPushRepo(
  conn: Connection,
  frame: { agentAddress: string; generation: number; repoId: RepoId },
): boolean {
  const binding = deploymentBinding(conn, frame.agentAddress);
  if (binding?.generation !== frame.generation) return false;
  return (
    frame.repoId.kind === "workflow-run" &&
    frame.repoId.id === workflowRunRepoIdForAddress(frame.agentAddress).id
  );
}

/** Workflow-run history a sidecar pushes to the Hub. */
export function createPackIngest({
  link,
  isStopped,
  lookups,
}: {
  link: LinkState;
  /** Whether the Hub confirmed this generation's workflow stop. */
  isStopped: (binding: AllocatedIdentity) => boolean;
  lookups: SidecarLookups;
}) {
  const receiver = createPackReceiver();

  function reject(
    conn: Connection,
    frame: Pick<PackDoneFrame, "agentAddress" | "repoId" | "transferId">,
    reason: PackRejectFrame["reason"],
  ): void {
    conn.send({
      type: "repo.pack.reject",
      agentAddress: frame.agentAddress,
      repoId: frame.repoId,
      transferId: frame.transferId,
      reason,
    });
  }

  // The generation whose workflow stop the Hub confirmed, when the pack is
  // for its workflow-run repository. That history is final.
  function stoppedSender(
    conn: Connection,
    frame: PackPushFrame | PackDoneFrame,
  ): AllocatedIdentity | undefined {
    const binding = deploymentBinding(conn, frame.agentAddress);
    return frame.repoId.kind === "workflow-run" &&
      binding !== undefined &&
      isStopped(binding)
      ? binding
      : undefined;
  }

  // The sender holds a transfer open until it is answered, so a done that
  // fails validation is still rejected when it names its transfer.
  function rejectMalformedDone(
    ws: WsHandle,
    done: Pick<PackDoneFrame, "agentAddress" | "repoId" | "transferId">,
  ): void {
    const conn = link.connection(ws);
    if (conn === undefined) return;
    if (done.repoId.kind === "workflow-run") receiver.cancel(done.transferId);
    reject(conn, done, "corrupt");
  }

  function handlePush(ws: WsHandle, frame: PackPushFrame): void {
    const conn = link.connection(ws);
    if (conn === undefined) return;
    // A chunk of a transfer the connection may not make is dropped: the
    // transfer is answered once, when its `repo.pack.done` is rejected.
    if (
      stoppedSender(conn, frame) !== undefined ||
      !connCanPushRepo(conn, frame)
    )
      return;

    const reason = receiver.handlePush(frame);
    if (reason !== null) reject(conn, frame, reason);
  }

  async function handleDone(ws: WsHandle, frame: PackDoneFrame): Promise<void> {
    const conn = link.connection(ws);
    if (conn === undefined) return;
    const stopped = stoppedSender(conn, frame);
    if (stopped !== undefined) {
      logger.warn`Rejected repo.pack.done from allocation ${stopped.allocationId} after its workflow stop`;
      reject(conn, frame, "path_violation");
      return;
    }
    const identity = deploymentBinding(conn, frame.agentAddress);
    if (identity === undefined || !connCanPushRepo(conn, frame)) {
      // Answer rather than drop: the sender holds the transfer open until it
      // is answered, and later pushes to the same repository wait behind it.
      logger.warn`Rejected repo.pack.done for ${frame.agentAddress} generation ${String(frame.generation)} outside sidecar ${conn.sidecarId}'s routed repositories`;
      reject(conn, frame, "path_violation");
      return;
    }

    const result = receiver.handleDone(frame);
    if (result === null) {
      reject(conn, frame, "corrupt");
      return;
    }

    const receivePackLookup = lookups.receiveWorkflowRunPack;
    if (receivePackLookup === undefined) {
      conn.send({
        type: "repo.pack.ack",
        agentAddress: frame.agentAddress,
        repoId: frame.repoId,
        transferId: frame.transferId,
      });
      return;
    }

    let verdict: Awaited<ReturnType<typeof receivePackLookup>>;
    try {
      verdict = await receivePackLookup(
        frame.repoId,
        result.pack,
        result.ref,
        result.commitSha,
        {
          kind: "allocated",
          agentAddress: frame.agentAddress,
          allocationId: identity.allocationId,
          anchorRunId: identity.anchorRunId,
          generation: identity.generation,
        },
      );
    } catch (err) {
      // A lookup that throws still owes the sender its answer: the socket
      // stays open for the sidecar's other deployments, so nothing else
      // settles the transfer, and later pushes to the repository wait on it.
      logger.error`Receiving the pack for ${frame.agentAddress} generation ${String(frame.generation)} failed: ${err instanceof Error ? err.message : String(err)}`;
      verdict = { accepted: false, reason: "corrupt" };
    }

    // Connection may have closed during async verification.
    const currentConn = link.connection(ws);
    if (currentConn === undefined) return;

    if (verdict.accepted) {
      currentConn.send({
        type: "repo.pack.ack",
        agentAddress: frame.agentAddress,
        repoId: frame.repoId,
        transferId: frame.transferId,
      });
    } else {
      reject(currentConn, frame, verdict.reason);
    }
  }

  return {
    handlePush,
    handleDone,
    rejectMalformedDone,
    cancelByAgent: (agentAddress: string) => {
      receiver.cancelByAgent(agentAddress);
    },
  };
}
