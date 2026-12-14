import { getLogger } from "@intx/log";
import type { SuspendableChildSettlement } from "@intx/workflow";
import type { SignalChannelHandle } from "../seams/signal-channel";

const logger = getLogger(["workflow-host", "child"]);

/**
 * The teardown that a spawned run's handle runs once the run settles. A
 * `childWorkflow` child, an onTrigger body and a loop iteration each get
 * their handle from `createSuspendableChildHandle`, which calls this once on
 * every settlement. The teardown always stops the run's own signal channel.
 *
 * It reclaims the run's local storage only when the run's terminal event is
 * durable (`terminal`). When the run's `complete` rejects (`uncommitted`),
 * the log has no terminal, and the directory stays until undeploy. A run
 * that stays parked does not settle, so its storage stays while the park is
 * open. The directory holds the run's attempt workspaces, and an approval
 * resume in the same attempt on the same host keeps its workspace. A
 * restore of a step's state does not read it: a restore and a park read use
 * the step's committed state.
 *
 * The handle runs a `terminal` teardown in the background and waits for an
 * `uncommitted` one before it wakes the run's waiters, so a slow channel stop
 * holds up the parent. It catches neither, so the teardown must not reject.
 * It logs a failure of the channel stop and still reclaims the storage of a
 * terminal run. `cleanupRunStorage` must not reject.
 */
export function createSpawnedRunCleanup(args: {
  signalChannel: Pick<SignalChannelHandle, "stop">;
  cleanupRunStorage: (runId: string) => Promise<void>;
  childRunId: string;
}): (settlement: SuspendableChildSettlement) => Promise<void> {
  const { signalChannel, cleanupRunStorage, childRunId } = args;
  return async (settlement) => {
    try {
      await signalChannel.stop();
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.warn`signal channel stop failed for runId=${childRunId}: ${message}`;
    }
    if (settlement.kind === "terminal") {
      await cleanupRunStorage(childRunId);
    }
  };
}
