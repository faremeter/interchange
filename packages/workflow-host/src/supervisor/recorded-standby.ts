import { type } from "arktype";

import {
  WORKFLOW_RUN_MAILBOX_PREFIX,
  type CommittedTreeEntry,
} from "@intx/hub-sessions/substrate";
import { deepStrictEqual } from "@intx/types/deep-equal";
import { WorkflowProjectionDefinition } from "@intx/types/sidecar";

import { ParkedCorrelation } from "../ipc/control-payloads";

/**
 * The supervisor records the history tip before asking for the child's parks.
 * With `deferMail`, mail waits for another wake. A new tip preserves the
 * parks and timer if the trees are identical or differ only under `mailbox/`.
 * The verified `definition` lets the sidecar lay out the steps without
 * starting a child. A pause survives history changes and leaves the timer off.
 */
export const RecordedStandby = type({
  parked: ParkedCorrelation.array(),
  "deferMail?": "true",
  "wakeAt?": "string.date.iso",
  tip: "string | null",
  definition: WorkflowProjectionDefinition,
  "paused?": "true",
});
export type RecordedStandby = typeof RecordedStandby.infer;

// Incoming mail updates the mailbox on the run's history ref while the
// child sleeps. Compare the other root entries by object id, including runs/.
export async function standbyHistoryMatches(
  standby: RecordedStandby,
  tip: string | null,
  readRoot: (commit: string) => Promise<CommittedTreeEntry[] | null>,
): Promise<boolean> {
  if (tip === standby.tip) return true;
  if (!standby.deferMail || tip === null || standby.tip === null) return false;
  const [oldRoot, newRoot] = await Promise.all([
    readRoot(standby.tip),
    readRoot(tip),
  ]);
  if (oldRoot === null || newRoot === null) return false;
  if (deepStrictEqual(oldRoot, newRoot)) return true;
  const isMailbox = (entry: CommittedTreeEntry) =>
    entry.name === WORKFLOW_RUN_MAILBOX_PREFIX;
  if (newRoot.find(isMailbox)?.type !== "tree") return false;
  return deepStrictEqual(
    oldRoot.filter((entry) => !isMailbox(entry)),
    newRoot.filter((entry) => !isMailbox(entry)),
  );
}
