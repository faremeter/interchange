import type { CycleRecord } from "../cycle-record";

/** A record with no facts, for a commit the inference loop did not make. */
export function emptyCycleRecord(): CycleRecord {
  return { decisions: [], inferences: [], transforms: [] };
}
