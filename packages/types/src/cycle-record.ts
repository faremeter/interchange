import { type } from "arktype";

import { TransformRecord } from "./context-strategy";
import { LastCycleSource, TokenUsage } from "./conversation";
import { ToolAuthorization } from "./grants";

/**
 * How the inference loop settled one tool call:
 *
 * - `allow` — the before-tool extensions let the call run.
 * - `block` — an extension blocked it, or threw; `reason` holds why.
 * - `suspend` — the call parked awaiting an approval.
 * - `refused` — the gate limit refused the call's suspend.
 * - `aborted` — an abort stopped the call before it ran.
 * - `rejected` — the approver rejected the parked call.
 * - `expired` — the parked call's approval timed out.
 * - `abandoned` — an abandon of the turn answered the call.
 */
export const toolCallOutcomes = [
  "allow",
  "block",
  "suspend",
  "refused",
  "aborted",
  "rejected",
  "expired",
  "abandoned",
] as const;
export type ToolCallOutcome = (typeof toolCallOutcomes)[number];

/**
 * One decision about one tool call. `approved` is true when an approver
 * approved this run of the call. `authorization` is what the first
 * before-tool extension that supplied one resolved for the call.
 */
export const ToolCallDecision = type({
  callId: "string",
  outcome: type.enumerated(...toolCallOutcomes),
  "reason?": "string",
  approved: "boolean",
  "authorization?": ToolAuthorization,
});
export type ToolCallDecision = typeof ToolCallDecision.infer;

/** One inference call: the source that served it and its token usage. */
export const CycleInference = type({
  source: LastCycleSource,
  usage: TokenUsage,
});
export type CycleInference = typeof CycleInference.infer;

/**
 * The facts the inference loop learned since its previous commit, recorded
 * with the next commit so each fact is stored once. `decisions` is in
 * decision order, and one call can have several entries (suspended, then
 * allowed); the last entry for a call id is its latest outcome. The turns
 * themselves hold the calls' arguments and results.
 */
export const CycleRecord = type({
  decisions: ToolCallDecision.array(),
  inferences: CycleInference.array(),
  transforms: TransformRecord.array(),
});
export type CycleRecord = typeof CycleRecord.infer;

/** A record with no facts, for a commit the inference loop did not make. */
export function emptyCycleRecord(): CycleRecord {
  return { decisions: [], inferences: [], transforms: [] };
}
