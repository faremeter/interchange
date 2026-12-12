import {
  bodyLogForRelays,
  controlParkKindOf,
  findParkedApprovalSnapshot,
  isTerminalRunPhase,
  resumeFromLog,
  type LoadParkedApproval,
  type ReadParkedApprovalOps,
  type RepoStore,
  type RunState,
} from "@intx/workflow";
import type {
  ApprovalSnapshot,
  ControlParkKind,
} from "@intx/types/tool-execution";
import { correlationIdFromSignalName } from "@intx/types/signals";

// An empty log needs its first trigger. A single open input can take mail
// even while another step waits on a gate or timer.
export function mailCanWait(state: RunState): boolean {
  if (state.phase !== "running") return false;
  let waiting = false;
  for (const step of state.steps.values()) {
    if (step.phase === "awaiting-timer") waiting = true;
    if (step.phase !== "awaiting-signal") continue;
    if (
      step.awaitingSignal === undefined ||
      controlParkKindOf(step.awaitingSignal) === "input"
    )
      return false;
    waiting = true;
  }
  return waiting;
}

/**
 * One parked control-plane correlation: the child-supplied half of a
 * suspension registration. `parkKind` discriminates approval parks
 * (which carry a snapshot) from input parks (which do not).
 */
export interface ParkedApprovalCorrelation {
  runId: string;
  correlationId: string;
  parkKind: ControlParkKind;
  snapshot?: ApprovalSnapshot;
}

export interface CollectParkedApprovalCorrelationsOpts {
  topLevelRunId: string;
  runtimeRepoStore: RepoStore;
  loadParkedApproval?: LoadParkedApproval;
  readParkedApprovalOps?: ReadParkedApprovalOps;
}

/**
 * The deployment's top-level run exposes every input and approval, including
 * approvals it relays from a body. Only a relayed snapshot needs a body log.
 */
export async function collectParkedApprovalCorrelations(
  opts: CollectParkedApprovalCorrelationsOpts,
): Promise<ParkedApprovalCorrelation[]> {
  const { topLevelRunId: runId, runtimeRepoStore } = opts;
  const state = resumeFromLog(runId, await runtimeRepoStore.read(runId));
  if (isTerminalRunPhase(state.phase)) return [];

  const bodyEnv = {
    repoStore: runtimeRepoStore,
    clock: () => new Date(),
    ...(opts.readParkedApprovalOps !== undefined
      ? { readParkedApprovalOps: opts.readParkedApprovalOps }
      : {}),
  };
  const out: ParkedApprovalCorrelation[] = [];
  for (const step of state.steps.values()) {
    if (step.phase !== "awaiting-signal") continue;
    const awaited = step.awaitingSignal;
    if (awaited === undefined) continue;
    const correlationId = correlationIdFromSignalName(awaited.name);
    if (correlationId === undefined) continue;
    const parkKind = controlParkKindOf(awaited);
    if (parkKind === "input") {
      out.push({ runId, correlationId, parkKind });
      continue;
    }
    if (opts.loadParkedApproval === undefined) {
      throw new Error(
        `workflow-child parked-correlations: run ${runId} step ${step.stepId} is parked on control-plane correlation ${correlationId}, but no loadParkedApproval binding is wired to recover its snapshot`,
      );
    }
    const snapshot = await findParkedApprovalSnapshot({
      readLog: (id, stepPathPrefix) =>
        bodyLogForRelays(bodyEnv, id, stepPathPrefix),
      load: opts.loadParkedApproval,
      runId,
      stepPathPrefix: [],
      state,
      stepId: step.stepId,
      attempt: step.currentAttempt,
      correlationId,
    });
    if (snapshot === undefined) {
      throw new Error(
        `workflow-child parked-correlations: reduced state shows run ${runId} step ${step.stepId} awaiting control-plane correlation ${correlationId} (attempt ${String(step.currentAttempt)}), but durable storage carries no approval snapshot for it; the run log and the step store disagree`,
      );
    }
    out.push({
      runId,
      correlationId,
      parkKind: "approval",
      snapshot,
    });
  }
  return out;
}
