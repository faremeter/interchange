// Enumerate a child's currently-parked approval correlations from durable
// state, so the child can answer a supervisor `parked-correlations.request`.
//
// Enumeration keys on REDUCED step state, never on raw `SignalAwaited` log
// events. `parkOnSignal` commits `SignalAwaited` to the durable log before it
// checks for the approval snapshot, so a snapshot-less correlated suspend (a
// director `caps.suspend`, an unwired authz gate) leaves a control-plane
// `SignalAwaited` in the log yet reduces to `phase === "failed"` -- never
// `awaiting-signal`, and never a hub row. Filtering on the reduced
// `awaiting-signal` phase therefore surfaces only the parks that carry a
// durable snapshot by construction; a snapshot-less enumerated step is a
// disagreement between the log and the step store, which this module surfaces
// loudly rather than dropping.
//
// A relay is the exception to "the snapshot is on this step". A loop or
// `childWorkflow` parks the container on the body's correlation, and the
// snapshot stays in the body's step store. The container's own store has
// none. Enumeration follows the spawned child that is still awaiting that
// correlation, including a child that relays it onward. It reads a body's log
// as the container's resume plan does, so a park the body stored but has not
// logged yet is found too.

import type {
  RepoId,
  RepoStore as SubstrateRepoStore,
} from "@intx/hub-sessions/substrate";
import {
  bodyLogForRelays,
  controlParkKindOf,
  findParkedApprovalSnapshot,
  type LoadParkedApproval,
  type ReadParkedApprovalOps,
  type RepoStore as RuntimeRepoStore,
  type RunState,
} from "@intx/workflow";
import type {
  ApprovalSnapshot,
  ControlParkKind,
} from "@intx/types/tool-execution";
import { correlationIdFromSignalName } from "@intx/types/signals";

import { discoverInFlightRuns } from "./self-discovery";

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
  substrate: SubstrateRepoStore;
  repoId: RepoId;
  runtimeRepoStore: RuntimeRepoStore;
  loadParkedApproval?: LoadParkedApproval;
  readParkedApprovalOps?: ReadParkedApprovalOps;
}

/**
 * Enumerate every in-flight run's reduced state and return one entry per step
 * parked on a control-plane approval channel. Throws when a park is found but
 * no `loadParkedApproval` binding is wired to recover its snapshot, or when
 * the binding returns no snapshot for an enumerated park -- both are
 * disagreements between the reduced state and the durable store that must not
 * silently drop a correlation the hub is waiting to register.
 */
export async function collectParkedApprovalCorrelations(
  opts: CollectParkedApprovalCorrelationsOpts,
): Promise<ParkedApprovalCorrelation[]> {
  const discovered = await discoverInFlightRuns({
    substrate: opts.substrate,
    repoId: opts.repoId,
    runtimeRepoStore: opts.runtimeRepoStore,
  });
  const bodyEnv = {
    repoStore: opts.runtimeRepoStore,
    clock: () => new Date(),
    ...(opts.readParkedApprovalOps !== undefined
      ? { readParkedApprovalOps: opts.readParkedApprovalOps }
      : {}),
  };
  const out: ParkedApprovalCorrelation[] = [];
  for (const run of discovered) {
    for (const step of run.resumedState.steps.values()) {
      if (step.phase !== "awaiting-signal") continue;
      const awaited = step.awaitingSignal;
      if (awaited === undefined) continue;
      const correlationId = correlationIdFromSignalName(awaited.name);
      if (correlationId === undefined) continue;
      // An `"input"` park (an onTrigger section awaiting its next event) reduces to
      // the same `awaiting-signal` on a reserved channel as an approval, but it
      // carries NO snapshot and is never hub-registered -- the run's owner
      // delivers the input directly. Skip it: enumerating it would call
      // loadParkedApproval, get no snapshot, and throw below, taking the whole
      // deployment's approval re-registration down on every reconnect.
      // `controlParkKindOf` is the single point that reads a reserved-channel
      // park's kind; an absent kind is a legacy approval, not an input park.
      const parkKind = controlParkKindOf(awaited);
      if (parkKind === "input") {
        out.push({
          runId: run.runId,
          correlationId,
          parkKind: "input",
        });
        continue;
      }
      if (opts.loadParkedApproval === undefined) {
        throw new Error(
          `workflow-child parked-correlations: run ${run.runId} step ${step.stepId} is parked on control-plane correlation ${correlationId}, but no loadParkedApproval binding is wired to recover its snapshot`,
        );
      }
      // Self-discovery returns top-level runs only, so each run's step path
      // prefix is empty. The walk extends it down to a body that holds the
      // park.
      const snapshot = await findParkedApprovalSnapshot({
        readLog: (id, stepPathPrefix) =>
          bodyLogForRelays(bodyEnv, id, stepPathPrefix),
        load: opts.loadParkedApproval,
        runId: run.runId,
        stepPathPrefix: [],
        state: run.resumedState,
        stepId: step.stepId,
        attempt: step.currentAttempt,
        correlationId,
      });
      if (snapshot === undefined) {
        throw new Error(
          `workflow-child parked-correlations: reduced state shows run ${run.runId} step ${step.stepId} awaiting control-plane correlation ${correlationId} (attempt ${String(step.currentAttempt)}), but durable storage carries no approval snapshot for it; the run log and the step store disagree`,
        );
      }
      out.push({
        runId: run.runId,
        correlationId,
        parkKind: "approval",
        snapshot,
      });
    }
  }
  return out;
}
