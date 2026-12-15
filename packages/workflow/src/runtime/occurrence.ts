// Driving one occurrence of a suspendable child body, a loop iteration or an
// onTrigger section, to its end.

import { signalName } from "@intx/types/signals";

import type { BodyFailurePolicy } from "../definition/index";
import {
  commitBuffered,
  type EventDraft,
  flushChain as flush,
  reloadState,
} from "./commit-chain";
import type { SpawnSuspendableChild } from "./env";
import { waitIdle } from "./activity";
import { isHostStopped, rethrowIfHostStopped } from "./errors";
import {
  controlParkKindOf,
  type TerminalRunPhase,
} from "../state-machine/index";
import type { RunContext } from "./run-context";
import {
  type ChildRelay,
  parentSignalAwait,
  type PlannedChildRelay,
  relayName,
} from "./child-relay-plan";
import {
  abandonRelayIfOpen,
  awaitChildPark,
  type ChildDriveResult,
  ChildRelayRetiredError,
  closeFailedChild,
  driveContainerSignalRelay,
  drivePlannedChildRelay,
  emitChildCompleted,
  type SignalRelayAddressing,
  waitChildDetached,
} from "./child-relay";

/**
 * Drive one body occurrence to its terminal status, relaying the parks the
 * body raises through `containerStepId`. The body's outputs live in its own
 * log. The caller supplies the input and owns the failure policy and the
 * re-arm.
 */
export async function driveSuspendableOccurrence(
  run: RunContext,
  containerStepId: string,
  args: {
    childRunId: string;
    bodyRef: string;
    input: unknown;
    // A recovered body's relays, run before its queue is read.
    relays: readonly ChildRelay[];
    spawnSuspendableChild: SpawnSuspendableChild;
    abort: AbortSignal;
    signalRelayAddressing: SignalRelayAddressing;
  },
): Promise<{ terminalStatus: TerminalRunPhase }> {
  const { env, runId, lineage } = run;
  const {
    childRunId,
    bodyRef,
    input,
    relays,
    spawnSuspendableChild,
    abort,
    signalRelayAddressing,
  } = args;

  const before = await reloadState(env, runId);
  if (!before.children.has(childRunId)) {
    const spawned: EventDraft = {
      kind: "ChildSpawned",
      at: env.clock().toISOString(),
      stepId: containerStepId,
      childRunId,
      childDefinitionRef: bodyRef,
    };
    await commitBuffered(env, runId, spawned);
  }
  // A resumed parent log must record the spawn ahead of any child work.
  await flush(env, runId);

  const bodyLog =
    relays.length > 0 ? await env.repoStore.read(childRunId) : undefined;
  const bodyTeardown = new AbortController();
  const child = await spawnSuspendableChild({
    definitionRef: bodyRef,
    childRunId,
    input,
    parentRunId: runId,
    parentStepId: containerStepId,
    signal: AbortSignal.any([abort, bodyTeardown.signal]),
    depth: lineage.depth,
    maxChildSpawnDepth: lineage.maxChildSpawnDepth,
    stepPathPrefix: [...lineage.stepPathPrefix, containerStepId],
    ...(bodyLog !== undefined ? { resumeFromEvents: bodyLog } : {}),
  });
  // A body whose log is gone starts over and surfaces its gates afresh, and
  // the relays below already carry out the first park on each name. A retired
  // relay carries none out, so the approval the body asks for again is relayed
  // afresh, under whichever id it comes back.
  const carriedOut =
    bodyLog?.length === 0
      ? relays.filter((relay) => relay.kind !== "signal-abandon").map(relayName)
      : [];

  let terminalStatus: TerminalRunPhase;
  // A body event a signal-relay drive already pulled with `next()`. The loop
  // consumes it instead of calling `next()` again and dropping it.
  let pending: ChildDriveResult | undefined;

  // A resumed body does not surface the parks already in its log, so each is
  // relayed here, one at a time, before the queue is read.
  let relayedTerminal: TerminalRunPhase | undefined;
  try {
    for (const relay of relays) {
      let driven: ChildDriveResult;
      try {
        driven = await drivePlannedChildRelay(
          run,
          containerStepId,
          child,
          relay,
          abort,
          signalRelayAddressing,
        );
      } catch (cause) {
        if (!(cause instanceof ChildRelayRetiredError)) throw cause;
        // The body left this approval and goes on, so the container does too.
        await abandonRelayIfOpen(run, containerStepId, cause.parkName);
        continue;
      }
      if (driven.kind === "terminal") {
        relayedTerminal = driven.terminalStatus;
        break;
      }
      if (driven.kind !== "held") {
        throw new Error(
          `suspendable body ${childRunId} resume relay returned ${driven.kind}; a held relay does not read the queue`,
        );
      }
    }
  } catch (cause) {
    if (isHostStopped(cause) || env.hostStop?.aborted) {
      await waitChildDetached(child);
      rethrowIfHostStopped(env, cause);
    }
    // The run fails, so the body must not go on working. An abort stops it
    // already, and this close writes no `abortedTeardown`, so a resume under
    // `tolerate` would take the abort for a real failure.
    if (!abort.aborted) {
      await closeFailedChild(run, childRunId, bodyTeardown, child);
    }
    throw cause;
  }

  try {
    for (;;) {
      if (relayedTerminal !== undefined) {
        terminalStatus = relayedTerminal;
        break;
      }
      const bodyEvent =
        pending ?? (await waitIdle((resume) => child.next(resume)));
      pending = undefined;
      if (bodyEvent.kind === "terminal") {
        terminalStatus = bodyEvent.terminalStatus;
        break;
      }
      if (bodyEvent.kind === "held") {
        throw new Error(
          `suspendable body ${childRunId} drive held a park; this drive reads the queue`,
        );
      }
      if (bodyEvent.kind === "park" || bodyEvent.kind === "signal-park") {
        const carried = carriedOut.indexOf(
          bodyEvent.kind === "park"
            ? signalName(bodyEvent.park.correlationId)
            : bodyEvent.name,
        );
        if (carried !== -1) {
          carriedOut.splice(carried, 1);
          continue;
        }
      }
      if (bodyEvent.kind === "park") {
        // Proxy the approval up on the same correlation through this run's
        // own park, so the approver sees the body step's snapshot, and relay
        // the decision back. A body that leaves the approval first, as a
        // timed step does, retires the container's wait.
        try {
          pending = await awaitChildPark(
            run,
            containerStepId,
            child,
            bodyEvent.park.correlationId,
            bodyEvent.park.approvalSnapshot,
            abort,
          );
        } catch (cause) {
          if (!(cause instanceof ChildRelayRetiredError)) throw cause;
          await abandonRelayIfOpen(run, containerStepId, cause.parkName);
        }
        continue;
      }
      // An author `awaitSignal` gate: proxy it up as a signal-relay await on
      // the same name. The drive returns the body's next event, which it
      // pulled in its race.
      pending = await driveContainerSignalRelay(
        run,
        containerStepId,
        child,
        bodyEvent.name,
        signalRelayAddressing,
        abort,
        "next",
        bodyEvent.timeout,
      );
    }
  } catch (cause) {
    if (isHostStopped(cause) || env.hostStop?.aborted) {
      await waitChildDetached(child);
      rethrowIfHostStopped(env, cause);
    }
    throw cause;
  }

  // A body can end under a relay of its approval, or before a crash that
  // leaves the await open with no relay to plan. Left open, the container's
  // next park would read as a re-park of it.
  if (!abort.aborted) {
    const open = parentSignalAwait(
      await reloadState(env, runId),
      containerStepId,
    );
    if (open !== undefined && controlParkKindOf(open) === "approval") {
      await abandonRelayIfOpen(run, containerStepId, open.name);
    }
  }

  // The ChildCompleted stays buffered for the caller's next durable write. A
  // crash that loses it is safe: resume adopts the body from its terminal log
  // and records the same terminal. An abort teardown is flushed at once,
  // because a resume would record it without `abortedTeardown`, and a
  // `tolerate` section would then re-arm instead of ending. A drain can hold
  // back the section's settlement for its full timeout.
  const recorded = await emitChildCompleted(
    run,
    childRunId,
    terminalStatus,
    abort,
  );
  if (recorded?.abortedTeardown === true) {
    await flush(env, runId);
  }

  return { terminalStatus };
}

/**
 * The status of a body run that ends its loop or onTrigger container: a
 * cancelled body, or a failed one that the policy does not tolerate or that
 * an abort of the container tore down. A torn-down body cannot cancel
 * itself, so it settles `failed`, and tolerating it would re-arm a container
 * that is stopping.
 */
export function endingBodyStatus(
  terminalStatus: TerminalRunPhase | undefined,
  policy: BodyFailurePolicy,
  aborted: boolean,
): "failed" | "cancelled" | undefined {
  if (terminalStatus === "cancelled") return terminalStatus;
  if (terminalStatus === "failed" && (policy !== "tolerate" || aborted)) {
    return terminalStatus;
  }
  return undefined;
}

/**
 * Whether a crash-recovered container can be re-attached, judged by the
 * planners the runtime drives. `rejected` is a planner throw, caught so the
 * caller can release the run. `reenter` is a child the drive re-adopts that
 * holds no park.
 */
export type OccurrenceReattach =
  | { readonly kind: "parked"; readonly childRunId?: string }
  | { readonly kind: "reenter"; readonly childRunId: string }
  | { readonly kind: "open" }
  | { readonly kind: "rejected" };

// Retiring a relay the body has left gives the run nothing to wait on.
export function holdsPark(relays: readonly PlannedChildRelay[]): boolean {
  return relays.some((relay) => relay.kind !== "signal-abandon");
}
