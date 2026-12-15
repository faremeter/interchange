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
 * Drive one occurrence's suspendable-child body to terminal: commit
 * `ChildSpawned`, spawn the body, re-link a crash-recovered park, proxy each of
 * the body's parks up on THIS run's own park machinery over `containerStepId`
 * (approval -> `parkOnSignal`/`resume`; author `awaitSignal` -> signal-relay),
 * then buffer `ChildCompleted` for the caller's next durable write (an abort
 * teardown's `ChildCompleted` is flushed at once). Returns
 * only the terminal status; a body's step outputs live in the child log, so a
 * caller that needs them hydrates them from there and this seam stays free of
 * occurrence-divergent concerns.
 *
 * The drive is agnostic to where an occurrence's input comes from: `input` is
 * supplied by the caller, and everything occurrence-divergent stays there too --
 * the terminal-is-final vs tolerate policy and the re-arm that produces the next
 * occurrence's input. `runOnTrigger` is the caller, one occurrence per trigger
 * event. `containerStepId` is both the proxy-park step and the child's
 * `parentStepId`; a caller that proxy-parks on a step other than the child's
 * parent would need a second knob.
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
  // Flush the spawn record durable before the child runs so a resumed
  // parent log records the spawn ahead of any child-side work.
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
  // `pending` carries a body event already pulled by a signal-relay drive
  // below (its `next()` raced the signal), so the loop consumes it rather
  // than calling `next()` a second time and dropping it.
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
        // A body step parked on an approval. Proxy it up on the SAME
        // correlation via THIS run's own park machinery, so the whole
        // deployment-runId approval path (registerSuspension/hub/deliver) is
        // reused unchanged and the approver sees the body step's real
        // snapshot; then relay the granted decision back into the child so the
        // body continues. A body that leaves the approval first, as a timed
        // step does, retires the container's wait so it can relay the next.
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
      // A body step parked on an author `awaitSignal` gate. Proxy it up as a
      // signal-relay await on THIS container run over the SAME author name and
      // relay the resolved signal back into the body. The drive returns the
      // body's next event (its `next()` was consumed in the race), so continue
      // the loop with it.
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

  // A body can end under a relay of its approval, also before a crash that
  // leaves the await open with no relay to plan. Left open, the await would make
  // the container's next park read as a re-park of it, and no `SignalAwaited`
  // would name what the container then waits on.
  if (!abort.aborted) {
    const open = parentSignalAwait(
      await reloadState(env, runId),
      containerStepId,
    );
    if (open !== undefined && controlParkKindOf(open) === "approval") {
      await abandonRelayIfOpen(run, containerStepId, open.name);
    }
  }

  // The ChildCompleted stays buffered for the caller's next durable write;
  // an onTrigger section's re-arm park carries it in the same commit. Lost
  // to a crash, it is recovered: resume adopts the body again from its
  // terminal log, without running it a second time, and records the same
  // terminal. An abort teardown is the exception and is flushed at once.
  // Its record cannot be recovered that way: the resume's abort is not
  // aborted, so the new record would lack `abortedTeardown`, and a
  // `tolerate` section would re-arm rather than end. A drain can hold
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
 * Whether a crash-recovered container can be re-attached, judged by the same
 * planners the runtime drives. `rejected` is a planner throw (caught here so
 * a caller can release instead of letting it escape). `reenter` is a child
 * the forward drive re-adopts that is not itself a park.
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
