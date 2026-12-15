// Live relays between a container and its child run: a signal or approval
// handed down to a park the child holds, and the child's completion.

import { signalName } from "@intx/types/signals";
import type { ApprovalSnapshot } from "@intx/types/tool-execution";

import {
  commitBuffered,
  type EventDraft,
  flushChain as flush,
  reloadState,
} from "./commit-chain";
import type { SuspendableChildHandle, WorkflowRuntimeEnv } from "./env";
import { bridgeAborts } from "./abort-bridge";
import { createIdleWait, waitIdle } from "./activity";
import { rethrowIfHostStopped, throwIfHostStopped } from "./errors";
import type { TerminalRunPhase } from "../state-machine/index";
import type { RunContext } from "./run-context";
import type { ChildRelay } from "./child-relay-plan";
import {
  boundSignalForContainerAwait,
  correlationIdAt,
} from "./signal-binding";
import {
  awaitSignalFor,
  findBoundSignalForAwait,
  parkOnSignal,
  unanswerableParkMessage,
} from "./signal-park";

/** On host stop, wait for the child to detach or end before unwinding. */
export async function waitChildDetached(
  handle: SuspendableChildHandle | undefined,
): Promise<void> {
  if (handle === undefined) return;
  try {
    for (;;) {
      const event = await waitIdle((resume) => handle.next(resume));
      if (event.kind === "terminal") return;
    }
  } catch {
    // Expected once the child detaches on hostStop or settles with an error.
  }
}

/**
 * Whether a relay ends by reading the child's next event, or holds the queue
 * for a caller that drives several relays.
 */
type ChildRelayPull = "next" | "hold";

export type ChildDriveResult =
  | Awaited<ReturnType<SuspendableChildHandle["next"]>>
  | { kind: "held" };

/**
 * How this container addresses a body `awaitSignal` it relays. `"name"`
 * keeps the name FIFO, for a loop that is itself the addressable run.
 * `"correlation"` mints an id on each fresh relay park, so a delivery for one
 * park cannot satisfy the next.
 */
export type SignalRelayAddressing = "name" | "correlation";

/** End a relay with the child's next event, or hold the queue. */
function finishRelayPull(
  child: SuspendableChildHandle,
  pull: ChildRelayPull,
): Promise<ChildDriveResult> {
  if (pull === "hold") return Promise.resolve({ kind: "held" });
  return waitIdle((resume) => child.next(resume));
}

/**
 * Drive one body `signal-relay` await: park the container on the body gate's
 * name, then relay the signal down to the body. `bodyLeg` `"next"` races
 * `child.next()`, for a live loop or onTrigger body driven one event at a
 * time, and never drops a signal. `"park-release"` watches the named park,
 * for a childWorkflow and every resume relay: their body can hold sibling
 * parks, and `next` would take a sibling as this park ending. It hands a
 * waiting signal only to a gate still open; a gate that left gets nothing,
 * and the signal stays paired in the parent log.
 */
export async function driveContainerSignalRelay(
  run: RunContext,
  containerStepId: string,
  child: SuspendableChildHandle,
  name: string,
  addressing: SignalRelayAddressing,
  abort: AbortSignal,
  bodyLeg: "next" | "park-release",
  timeout?: number,
  pull: ChildRelayPull = "next",
): Promise<ChildDriveResult> {
  const { env, runId } = run;
  const state = await reloadState(env, runId);

  // A name-addressed relay must be the only name-addressed awaiter of
  // `name`: its replay is container-scoped, while the reducer pairs in
  // `state.steps` order. A correlated park is addressed by id instead.
  if (addressing === "name") {
    for (const [otherStepId, otherStep] of state.steps) {
      if (
        otherStepId !== containerStepId &&
        otherStep.phase === "awaiting-signal" &&
        otherStep.awaitingSignal?.name === name &&
        otherStep.awaitingSignal.correlationId === undefined
      ) {
        throw new Error(
          `step ${containerStepId} signal-relay: step ${otherStepId} is ` +
            `already awaiting the same signal name ${name}; two steps ` +
            `awaiting the same signal name concurrently is not supported`,
        );
      }
    }
  }

  // Resume of an open park reuses its recorded id and does not come here.
  // The body gate keeps the author name; the id addresses only this relay.
  const correlationId =
    addressing === "correlation" ? env.newId("corr") : undefined;
  const awaited: EventDraft = {
    kind: "SignalAwaited",
    at: env.clock().toISOString(),
    stepId: containerStepId,
    signalName: name,
    parkKind: "signal-relay",
    ...(correlationId !== undefined ? { correlationId } : {}),
    // A parent that resumes before recording its own await reads the
    // deadline here, so a timed gate stays timed.
    ...(timeout !== undefined
      ? {
          timeoutAt: new Date(env.clock().getTime() + timeout).toISOString(),
        }
      : {}),
  };
  // A sibling can write first, so bind the signal at the committed sequence.
  const awaitSeq = (await commitBuffered(env, runId, awaited)).lastSeq;
  await flush(env, runId);
  const afterEmit = await reloadState(env, runId);

  if (afterEmit.steps.get(containerStepId)?.phase === "in-flight") {
    // The emit paired a signal queued before it, so there is nothing to
    // await. The park-release leg checks the child first: the gate may have
    // left the await, and a delivery would then take a path it has left or
    // throw on a stopped child channel.
    const log = await env.repoStore.read(runId);
    const bound = boundSignalForContainerAwait(
      log,
      name,
      containerStepId,
      awaitSeq,
    );
    if (bound === undefined) {
      throw new Error(
        `step ${containerStepId} signal-relay: the emit pre-consumed a ` +
          `queued ${name} signal but no paired SignalReceived is in the log`,
      );
    }
    if (bodyLeg === "park-release") {
      const snapshot = await child.readParkRelease(name);
      if (snapshot.kind !== "open") {
        return closeChildRelayWithoutDelivery(
          run,
          containerStepId,
          child,
          name,
          snapshot,
          pull,
        );
      }
    }
    await child.deliverSignal(name, bound.payload, bound.signalId);
    return finishRelayPull(child, pull);
  }

  // A container that is itself a suspendable child surfaces its relay await
  // to its parent, one layer at a time up to the run that owns the channel;
  // an unset `onSignalPark` means this run owns it. An untimed gate nothing
  // upstream can answer never gets here: a loop or onTrigger body fails it in
  // `parkOnSignalResult`, and a childWorkflow spawn step refuses it first. The
  // notify carries a timed gate's timeout for the next layer. It fires on the
  // fresh drive only; a re-established relay reports `onSignalAwaiter`.
  if (env.onSignalPark !== undefined) {
    env.onSignalPark({
      runId,
      name,
      ...(timeout !== undefined ? { timeout } : {}),
    });
  }

  return raceContainerSignalRelay(
    run,
    containerStepId,
    child,
    name,
    awaitSeq,
    correlationId,
    abort,
    bodyLeg,
    pull,
  );
}

/**
 * Retire the container's relay await on `name` if it is still open, naming
 * its correlation so a reader retires that park and not another. Returns
 * whether it did.
 */
export async function abandonRelayIfOpen(
  run: RunContext,
  containerStepId: string,
  name: string,
): Promise<boolean> {
  const { env, runId } = run;
  const afterRace = await reloadState(env, runId);
  const container = afterRace.steps.get(containerStepId);
  if (
    container?.phase !== "awaiting-signal" ||
    container.awaitingSignal?.name !== name
  ) {
    return false;
  }
  const correlationId = container.awaitingSignal.correlationId;
  const abandoned: EventDraft = {
    kind: "SignalAwaitAbandoned",
    at: env.clock().toISOString(),
    stepId: containerStepId,
    signalName: name,
    ...(correlationId !== undefined ? { correlationId } : {}),
  };
  await commitBuffered(env, runId, abandoned);
  await flush(env, runId);
  return true;
}

/**
 * Settle a relay await the body left before a signal arrived: retire it if
 * still open, or relay the signal it took during the race.
 */
async function settleStaleSignalRelay(
  run: RunContext,
  containerStepId: string,
  child: SuspendableChildHandle,
  name: string,
  awaitSeq: number,
): Promise<void> {
  const { env, runId } = run;
  if (await abandonRelayIfOpen(run, containerStepId, name)) {
    return;
  }
  const log = await env.repoStore.read(runId);
  const bound = boundSignalForContainerAwait(
    log,
    name,
    containerStepId,
    awaitSeq,
  );
  if (bound !== undefined) {
    await child.deliverSignal(name, bound.payload, bound.signalId);
  }
}

/** Commit the signal a relay await took, then hand it down to the child. */
async function relaySignalToChild(
  run: RunContext,
  child: SuspendableChildHandle,
  name: string,
  signal: { payload: unknown; signalId: string; correlationId?: string },
): Promise<void> {
  const { env, runId } = run;
  const received: EventDraft = {
    kind: "SignalReceived",
    at: env.clock().toISOString(),
    signalName: name,
    signalId: signal.signalId,
    payload: signal.payload,
    ...(signal.correlationId !== undefined
      ? { correlationId: signal.correlationId }
      : {}),
  };
  await commitBuffered(env, runId, received);
  await flush(env, runId);
  await child.deliverSignal(name, signal.payload, signal.signalId);
}

type ChildParkSnapshot = Awaited<
  ReturnType<SuspendableChildHandle["readParkRelease"]>
>;

/**
 * End a relay whose child gate is no longer open: retire the parent's await
 * if still open, and deliver nothing. A `SignalReceived` already in the
 * parent log stays; delivering it would take a path the gate has left.
 */
async function closeChildRelayWithoutDelivery(
  run: RunContext,
  containerStepId: string,
  child: SuspendableChildHandle,
  name: string,
  read: Exclude<ChildParkSnapshot, { kind: "open" }>,
  pull: ChildRelayPull,
): Promise<ChildDriveResult> {
  await abandonRelayIfOpen(run, containerStepId, name);
  if (read.kind === "terminal") {
    return { kind: "terminal", terminalStatus: read.terminalStatus };
  }
  return finishRelayPull(child, pull);
}

type ChildParkRelease = Awaited<
  ReturnType<SuspendableChildHandle["waitForParkRelease"]>
>;

/**
 * The park-release leg of a container signal-relay. It watches the named
 * park rather than racing `next`, which could take a sibling park as this
 * one ending. A correlated await takes only a signal for its id. `onWaiting`
 * runs as in `awaitSignalFor`.
 */
async function raceChildSignalRelease(
  run: RunContext,
  containerStepId: string,
  child: SuspendableChildHandle,
  name: string,
  awaitSeq: number,
  correlationId: string | undefined,
  abort: AbortSignal,
  pull: ChildRelayPull,
  onWaiting?: () => void,
): Promise<ChildDriveResult> {
  const { env, runId } = run;
  // A signal already on the channel would resolve the wait at once. If the
  // gate has moved on, do not start it, so that signal stays queued.
  const before = await child.readParkRelease(name);
  if (before.kind !== "open") {
    return closeChildRelayWithoutDelivery(
      run,
      containerStepId,
      child,
      name,
      before,
      pull,
    );
  }
  throwIfHostStopped(env);
  const raceAbort = new AbortController();
  const detachRaceAbort = bridgeAborts([abort, env.hostStop], () => {
    raceAbort.abort();
  });
  const idle = createIdleWait();
  const onSignal = idle.waker();
  const onRelease = idle.waker();
  const signalWait = env.signalChannel
    .awaitNext(name, onSignal, raceAbort.signal, correlationId)
    .then((r) => ({ tag: "signal" as const, r }));
  const releaseWait = child
    .waitForParkRelease(name, raceAbort.signal, onRelease)
    .then((rel) => ({ tag: "release" as const, rel }));
  // An abort during the read below rejects both waits before anything else
  // handles them.
  void signalWait.catch(() => undefined);
  void releaseWait.catch(() => undefined);
  // A signal committed before `awaitNext` is only in the log. Both waits are
  // started, so nothing during this read is missed. A logged signal is
  // already committed: relay it to a gate that is still open, without a
  // second `SignalReceived`.
  let logged: { payload: unknown; signalId: string } | undefined;
  try {
    if (correlationId === undefined) {
      logged = await findBoundSignalForAwait(run, containerStepId, name);
    } else {
      const log = await env.repoStore.read(runId);
      throwIfHostStopped(env);
      logged = boundSignalForContainerAwait(
        log,
        name,
        containerStepId,
        awaitSeq,
      );
    }
  } catch (cause) {
    raceAbort.abort();
    detachRaceAbort();
    await signalWait.catch(() => undefined);
    await releaseWait.catch(() => undefined);
    rethrowIfHostStopped(env, cause);
    throw cause;
  }
  if (logged !== undefined) {
    // Stop the watch before the delivery. The child's own SignalReceived
    // would otherwise look like the gate timing out.
    raceAbort.abort();
    detachRaceAbort();
    await signalWait.catch(() => undefined);
    await releaseWait.catch(() => undefined);
    const again = await child.readParkRelease(name);
    if (again.kind !== "open") {
      return closeChildRelayWithoutDelivery(
        run,
        containerStepId,
        child,
        name,
        again,
        pull,
      );
    }
    await child.deliverSignal(name, logged.payload, logged.signalId);
    return finishRelayPull(child, pull);
  }
  let outcome:
    | { tag: "signal"; r: { payload: unknown; signalId: string } }
    | { tag: "release"; rel: ChildParkRelease };
  onWaiting?.();
  try {
    outcome = await idle.wait(Promise.race([signalWait, releaseWait]), [
      onSignal,
      onRelease,
    ]);
  } catch (cause) {
    raceAbort.abort();
    await signalWait.catch(() => undefined);
    await releaseWait.catch(() => undefined);
    rethrowIfHostStopped(env, cause);
    throw cause;
  } finally {
    detachRaceAbort();
  }

  if (outcome.tag === "signal") {
    // Stop the watch before the delivery, or the child's own SignalReceived
    // looks like the gate timing out. Re-read first: the gate can leave the
    // await after the channel took the signal.
    raceAbort.abort();
    await releaseWait.catch(() => undefined);
    const again = await child.readParkRelease(name);
    if (again.kind !== "open") {
      return closeChildRelayWithoutDelivery(
        run,
        containerStepId,
        child,
        name,
        again,
        pull,
      );
    }
    await relaySignalToChild(run, child, name, {
      payload: outcome.r.payload,
      signalId: outcome.r.signalId,
      ...(correlationId !== undefined ? { correlationId } : {}),
    });
    return finishRelayPull(child, pull);
  }

  raceAbort.abort();
  await signalWait.catch(() => undefined);
  // The gate left the await. A signal the host already paired into the
  // parent log is not relayed: it would take a path the gate has left, and a
  // settled child channel throws on delivery.
  return closeChildRelayWithoutDelivery(
    run,
    containerStepId,
    child,
    name,
    outcome.rel,
    pull,
  );
}

/**
 * Race the container's durable relay await at `awaitSeq` against the body
 * leg and abort, then relay the signal or retire the await. On the `"next"`
 * leg it returns the body's next event.
 */
async function raceContainerSignalRelay(
  run: RunContext,
  containerStepId: string,
  child: SuspendableChildHandle,
  name: string,
  awaitSeq: number,
  correlationId: string | undefined,
  abort: AbortSignal,
  bodyLeg: "next" | "park-release",
  pull: ChildRelayPull = "next",
): Promise<ChildDriveResult> {
  const { env } = run;
  if (bodyLeg === "park-release") {
    return raceChildSignalRelease(
      run,
      containerStepId,
      child,
      name,
      awaitSeq,
      correlationId,
      abort,
      pull,
    );
  }
  if (pull === "hold") {
    throw new Error(
      `step ${containerStepId} signal-relay on ${name} cannot hold the queue on the next leg`,
    );
  }
  // Only the signal wait takes the abort: `next()` returns a terminal once
  // the body is cancelled.
  throwIfHostStopped(env);
  const raceAbort = new AbortController();
  const detachRaceAbort = bridgeAborts([abort, env.hostStop], () => {
    raceAbort.abort();
  });
  const idle = createIdleWait();
  const onNext = idle.waker();
  const race = { idle, waker: onNext };
  const waited =
    correlationId === undefined
      ? awaitSignalFor(run, containerStepId, name, raceAbort.signal, {
          race,
        })
      : awaitSignalFor(run, containerStepId, name, raceAbort.signal, {
          correlationId,
          race,
        });
  const pSignal = waited.then((r) => ({ tag: "signal" as const, r }));
  const pNext = child.next(onNext).then((ev) => ({ tag: "next" as const, ev }));
  let outcome:
    | {
        tag: "signal";
        r: { payload: unknown; signalId: string; correlationId?: string };
      }
    | { tag: "next"; ev: Awaited<ReturnType<SuspendableChildHandle["next"]>> };
  try {
    outcome = await Promise.race([pSignal, pNext]);
  } catch (cause) {
    // The signal wait rejected on abort. Settle `next()` so it does not leak.
    raceAbort.abort();
    await pSignal.catch(() => undefined);
    await pNext.catch(() => undefined);
    rethrowIfHostStopped(env, cause);
    throw cause;
  } finally {
    detachRaceAbort();
  }

  if (outcome.tag === "signal") {
    // Commit the SignalReceived so it is recorded even when the channel did
    // not write it. A host delivery already in the log is not appended again.
    await relaySignalToChild(run, child, name, outcome.r);
    return (await idle.wait(pNext, [onNext])).ev;
  }

  // The body moved on before the signal arrived: its gate timed out, so the
  // relay await is stale.
  raceAbort.abort();
  await pSignal.catch(() => undefined);
  await settleStaleSignalRelay(run, containerStepId, child, name, awaitSeq);
  return outcome.ev;
}

/**
 * Close a child whose drive threw while it was still parked: abort it, drain
 * `next` to its terminal, and record `ChildCompleted` with that status, or
 * `failed` when none arrived. A child the parent log already closed is left.
 */
export async function closeFailedChild(
  run: RunContext,
  childRunId: string,
  childAbort: AbortController,
  handle: SuspendableChildHandle | undefined,
): Promise<void> {
  if (!childAbort.signal.aborted) childAbort.abort();
  let drained: TerminalRunPhase | undefined;
  if (handle !== undefined) {
    try {
      for (;;) {
        const event = await waitIdle((resume) => handle.next(resume));
        if (event.kind === "terminal") {
          drained = event.terminalStatus;
          break;
        }
      }
    } catch {
      // The child did not settle. The parent record still has to close.
    }
  }
  await emitChildCompleted(run, childRunId, drained ?? "failed", undefined);
}

/**
 * Buffer `ChildCompleted` for a child the parent log has not closed yet, and
 * return what it recorded, or `undefined` when the log already closed the
 * child. With `teardown`, a `failed` child of a container that is aborting
 * is recorded as an abort teardown: an in-process body cannot cancel
 * itself, so it settles `failed` when the container aborts, and a resume
 * reads this record to end the container rather than re-arm it.
 */
export async function emitChildCompleted(
  run: RunContext,
  childRunId: string,
  terminalStatus: TerminalRunPhase,
  teardown: AbortSignal | undefined,
): Promise<{ abortedTeardown: boolean } | undefined> {
  const { env, runId } = run;
  const state = await reloadState(env, runId);
  if (state.children.get(childRunId)?.terminalStatus !== undefined) {
    return undefined;
  }
  const abortedTeardown =
    terminalStatus === "failed" && teardown?.aborted === true;
  const completed: EventDraft = {
    kind: "ChildCompleted",
    at: env.clock().toISOString(),
    childRunId,
    terminalStatus,
    ...(abortedTeardown ? { abortedTeardown: true } : {}),
  };
  await commitBuffered(env, runId, completed);
  return { abortedTeardown };
}

/**
 * Park the parent on a relay of a child's approval, raced against the named
 * park leaving the child. A sibling park stays queued: `next` would take it
 * as this park ending, and the spawn step can await only one signal. A child
 * that ends first returns its terminal. A release while the child still runs
 * throws `ChildRelayRetiredError`, since parking the next signal on a step
 * still awaiting this one would wait on the old name. A failure of the park
 * itself is not a body event, so `next` is not started: the failure path's
 * later `next` takes the one wake slot.
 */
export async function awaitChildPark(
  run: RunContext,
  stepId: string,
  handle: SuspendableChildHandle,
  correlationId: string,
  approvalSnapshot: ApprovalSnapshot | undefined,
  abort: AbortSignal,
  pull: ChildRelayPull = "next",
  handDown: "at-once" | "after-rearm" = "at-once",
): Promise<ChildDriveResult> {
  const { env, runId: parentRunId } = run;
  const name = signalName(correlationId);
  const before = await handle.readParkRelease(name);
  if (before.kind === "terminal") {
    return { kind: "terminal", terminalStatus: before.terminalStatus };
  }
  if (before.kind === "released") {
    throw new ChildRelayRetiredError(stepId, name);
  }
  throwIfHostStopped(env);
  const parkAbort = new AbortController();
  const watchAbort = new AbortController();
  const detachAbort = bridgeAborts([abort, env.hostStop], () => {
    parkAbort.abort();
    watchAbort.abort();
  });
  const parkRearm = await reloadState(env, parentRunId);
  const idle = createIdleWait();
  const onRelease = idle.waker();
  const decision = parkOnSignal(
    run,
    {
      stepId,
      signalName: name,
      parkKind: "approval",
      ...(approvalSnapshot !== undefined ? { approvalSnapshot } : {}),
      race: { idle, waker: onRelease },
    },
    parkRearm,
    parkAbort.signal,
  );
  const release = handle.waitForParkRelease(name, watchAbort.signal, onRelease);
  let outcome:
    | { tag: "decision"; payload: unknown }
    | { tag: "release"; rel: ChildParkRelease };
  try {
    outcome = await Promise.race([
      decision.then((payload) => ({ tag: "decision" as const, payload })),
      release.then((rel) => ({ tag: "release" as const, rel })),
    ]);
  } catch (cause) {
    parkAbort.abort();
    watchAbort.abort();
    await decision.catch(() => undefined);
    await release.catch(() => undefined);
    rethrowIfHostStopped(env, cause);
    throw cause;
  } finally {
    detachAbort();
  }
  if (outcome.tag === "release") {
    parkAbort.abort();
    await decision.catch(() => undefined);
    if (outcome.rel.kind === "terminal") {
      return {
        kind: "terminal",
        terminalStatus: outcome.rel.terminalStatus,
      };
    }
    throw new ChildRelayRetiredError(stepId, name);
  }
  // Stop the watch before resume. The child's own receipt would otherwise
  // look like the park ending without a decision. Re-read before resume:
  // a decision already waiting can win the race after the gate has left
  // the await.
  watchAbort.abort();
  await release.catch(() => undefined);
  const again = await handle.readParkRelease(name);
  if (again.kind === "terminal") {
    return { kind: "terminal", terminalStatus: again.terminalStatus };
  }
  if (again.kind === "released") {
    throw new ChildRelayRetiredError(stepId, name);
  }
  // A body still resuming acts on a park it read before this decision lands,
  // so the decision waits until the body waits on it again.
  const whenAwaiter = handle.whenSignalAwaiter;
  if (handDown === "after-rearm" && whenAwaiter !== undefined) {
    const rearm = await awaitChildRearm(env, handle, name, whenAwaiter, abort);
    if (rearm.kind === "terminal") {
      return { kind: "terminal", terminalStatus: rearm.terminalStatus };
    }
    if (rearm.kind === "released") {
      throw new ChildRelayRetiredError(stepId, name);
    }
  }
  await handle.resume(correlationId, outcome.payload);
  return finishRelayPull(handle, pull);
}

/** A control-plane relay whose park ended while the child run went on. */
export class ChildRelayRetiredError extends Error {
  constructor(
    stepId: string,
    readonly parkName: string,
  ) {
    super(
      `step ${stepId} approval relay on ${parkName} ended while the child ` +
        `run was still going; a control-plane relay cannot be retired`,
    );
    this.name = "ChildRelayRetiredError";
  }
}

/**
 * Wait until the body's park on `name` waits again, so what this container
 * took before a restart goes down to a live wait. A park that ends instead,
 * as a nested relay's does when its gate timed out, returns that read.
 */
async function awaitChildRearm(
  env: Pick<WorkflowRuntimeEnv, "hostStop">,
  handle: SuspendableChildHandle,
  name: string,
  whenAwaiter: NonNullable<SuspendableChildHandle["whenSignalAwaiter"]>,
  abort: AbortSignal,
): Promise<{ kind: "rearmed" } | ChildParkRelease> {
  throwIfHostStopped(env);
  const watchAbort = new AbortController();
  const detachWatchAbort = bridgeAborts([abort, env.hostStop], () => {
    watchAbort.abort();
  });
  const idle = createIdleWait();
  const onRearm = idle.waker();
  const onRelease = idle.waker();
  const released = handle.waitForParkRelease(
    name,
    watchAbort.signal,
    onRelease,
  );
  // The awaiter rejects once the body ends, and the watch then reads how.
  const rearmed = whenAwaiter(name, onRearm).then(
    () => ({ kind: "rearmed" as const }),
    () => released,
  );
  try {
    return await idle.wait(Promise.race([rearmed, released]), [
      onRearm,
      onRelease,
    ]);
  } catch (cause) {
    rethrowIfHostStopped(env, cause);
    throw cause;
  } finally {
    detachWatchAbort();
    watchAbort.abort();
    await released.catch(() => undefined);
    // The awaiter takes no abort. It settles when the park waits again or
    // the body ends.
    void rearmed.catch(() => undefined);
  }
}

/**
 * How a planned relay ends when the child no longer waits on `name`: with the
 * child's terminal, or held when the child left the park and goes on. With
 * `rearm`, an open park first goes through `awaitChildRearm`.
 */
async function childParkClosed(
  env: Pick<WorkflowRuntimeEnv, "hostStop">,
  handle: SuspendableChildHandle,
  name: string,
  abort: AbortSignal,
  opts: { rearm: boolean },
): Promise<ChildDriveResult | undefined> {
  let read: ChildParkSnapshot | { kind: "rearmed" } =
    await handle.readParkRelease(name);
  const whenAwaiter = handle.whenSignalAwaiter;
  if (read.kind === "open" && opts.rearm && whenAwaiter !== undefined) {
    read = await awaitChildRearm(env, handle, name, whenAwaiter, abort);
  }
  if (read.kind === "terminal") {
    return { kind: "terminal", terminalStatus: read.terminalStatus };
  }
  if (read.kind === "released") return { kind: "held" };
  return undefined;
}

/** Drive one relay planned for a resumed container's child. */
export async function drivePlannedChildRelay(
  run: RunContext,
  stepId: string,
  handle: SuspendableChildHandle,
  relay: ChildRelay,
  abort: AbortSignal,
  addressing: SignalRelayAddressing,
): Promise<ChildDriveResult> {
  const { env, runId: parentRunId } = run;
  switch (relay.kind) {
    case "signal-abandon": {
      await abandonRelayIfOpen(run, stepId, relay.name);
      return { kind: "held" };
    }
    case "signal-reestablish": {
      const relayLog = await env.repoStore.read(parentRunId);
      // This run's own parent can hold a signal for this relay that it hands
      // down only once the relay waits again, as it would for a re-parked gate.
      return raceChildSignalRelease(
        run,
        stepId,
        handle,
        relay.name,
        relay.awaitSeq,
        correlationIdAt(relayLog, relay.awaitSeq),
        abort,
        "hold",
        () => {
          env.onSignalAwaiter?.({ runId: parentRunId, name: relay.name });
        },
      );
    }
    case "signal-deliver": {
      const closed = await childParkClosed(env, handle, relay.name, abort, {
        rearm: true,
      });
      if (closed !== undefined) return closed;
      await handle.deliverSignal(relay.name, relay.payload, relay.signalId);
      return { kind: "held" };
    }
    case "signal-fresh": {
      if (relay.timeout === undefined && !env.hasUpstreamSignalResolver) {
        throw new Error(unanswerableParkMessage(stepId, relay.name));
      }
      const closed = await childParkClosed(env, handle, relay.name, abort, {
        rearm: false,
      });
      if (closed !== undefined) return closed;
      return driveContainerSignalRelay(
        run,
        stepId,
        handle,
        relay.name,
        addressing,
        abort,
        "park-release",
        relay.timeout,
        "hold",
      );
    }
    case "control-reestablish":
      return awaitChildPark(
        run,
        stepId,
        handle,
        relay.correlationId,
        undefined,
        abort,
        "hold",
        "after-rearm",
      );
    case "control-deliver": {
      const name = signalName(relay.correlationId);
      const closed = await childParkClosed(env, handle, name, abort, {
        rearm: true,
      });
      if (closed !== undefined) return closed;
      await handle.resume(relay.correlationId, relay.decision);
      return { kind: "held" };
    }
    case "approval-fresh": {
      const name = signalName(relay.correlationId);
      const closed = await childParkClosed(env, handle, name, abort, {
        rearm: false,
      });
      if (closed !== undefined) return closed;
      return awaitChildPark(
        run,
        stepId,
        handle,
        relay.correlationId,
        relay.approvalSnapshot,
        abort,
        "hold",
        "after-rearm",
      );
    }
    default: {
      const unexpected: never = relay;
      throw new Error(`unexpected child relay ${String(unexpected)}`);
    }
  }
}
