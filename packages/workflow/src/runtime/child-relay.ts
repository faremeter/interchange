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

type ChildRelayPull = "next" | "hold";

export type ChildDriveResult =
  | Awaited<ReturnType<SuspendableChildHandle["next"]>>
  | { kind: "held" };

/**
 * How this container addresses a body `awaitSignal` it relays.
 * `"name"` keeps the name FIFO (a loop that is itself the addressable
 * run). `"correlation"` mints an id on each fresh relay park so a
 * delivery for one park cannot satisfy the next.
 */
export type SignalRelayAddressing = "name" | "correlation";

/**
 * Drive one body `signal-relay` await: proxy the body's author `awaitSignal`
 * gate up as a signal-relay await on the container over the SAME name, then
 * relay the resolved signal back into the body. Returns the body's next
 * event for the caller's loop to continue with.
 *
 * `bodyLeg` chooses how "the body moved on" is observed. `"next"` races
 * `child.next()` and is the leg of a live loop or onTrigger body: it is driven
 * one step at a time, so the next event is this gate moving on.
 * `"park-release"` is the leg of a childWorkflow and of every resume relay,
 * where the body can hold sibling parks at the same time, and `next` would
 * take a sibling off the queue and treat it as this park ending. That leg
 * watches the named park leave the await instead, and only then reads the
 * queue.
 *
 * BUFFER-FIFO (operator ruling): a signal is RELAYED, never dropped, on the
 * `"next"` leg. Emitting the container's `SignalAwaited` runs the reducer's
 * FIFO pairing:
 *   (a) the emit pre-consumes a signal queued before it (container reduces to
 *       in-flight) -- bind it from the log's pairing and relay, no await; or
 *   (b) the container is left awaiting -- race the signal's arrival against the
 *       body leg and against abort. Signal-first relays it directly; body-first
 *       retires the now-stale relay await (`SignalAwaitAbandoned`) unless a
 *       signal landed and was consumed during the race, in which case it is
 *       relayed idempotently. An untimed body gate has a single exit -- the
 *       signal always wins -- so this is byte-identical in shape to the
 *       approval proxy.
 *
 * The `"park-release"` leg reads the child park before it accepts a signal
 * that is already waiting. A gate that has moved on is not given that
 * signal. The parent's relay await is abandoned when it is still open, and
 * the signal already paired into the parent log is left there. A gate that
 * is still open takes that paired signal. The event is already committed,
 * so the relay does not append it again.
 */
function finishRelayPull(
  child: SuspendableChildHandle,
  pull: ChildRelayPull,
): Promise<ChildDriveResult> {
  if (pull === "hold") return Promise.resolve({ kind: "held" });
  return waitIdle((resume) => child.next(resume));
}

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

  // Name mode still assumes this container is the sole name-addressed
  // awaiter of `name`: the name replay is container-scoped, while the
  // reducer consumes by `state.steps` insertion order. A correlated park
  // is not on that queue. Correlation mode addresses by id, so another
  // step waiting on the same author name is not a conflict.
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

  // A fresh correlated park mints once. Resume of a park that is still
  // open reuses the id already on that SignalAwaited and does not call
  // this path. The body gate stays the author name; the id is only the
  // address on this container's relay.
  const correlationId =
    addressing === "correlation" ? env.newId("corr") : undefined;
  const awaited: EventDraft = {
    kind: "SignalAwaited",
    at: env.clock().toISOString(),
    stepId: containerStepId,
    signalName: name,
    parkKind: "signal-relay",
    ...(correlationId !== undefined ? { correlationId } : {}),
    // The deadline is part of the relay await. A parent that resumes before
    // it has recorded its own await reads this field and keeps a timed gate
    // timed. An untimed relay omits it.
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
    // (a) PRE-CONSUME: the emit consumed a signal queued before it. Bind it
    // from the log's FIFO pairing and relay -- the body's gate is already
    // satisfiable, so there is nothing to await. The park-release leg
    // checks the child first: `next` can still be holding this park after
    // the gate left the await, and delivering then takes the signal path
    // or throws once the child channel has stopped.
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

  // (b) The container is awaiting. If THIS container is itself a suspendable
  // child (its env carries an `onSignalPark` sink), surface the relay await up
  // to its parent so the parent relays a delivery down into this container's
  // owned channel -- the same way the body's leaf gate surfaced up to here.
  // Nesting composes: a loop inside a loop, an onTrigger section, or a
  // `childWorkflow` proxies the park one layer at a time until it reaches the
  // addressable run. An unset sink means this run owns that outermost channel.
  // A loop or onTrigger body inherits this run's flag, so its untimed gate
  // fails in `parkOnSignalResult` before it is surfaced. A `childWorkflow`
  // forces the child's flag true. The spawn step refuses an untimed relay
  // before calling this drive when this run's own flag is false, and this
  // run writes no suspension for that relay. A timed gate still reaches
  // this drive, and its timer can win the race, so the notify below carries
  // that timeout for the next layer. A parked `childWorkflow` survives a
  // process restart. Resume re-enters this drive for a park the parent never
  // recorded, on the park-release leg. A relay the parent already recorded
  // is raced from that record and does not emit a second `SignalAwaited`.
  // Fired on the fresh drive only, after the durable relay await above. Each
  // level re-establishes from its own durable await, so a re-established
  // relay reports `onSignalAwaiter` instead of a second park.
  if (env.onSignalPark !== undefined) {
    env.onSignalPark({
      runId,
      name,
      ...(timeout !== undefined ? { timeout } : {}),
    });
  }

  // Race the signal's arrival against the body advancing on its own.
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
 * The container's relay await is stale: the body left the park, or the child
 * run ended, before the signal arrived. Retire it when it is still open,
 * naming its correlation so a reader retires that park and not another.
 * A signal that landed and was consumed during the race is relayed
 * idempotently instead, and the await is not abandoned.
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
 * The named child gate is no longer open. Retire the parent's relay await
 * when it is still open, and do not deliver. A `SignalReceived` already in
 * the parent log stays there: unwriting it is not this layer's job, and
 * delivering it would take a path the gate has left.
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
 * Watched arm of a container signal-relay, for a container whose body can
 * hold sibling parks: a childWorkflow, and any container on resume. Racing
 * `next` would consume a sibling and retire this relay while the body gate is
 * still parked. Watch the named park instead. A sibling does not resolve the
 * watch. The queue is read only after this park has a decision, has left the
 * await, or the body run has ended. A correlated await takes only a signal
 * for its id. `onWaiting` runs as in `awaitSignalFor`: once both waits exist
 * and the log holds no signal for this await.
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
  // A signal already on the channel resolves before the watch's first
  // read. Snapshot first, and do not start the wait when the gate has
  // already moved on, so that signal stays queued instead of being recorded
  // as relayed.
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
  // The channel tails from the moment `awaitNext` is called, so a signal
  // committed before that wait is only in the log. Both waits are already
  // started: a signal or a release during this read is still observed, and
  // a signal that arrived earlier is taken here. That event is already
  // committed. Relay it while the child gate is open, and do not append a
  // second `SignalReceived`. A gate that has left the park is not given it.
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
    // Stop the watch before the delivery. The child's own SignalReceived
    // would otherwise look like the gate timing out. Re-read before the
    // commit: the gate can leave the await in the window after a snapshot
    // that said it was open, and the channel has already taken the signal.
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
  // The watch won, so this gate has left the await. A host delivery can
  // already have paired `SignalReceived` into the parent log while
  // `awaitNext` is still pending. Relaying that signal takes the path
  // the gate has left, and a settled child channel throws on delivery.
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
 * The awaiting arm of a container signal-relay: the container's
 * `SignalAwaited(name, "signal-relay")` at `awaitSeq` is durable and the body
 * is parked on `name`; race the signal's live arrival against the body
 * leg and against abort, then relay or retire. The fresh drive
 * ({@link driveContainerSignalRelay}, which just emitted the await) enters
 * here. A `signal-reestablish` relay on resume, whose re-spawned body re-parks
 * on `name` silently, re-drives its durable await on the park-release leg
 * directly, without a re-emit. `"next"` is the live loop and onTrigger leg and
 * returns the body's next event. `"park-release"` is the leg of every resume
 * relay and of a live childWorkflow.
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
  // `awaitNext` rejects on `raceAbort`; `next()` returns a terminal when the
  // body is cancelled, so abort is threaded through the awaitNext leg.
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
    // awaitNext rejected: the outer abort fired (the run is tearing down).
    // Drain the still-pending next() so it does not leak, then propagate.
    raceAbort.abort();
    await pSignal.catch(() => undefined);
    await pNext.catch(() => undefined);
    rethrowIfHostStopped(env, cause);
    throw cause;
  } finally {
    detachRaceAbort();
  }

  if (outcome.tag === "signal") {
    // The awaited signal arrived live. Commit its SignalReceived so a
    // channel that did not write the blob still records it. A host
    // delivery already in the log is not appended again. Then relay it
    // into the body and take the body's next event.
    await relaySignalToChild(run, child, name, outcome.r);
    return (await idle.wait(pNext, [onNext])).ev;
  }

  // The body produced its next event before the signal arrived: its gate timed
  // out and it moved on, so the container's relay await is stale. Stop the
  // outstanding awaitNext, then disambiguate whether a signal landed and was
  // consumed during the race.
  raceAbort.abort();
  await pSignal.catch(() => undefined);
  await settleStaleSignalRelay(run, containerStepId, child, name, awaitSeq);
  return outcome.ev;
}

/**
 * Close a child whose drive threw while the child was still parked.
 * Abort the controller passed into the spawner, then drain `next` until
 * the child reports a terminal or the drain itself throws. Commit
 * `ChildCompleted` from that terminal, or `failed` when none arrived.
 * A child the parent log already closed is left as it is.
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
 * Park the parent on a relay of a child's approval and race that wait against
 * the named park leaving the child. A sibling park stays queued. `next` would
 * treat it as this park ending, and the spawn step can await only one signal. A
 * child that ends while the parent is parked wins the race, and the caller
 * continues from that terminal without reading the queue. A release while the
 * child run is still going throws `ChildRelayRetiredError`, since parking the
 * next signal on a step that is still awaiting this one would wait on the old
 * name. It fails a spawn step; a loop or onTrigger drive retires the approval.
 * A failure of the park itself (nothing upstream can answer it) is not a body
 * event. `next` is not started on that path: the child is still parked, and the
 * failure path's later `next` takes the one wake slot.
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
 * Wait until the body's park on `name` waits again, so a signal or decision
 * this container took before the restart can go down. The park can instead
 * end without waiting again, as a nested relay does when its gate timed out
 * meanwhile; that read is returned and nothing goes down, as for a park
 * already gone before the wait.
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
