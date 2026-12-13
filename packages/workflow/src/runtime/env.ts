// Workflow runtime environment contract.
//
// `WorkflowRuntimeEnv` is the surface the single runtime body
// consumes. `runLocal` and any future child-process entry point
// satisfy this contract; the runtime body switches on env keys, not
// on which process it is running in. The body must not reference
// any `isChildProcess`-shaped discriminator -- an explicit
// source-level test in `run.test.ts` asserts the discipline.

import type { AgentDefinition, BaseEnv, DirectorRegistry } from "@intx/agent";
import type {
  CredentialCapability,
  HostCredentialCapability,
  MailSigner,
  StepPlace,
} from "@intx/types";
import type {
  ApprovalSnapshot,
  ControlParkKind,
} from "@intx/types/tool-execution";
import type { PerCallInferenceOptions } from "@intx/types/inference-config";

import type {
  AuthorizeContext,
  WorkflowAuthorizeFn,
} from "../authorize-context";
import type { Primitive } from "../definition/index";
import type { TerminalRunPhase, WorkflowEvent } from "../state-machine/index";
import type { DrainController } from "./drain";

/**
 * Read/append/tail event log per run. The append-only invariant is
 * the state machine's responsibility; the repo store is the durable
 * substrate the runtime writes to, reads from on resume, and tails
 * from when awaiting an externally-committed event (the event-sourced
 * `waitForTimer` shape).
 */
export interface RepoStore {
  /**
   * Return every committed event in seq order. `afterSeq` is a hint: the
   * store may leave out the events whose seq is at or below it, so a
   * caller that already holds them does not pay to read them again. A
   * store can ignore the hint and return every event. `afterSeq` must
   * name an event the log holds; a store that uses the hint rejects one
   * that does not, because the caller's copy no longer matches the log.
   */
  read(runId: string, afterSeq?: number): Promise<readonly WorkflowEvent[]>;
  /** Append one event; rejects if seq is non-monotonic. */
  append(runId: string, event: WorkflowEvent): Promise<void>;
  /**
   * Append a contiguous run of events in a SINGLE durable commit. The
   * events must carry strictly-monotonic, gap-free seqs continuing the
   * run's prior tip (the first event's seq is `priorLastSeq + 1`).
   * Equivalent in effect to calling `append` once per event, but the
   * durable substrate writes all `events/<seq>.json` blobs under one
   * tree-rewrite + ref-advance instead of one per event. An empty
   * `events` array is a no-op (no commit).
   *
   * This is the batch seam the runtime's commit-chain flushes through
   * at a segment boundary (suspension or completion): the per-event
   * in-memory state-machine validation is unchanged; only the durable
   * write is coalesced.
   */
  appendBatch(runId: string, events: readonly WorkflowEvent[]): Promise<void>;
  /**
   * Append a contiguous run of events, as `appendBatch` does, together
   * with a change to a step's state, in ONE durable commit: either the
   * events and the state change land, or neither does. The step state
   * may belong to another run of the repo than `runId`. `delta.compute`
   * runs against the parent tree of the commit, after the store has
   * checked the events' seqs, and may throw to abort the commit. Its
   * puts and deletes must lie under `delta.changedPathPrefixes`, and
   * each prefix must lie under some run's `runs/<runId>/steps/`. An
   * empty `events` array is an error: a step-state change always lands
   * with the event that records it. A store that holds no step state
   * rejects every call.
   */
  appendBatchWithStepState(
    runId: string,
    events: readonly WorkflowEvent[],
    delta: StepStateDelta,
  ): Promise<void>;
  /**
   * Tail the run's event log. Returns an async iterator yielding one
   * `{ seq, event }` entry per committed `WorkflowEvent` on the run's
   * ref, in commit order. `seq` is the workflow-event `seq` (the
   * field the state machine assigns), not a substrate-level commit
   * counter.
   *
   * Cancellation: when `opts.signal` aborts, the iterator ends
   * cleanly (no throw from the consumer's `for await`).
   *
   * Replay vs live:
   *   - `from: { seq: number }` enumerates every prior event whose
   *     `seq` is >= the supplied number, then transitions to live
   *     mode and continues with newly-committed events.
   *   - `from: "head"` records the run's last seq at subscribe time
   *     and emits only events committed strictly after.
   *
   * Backpressure: events are buffered in userspace bounded by
   * `bufferLimit` (default 1024). On overrun the iterator throws.
   * Silent drop would corrupt the workflow-runtime's view of the
   * world; consumers that cannot keep up are expected to abort.
   *
   * Production wraps the substrate's `subscribeKind` typed helper
   * under the hood; runLocal serves events from the in-memory log.
   * The runtime body's contract is the same shape across both.
   *
   * Delivery count: in a process that answers quiet checks, a store
   * counts committed input it holds for a subscriber with
   * `beginDelivery`. A replay read counts from the moment it starts
   * until the consumer comes back after the last replayed event, and a
   * live commit counts from the moment the store has it until the
   * consumer comes back for the next one. A wait on the live tail with
   * nothing committed does not count. A store counts for every
   * subscriber, including ones that are not runs, such as a test that
   * watches a log: counting too much only delays quiet, while counting
   * too little lets the process stop while a run is about to act. The
   * store below this one may own the live count, as the substrate store
   * does in a workflow child. runLocal answers no quiet check and does
   * not count.
   */
  subscribe(
    runId: string,
    opts: SubscribeOpts,
  ): AsyncIterableIterator<{ seq: number; event: WorkflowEvent }>;
}

/**
 * Reads of the parent tree of a commit, by object id. `listDirOids`
 * lists the children of a repo-relative directory, and returns no
 * entries for a path the tree does not hold.
 */
export type StepStatePriorReads = {
  readBlobByOid: (oid: string) => Promise<Uint8Array>;
  listDirOids: (path: string) => Promise<{ name: string; oid: string }[]>;
};

/**
 * A change to a step's state that commits with workflow events.
 * `changedPathPrefixes` names the directories the change touches, each
 * repo-relative with a trailing slash. `compute` returns the files to
 * put, keyed by repo-relative path, and the paths to delete (a path
 * ending in `/` deletes that directory); it can throw to abort the
 * commit.
 */
export type StepStateDelta = {
  readonly changedPathPrefixes: readonly string[];
  readonly compute: (prior: StepStatePriorReads) => Promise<{
    puts: Record<string, string | Uint8Array>;
    deletes: readonly string[];
  }>;
};

export interface SubscribeOpts {
  signal: AbortSignal;
  from: "head" | { seq: number };
  bufferLimit?: number;
}

/**
 * Durable timer scheduler.
 *
 * Event-sourced shape: callers commit `TimerSet` against the run's
 * log themselves; `scheduleIn` registers wall-clock intent against
 * the scheduler so that at `fireAt` the scheduler commits
 * `TimerFired{timerId}` to the run's log. The single-writer-on-
 * `TimerFired` invariant lives here: the production scheduler is
 * the only thing that commits `TimerFired` to the log. Callers
 * await the commit by tailing `repoStore.subscribe`.
 *
 * The returned disposer cancels the pending `TimerFired` commit
 * (the in-process race between the awaiting consumer settling on a
 * sibling event -- a signal arrival under `awaitSignal` -- and the
 * timer's deadline). On dispose the scheduler discards the queued
 * callback; no `TimerFired` lands. The production scheduler honours
 * the dispose by removing the queue entry; restart recovery never
 * re-arms a disposed entry because the run's log already carries a
 * sibling terminal event for that step by the time the runtime
 * settled.
 */
export interface Scheduler {
  scheduleIn(runId: string, timerId: string, fireAt: Date): () => void;
}

/**
 * FIFO single-consumer signal channel. Pre-await delivery is queued
 * under the signal name; an awaiter consumes the next queued signal
 * for its name on subscription.
 *
 * The shape is in-process callback-based (`deliver` / `awaitNext`).
 * The production channel tails the run's log from the moment
 * `awaitNext` is called, so it never sees a signal committed before
 * that; the runtime reads such a signal from the log after starting
 * the wait.
 */
export interface SignalChannel {
  /**
   * Inject a signal. The state machine handles dedup by `signalId`.
   * `correlationId`, when present, addresses one correlated park. A
   * name-only delivery leaves that park waiting.
   */
  deliver(
    name: string,
    payload: unknown,
    signalId?: string,
    correlationId?: string,
  ): Promise<void>;
  /**
   * Wait for the next signal of the given name. When `correlationId`
   * is set, only a delivery of that id resolves; a name-only delivery
   * stays queued for a name wait. When it is omitted, only a name-only
   * delivery resolves. Resolves with the payload and the assigned
   * `signalId`. Rejects on `signal.abort()` if `signal` is supplied.
   * Must see every signal delivered after the call, since the runtime
   * only checks the log for ones delivered before it. A channel whose
   * process answers a quiet check calls `onWake` before it settles the
   * wait, while whatever woke it still counts as delivery.
   */
  awaitNext(
    name: string,
    onWake: () => void,
    signal?: AbortSignal,
    correlationId?: string,
  ): Promise<{ payload: unknown; signalId: string; correlationId?: string }>;
}

/**
 * Per-call hook that determines the step's `AgentResult`. The runtime
 * delegates the actual reactor invocation to this callback so the same
 * runtime body works against a real agent (production) or a stub
 * (tests). The callback's contract: invoke the agent's send-and-respond
 * loop with the materialized input, and return the captured
 * `AgentResult`. Any thrown error propagates as `StepFailed`. An invoker
 * whose agent ran but whose host could not commit the turn or close the agent
 * throws `StepOutcomeCommitError`, which lands with retries exhausted and is
 * never retried or routed within its run, since the step's work already
 * happened. A parent run handles the failed child run like any other.
 *
 * The callback receives the per-step `AuthorizeContext` so it can
 * build an `env.authorize` closure that delegates to the runtime's
 * workflow-typed `WorkflowAuthorizeFn` with the context already
 * embedded.
 */
export type StepInvoker = (
  input: StepInvokeRequest,
) => Promise<StepInvokeResult>;

export interface StepInvokeRequest {
  agent: AgentDefinition<BaseEnv>;
  /** The materialized input the runtime resolved from the step's `input` selector. */
  input: unknown;
  /**
   * Per-call inference options resolved from the step's `inference`
   * selector. Applies to this invocation's send alone. Absent means the
   * agent's defaults.
   */
  inference?: PerCallInferenceOptions;
  /**
   * The step's `replyByMail` option, resolved: `false` when the step does
   * not set it. The invoker sends the step's final text as mail only when
   * this is `true` and the turn answers mail.
   */
  replyByMail: boolean;
  /** Workflow-runtime context for every authz call inside the step. */
  authzContext: AuthorizeContext;
  /**
   * The step's place in its deployment's run tree. It is the same each time
   * the same step runs: on a retry, on a resume, and when a loop or an
   * onTrigger section runs its body again.
   */
  place: StepPlace;
  /** Cancelled when the step is being torn down (timeout, cancellation). */
  signal: AbortSignal;
  /**
   * Present only on a resume re-invocation of a step that previously
   * suspended on an approval. The invoker delivers a body stamped with
   * `correlationId` so the reactor correlates it with the rehydrated gate.
   * Absent on the first invocation, where the invoker drives a plain
   * `agent.send`.
   */
  resume?: { correlationId: string; decision: unknown };
}

/**
 * The outcome of a single `invokeStep`. A step either produces its `output`
 * (the agent replied) or suspends on a tool/authz gate, handing back the
 * `correlationId` the runtime parks the step on until the correlated decision
 * is delivered. The suspend carries an explicit `kind: "approval"`
 * discriminant and a REQUIRED snapshot (the sidecar->hub co-write treats it
 * as mandatory), so a snapshot-less approval is unrepresentable here rather
 * than resting on the runtime guard alone.
 *
 * An invoker can ONLY suspend as an approval: a step runs one turn per
 * invocation, and the workflow decides when it runs again.
 */
export type StepInvokeResult =
  | { output: unknown }
  | {
      suspend: {
        correlationId: string;
        kind: "approval";
        approvalSnapshot: ApprovalSnapshot;
      };
    };

/**
 * Per-action deterministic effect handler invocation, the effect analog
 * of `StepInvoker`. The runtime hands the handler ref, materialized
 * input, declared effect capabilities, authz context, and abort signal
 * across the boundary; the host resolves the ref to a handler function,
 * runs it with a capability- and ledger-checked `EffectContext` built
 * from `env.authorize` and `env.effects`, and returns the output. No
 * inference runs. The runtime never resolves the handler ref itself,
 * mirroring how it never reads `agent.toolFactories`.
 */
export type ActionInvoker = (
  input: ActionInvokeRequest,
) => Promise<ActionInvokeResult>;

export interface ActionInvokeRequest {
  /** Ref the host resolves to a deterministic effect handler. */
  handler: string;
  /** The materialized input the runtime resolved from the action's `input` selector. */
  input: unknown;
  /** Capabilities the action declared it may exercise (its `effect.requires`). */
  requires: readonly string[];
  /** Credential handles the action declared (its `credentials`). */
  credentials: readonly string[];
  /** Workflow-runtime context for every authz call inside the handler. */
  authzContext: AuthorizeContext;
  /** Cancelled when the action is being torn down (timeout, cancellation). */
  signal: AbortSignal;
}

export interface ActionInvokeResult {
  output: unknown;
}

/**
 * Per-effect record of the outputs an action's `perform` calls returned,
 * keyed on the run, the step, the `effectId` and the action's input. A
 * `perform` with a recorded key returns the recorded output and does not
 * run its effect, so a handler that performs the same effect twice in one
 * call runs it once.
 *
 * It is separate from the run event log: a record does not enter the
 * run-log commit chain or trigger a segment flush.
 *
 * The ledger is not what stops an effect from repeating across a crash; the
 * `ActionPrimitive` doc comment states that rule, its premise and its
 * exceptions. While the premise holds, no resume needs a record written
 * before the crash, so an in-memory ledger is enough. A ledger that fsyncs
 * its records would only narrow the host-crash exception, because an effect
 * that ran before its record still repeats. A re-drive from a trimmed or
 * dropped log with one ledger shared across it is the case where a resume
 * hits a record written before the crash; tests use it to pin the ledger-hit
 * path.
 */
export interface EffectLedger {
  /** Return the recorded output for a key, or `undefined` on a miss. */
  lookup(effectKey: string): Promise<{ output: unknown } | undefined>;
  /** Record an effect's output under its key. */
  record(effectKey: string, output: unknown): Promise<void>;
}

/**
 * Capability- and ledger-checked handle passed to an action handler.
 * Every external effect the handler performs must run through `perform`
 * so it is (a) authorized against the operator-approved effect floor and
 * (b) deduplicated by the effect ledger (see `EffectLedger`). `perform`
 * refuses any `capability` not in the action's declared `requires` set,
 * calls `env.authorize` before the effect, and on a ledger hit returns
 * the recorded result without running `run`.
 *
 * `perform` passes `run` a {@link PerformScope} that carries the handler's
 * credentials, so every authenticated call that `run` awaits is gated by the
 * effect grant and recorded in the ledger. A call that `run` starts and does
 * not await can finish after the record, so its result is not recorded. On a
 * ledger hit `run` does not run, so it resolves no credential.
 */
export interface EffectContext {
  perform(opts: {
    effectId: string;
    capability: string;
    run: (scope: PerformScope) => Promise<unknown>;
  }): Promise<unknown>;
}

/**
 * What `perform` gives one `run`. The scope opens when `run` starts and closes
 * when `run` settles. After it closes, `credentials.resolve` rejects and every
 * handle the scope returned refuses use. Each `perform` call has its own scope.
 *
 * `credentials` is the handler's consumer-scoped credentials capability. Its
 * consumer is `action:<handler>`, so the scope of the bindings is per handler,
 * not per step. It resolves a handle bound to that consumer to an
 * origin-pinned mediated credential, and fails closed for any other handle.
 */
export interface PerformScope {
  readonly credentials: CredentialCapability;
  /**
   * Composes conversation messages signed with the deployment's mail key,
   * for the handler to post to the hub itself. It sends nothing. It closes
   * with the scope: each compose stamps a fresh Message-ID, so it belongs in
   * the same recorded unit as the post that uses it.
   */
  readonly mailSigner: MailSigner;
}

/**
 * Builds the credentials capability for one action invocation. The action
 * invoker calls it before the handler runs and disposes the capability when
 * the handler settles. Each `perform` scope over it closes earlier, when its
 * `run` settles. A factory that throws fails the action before any
 * effect. The factory owns the consumer identity, the declared-versus-bound
 * check, and the authorization gate.
 */
export type ActionCredentialsFactory = (req: {
  readonly handler: string;
  readonly credentials: readonly string[];
  readonly authzContext: AuthorizeContext;
}) => HostCredentialCapability;

/**
 * Blob substrate. The default-threshold (1 MiB) spill is implemented
 * by `recordOutput`; consumers receive the same shape (`{ ref }`)
 * regardless of whether the value spilled to a blob or inlined.
 */
export interface BlobSubstrate {
  /** Returns a `ref` an event log can carry; either inline or a blob URI. */
  recordOutput(
    stepId: string,
    attempt: number,
    value: unknown,
  ): Promise<{ ref: string }>;
  /** Resolve a previously-recorded ref back to its value. */
  resolveRef(ref: string): Promise<unknown>;
  /**
   * `true` for substrates whose storage does not survive instance
   * turnover (the in-memory `runLocal` substrate). The runtime's
   * resume path uses this to emit a targeted error when a seed log
   * references blob: refs against a fresh ephemeral substrate --
   * resume requires the substrate that recorded the refs, and an
   * empty ephemeral substrate cannot serve them.
   */
  readonly ephemeral: boolean;
}

/**
 * Spawn callback for `childWorkflow`. The parent runtime allocates the
 * `childRunId` and commits `ChildSpawned` *before* invoking the
 * callback so the parent's audit log records the spawn before any
 * work begins on the child side. The callback resolves `definitionRef`
 * -- the internal ref the deploy step assigned when it lifted the authored
 * inline child -- to a concrete `WorkflowDefinition` using whatever in-memory
 * lookup the runtime supplies (a lifted-body map in `runLocal`, the parent's
 * re-evaluated closure map in production), constructs the child run against
 * the supplied id, and returns a live handle. `runChildWorkflow` drives that
 * handle across the child's parks and relays each one onto the parent run.
 * The child run stays unaddressable. A parked child survives a process
 * restart: the caller passes `resumeFromEvents` from the child log and the
 * parent reestablishes the relay. The spawn step defaults to `"wait"`, so
 * the drain signal does not abort it, whether the child is parked or still
 * mid-step. An explicit `"cancel"` still aborts the child through
 * `localAbort`.
 *
 * The runtime body does not carry a definition lookup of its own.
 */
export type SpawnChildWorkflow = (input: {
  definitionRef: string;
  childRunId: string;
  input: unknown;
  parentRunId: string;
  parentStepId: string;
  signal: AbortSignal;
  /**
   * The child run's depth in the spawn chain (one deeper than the parent).
   * The runtime checks it against `maxChildSpawnDepth` before this callback
   * is invoked; the spawner threads it into the child run so the child's own
   * spawns keep counting. See `child-depth.ts`.
   */
  depth: number;
  /** The tree-wide spawn-depth ceiling, threaded to the child run. */
  maxChildSpawnDepth: number;
  /**
   * The child run's step path prefix: the parent run's prefix plus the
   * `childWorkflow` step id. The spawner threads it into the child run so the
   * child's steps know their place in the run tree. See `StepPlace`.
   */
  stepPathPrefix: readonly string[];
  /**
   * Re-adopt a child that was mid-flight when the process crashed. Drive
   * `runtimeRun` from this durable log instead of `input`. Omit the field
   * when the child log is empty: an empty array is a resume with no
   * payload, and a child that died after `ChildSpawned` and before its own
   * `RunStarted` must start from `input`. A re-park does not re-fire
   * `onPark` or `onSignalPark`.
   */
  resumeFromEvents?: readonly WorkflowEvent[];
}) => Promise<SuspendableChildHandle>;

/**
 * An approval park surfaced from a suspendable child body: the reserved
 * correlation the child parked on and the approver-facing snapshot, so the
 * parent (runOnTrigger) can proxy the approval up its OWN run's park
 * machinery on the same correlation. An input park is not an approval, and
 * every handle rejects it.
 */
export type SuspendableChildPark = {
  correlationId: string;
  approvalSnapshot?: ApprovalSnapshot;
};

/**
 * How a suspendable child body run settled, as its handle's teardown sees it.
 * `terminal`: the run's `complete` resolved, so its terminal event is in the
 * log. `uncommitted`: `complete` rejected, for example on a repo write
 * failure, and the log has no terminal. Recovery drives such a run again from
 * its durable prefix, so the teardown must keep what that recovery reads.
 */
export type SuspendableChildSettlement =
  | { kind: "terminal"; terminalStatus: "completed" | "failed" | "cancelled" }
  | { kind: "uncommitted" };

/**
 * A live handle to a running suspendable child body. `next` resolves each
 * time the child parks on an approval (the caller proxies it up and, once
 * granted, calls `resume`), parks on an author `awaitSignal` gate (surfaced as
 * `signal-park` so the caller proxies it up as a signal-relay await and
 * `deliverSignal`s the resolved signal back), or reaches a terminal. `resume`
 * delivers the granted decision to the child's reserved correlation channel;
 * `deliverSignal` delivers a signal on the body's own author-chosen name.
 * Both unblock the body's awaiter so it continues.
 *
 * `next` returns whatever was queued, including a sibling park, and it does
 * not notice that the gate has since moved on. A caller that relays one
 * signal at a time reads `readParkRelease` before it accepts a signal that
 * is already waiting, and uses `waitForParkRelease` to learn that the open
 * park ended without consuming a sibling.
 *
 * Each wait takes an `onWake`, called before the wait settles while
 * whatever settles it still counts as work, so a caller that waits idle
 * counts again first.
 */
export type SuspendableChildHandle = {
  next(
    onWake: () => void,
  ): Promise<
    | { kind: "park"; park: SuspendableChildPark }
    | { kind: "signal-park"; name: string; timeout?: number }
    | { kind: "terminal"; terminalStatus: "completed" | "failed" | "cancelled" }
  >;
  resume(correlationId: string, decision: unknown): Promise<void>;
  /**
   * Deliver a signal on the body's author-chosen name (a non-reserved
   * `awaitSignal` gate the body parked on), carrying the ORIGINAL `signalId`
   * so the body's run-lifetime dedup makes a redelivered relay idempotent.
   * Distinct from `resume`, which targets a reserved correlation channel.
   */
  deliverSignal(
    name: string,
    payload: unknown,
    signalId: string,
  ): Promise<void>;
  /**
   * One read of the child log. `open` means a step is still
   * `awaiting-signal` on `name`, or that await has not been recorded yet.
   * `released` means the await was recorded and no step is awaiting that
   * name. A signal already waiting on the caller must not be relayed once
   * the read is `released` or `terminal`: `next` can still return the park
   * event after the gate has moved on.
   */
  readParkRelease(name: string): Promise<
    | { kind: "open" }
    | { kind: "released" }
    | {
        kind: "terminal";
        terminalStatus: "completed" | "failed" | "cancelled";
      }
  >;
  /**
   * Resolve when no step in the child run is `awaiting-signal` on `name`,
   * or the child run has reached a terminal. A sibling park does not
   * resolve it and is left queued for a later `next`. Abort rejects.
   *
   * A caller that can have several parks live at once watches this instead
   * of `next`: a childWorkflow, and a loop iteration or onTrigger body on
   * resume, where the parks already in the body's log are relayed one at a
   * time. A loop iteration or onTrigger body relaying an approval watches it
   * too, to retire the approval when the body leaves it.
   */
  waitForParkRelease(
    name: string,
    abort: AbortSignal,
    onWake: () => void,
  ): Promise<
    | { kind: "released" }
    | {
        kind: "terminal";
        terminalStatus: "completed" | "failed" | "cancelled";
      }
  >;
  /**
   * Resolves once a re-park of `name` has entered `awaitNext`. A caller
   * that already holds the decision delivers after this, so a channel
   * that tails from head sees the blob. Rejects if the child settles
   * before the gate re-arms.
   *
   * Present on the live suspendable handle. A terminal handle has no
   * channel and omits it.
   */
  whenSignalAwaiter?(name: string, onWake: () => void): Promise<void>;
};

/**
 * Spawn a body sub-DAG as a child run that may suspend. `spawnChild` is the
 * `childWorkflow` seam and returns the same handle shape. This callback is
 * the loop and `onTrigger` seam. The caller drives the handle: approval parks
 * and author-signal parks surface via `handle.next()`, the caller proxies
 * them up its own run, and `resume` relays a granted decision back into the
 * child. The handle this seam builds rejects an input park. onTrigger runs
 * every event's body through this seam, so a body step's approval is
 * serviced without the body child ever needing to reach a terminal to
 * unblock the parent.
 *
 * `resumeFromEvents` re-adopts a body child that was mid-flight when the
 * process crashed: the seam drives `runtimeRun` from the supplied durable log
 * instead of a fresh `triggerPayload`, so a body step that was parked on an
 * approval re-parks on its reserved channel. A re-park does NOT re-fire
 * `onPark` (the park is already durable), so the caller does not observe the
 * in-flight park via `next()` on resume; it relays the eventual grant via
 * `resume` on the correlation it recovered from its own log, and `next()`
 * resumes surfacing the body's subsequent parks and terminal as normal.
 */
export type SpawnSuspendableChild = (input: {
  definitionRef: string;
  childRunId: string;
  input: unknown;
  parentRunId: string;
  parentStepId: string;
  signal: AbortSignal;
  /**
   * The depth this body run executes AT -- the container step's OWN depth,
   * passed through UNCHANGED. A suspendable body (an onTrigger section or a
   * loop iteration) is inlined rework, not a `childWorkflow` spawn, so it does
   * not consume a depth rung; only a `childWorkflow` inside the body increments
   * (to this depth + 1) via `runChildWorkflow`. Threading it keeps the
   * tree-wide ceiling counting a grandchild from the top-level run rather than
   * resetting at the body boundary. See `child-depth.ts`.
   */
  depth: number;
  /** The tree-wide spawn-depth ceiling, threaded into the body run. */
  maxChildSpawnDepth: number;
  /**
   * The body run's step path prefix: the container run's prefix plus the
   * container step id (the loop or the onTrigger section). Every occurrence
   * of the same container gets the same prefix, so a body step has the same
   * place each time the container runs its body. See `StepPlace`.
   */
  stepPathPrefix: readonly string[];
  resumeFromEvents?: readonly WorkflowEvent[];
}) => Promise<SuspendableChildHandle>;

/**
 * A loop's `while` predicate or `carry` transform. Deliberately receives
 * only data -- the just-completed iteration's resolved output and the
 * current carry state -- and NO effect context, authorize, or signal.
 * These functions run in the runtime body on every forward pass and
 * every resume, so they must be pure and side-effect free; the type has
 * no effect parameter so an effectful function is not even expressible.
 * `while` coerces its result to a boolean (continue while truthy);
 * `carry` returns the next iteration's input.
 */
export type LoopFn = (childOutput: unknown, carryState: unknown) => unknown;

/**
 * Resolve a loop's `while`/`carry` string ref to a pure `LoopFn`,
 * mirroring how `directors` and action handlers resolve string refs.
 */
export type LoopFnRegistry = (ref: string) => LoopFn;

/**
 * A control-plane suspension the runtime body notifies the host of when a
 * step parks on a reserved `signalName(correlationId)` channel. Distinct
 * from the `awaitNext` signal-channel park: it carries the correlation the
 * eventual resolver routes a decision back on, so the host can register the
 * suspension out-of-band (the sidecar co-writes a routing + approval row at
 * the hub). A plain `awaitSignal` gate parked on an author-chosen name does
 * NOT produce one -- only the reserved control-plane channel does.
 */
export type WorkflowPark = {
  runId: string;
  correlationId: string;
  parkKind: ControlParkKind;
  /**
   * Approver-facing snapshot of the parked tool call, forwarded from the
   * reactor so the host can register it alongside the correlation. Required on
   * every approval park: the runtime throws at the emit site rather than fire a
   * snapshot-less one, because the sidecar->hub co-write treats the snapshot as
   * mandatory (the register frame requires it and the approval columns are NOT
   * NULL). A resume-from-park does not re-fire the notify.
   *
   * Absent for input parks, which carry no snapshot.
   */
  approvalSnapshot?: ApprovalSnapshot;
};

/**
 * The notify a suspendable child body fires when a step parks on an author
 * `awaitSignal` gate -- a NON-reserved, author-chosen `name` (not a reserved
 * `signalName(correlationId)` control channel). Distinct from {@link
 * WorkflowPark}: an author gate carries no correlation and no snapshot, so the
 * host cannot register it at the hub. The suspendable-child seam surfaces it up
 * to `runOnTrigger`, which proxies the body's await as a signal-relay await on
 * its own run and relays the resolved signal back down. A host that is not a
 * suspendable-child body (the container run, runLocal) leaves `onSignalPark`
 * unset, so an author gate outside a section body parks with no notify exactly
 * as before.
 */
export type WorkflowSignalPark = {
  runId: string;
  name: string;
  /**
   * Set when the gate carries a timeout. Absent means the gate is untimed
   * and needs a delivery from upstream. A parent tells the two apart from
   * this field: its own timer can still resolve a timed gate.
   */
  timeout?: number;
};

/**
 * The minimal durable record of a control-plane approval suspension the resume
 * classifier needs to recover a step that crashed mid-park -- one whose
 * `StepStarted` flushed but whose `SignalAwaited` did not. The reactor commits
 * its pending operation to durable storage before the park flush, so this
 * record survives the crash even when the workflow log does not carry the
 * `SignalAwaited`. Deliberately narrow: the runtime reconstructs the missing
 * `SignalAwaited` from the correlationId (and optional timeout) alone and must
 * not learn the reactor's pending-operation internals (`gateId`,
 * `suspendedCall`), which stay the host's concern. A relay that needs the
 * snapshot reads it through `LoadParkedApproval`.
 */
export type ParkedApprovalOp = {
  correlationId: string;
  /**
   * Absolute deadline in epoch milliseconds, as the reactor's pending operation
   * stores it. Absent for the indefinite-hold approval parks that are the norm.
   * The runtime converts it to the ISO string a `SignalAwaited` carries.
   */
  timeoutAtMs?: number;
};

/**
 * Read-only recovery hook the resume classifier consults: enumerate the durable
 * pending approval operations a step left behind, keyed by
 * `{ runId, stepId, attempt }`. `place` is the step's place in the run tree,
 * as its `StepInvokeRequest` carried it. See
 * `WorkflowRuntimeEnv.readParkedApprovalOps`.
 */
export type ReadParkedApprovalOps = (args: {
  runId: string;
  stepId: string;
  attempt: number;
  place: StepPlace;
}) => Promise<ParkedApprovalOp[]>;

/**
 * Read the approval snapshot a parked step stored with its pending operation.
 * See `WorkflowRuntimeEnv.loadParkedApproval`.
 */
export type LoadParkedApproval = (args: {
  runId: string;
  stepId: string;
  attempt: number;
  place: StepPlace;
  correlationId: string;
}) => Promise<ApprovalSnapshot | undefined>;

/**
 * Recovery hook the resume classifier awaits before it commits the
 * `SignalAwaited` of a park it recovered through `ReadParkedApprovalOps`: make
 * the step state behind the park durable wherever the run log is, so a host
 * that later resumes the run from the log finds the pending operation the
 * park names. See `WorkflowRuntimeEnv.persistRecoveredPark`.
 */
export type PersistRecoveredPark = (args: {
  runId: string;
  stepId: string;
  attempt: number;
  place: StepPlace;
  correlationId: string;
}) => Promise<void>;

/**
 * The runtime body's full env surface. The two implementations
 * (`runLocal` and the production child-process entry point) construct
 * differently-flavoured concrete values for each field but the body
 * sees only this interface.
 */
export interface WorkflowRuntimeEnv {
  repoStore: RepoStore;
  scheduler: Scheduler;
  signalChannel: SignalChannel;
  blobs: BlobSubstrate;
  directors: DirectorRegistry;
  /** Workflow-level authorize used by every step's per-call closure. */
  authorize: WorkflowAuthorizeFn;
  /** Per-step reactor invocation. Production wires this through to `createAgent`. */
  invokeStep: StepInvoker;
  /**
   * Per-action deterministic effect handler invocation. Optional: a host
   * that does not wire it does not support `action` primitives, and
   * `runAction` fails loudly if a workflow uses one. runLocal always
   * wires it.
   */
  invokeAction?: ActionInvoker;
  /**
   * Effect ledger for action effects (see `EffectLedger`). On the env
   * only so the host's `invokeAction` can build its `EffectContext`
   * against it; the runtime body never calls it directly (same as
   * `authorize`). Optional for the same reason as `invokeAction`.
   */
  effects?: EffectLedger;
  /** Spawn callback for `childWorkflow`. */
  spawnChild: SpawnChildWorkflow;
  /**
   * Spawn callback for an onTrigger section's per-event body: a child run
   * driven across approval parks via a live handle (see
   * {@link SpawnSuspendableChild}). Optional: a host that does not wire it
   * does not support onTrigger sections, and `runOnTrigger` fails loudly.
   *
   * Both seams return a {@link SuspendableChildHandle}, driven across
   * approval and author-signal parks. Both reject an input park: a child or
   * body run has no input channel of its own.
   */
  spawnSuspendableChild?: SpawnSuspendableChild;
  /**
   * Spawn one loop iteration as a suspendable child. Same
   * {@link SpawnSuspendableChild} contract as `spawnSuspendableChild`, but
   * wired to an executor that runs the body under the parent run's INHERITED
   * env (real tools, action invoker, grants, and the durable shared store) --
   * a loop is the parent's own bounded rework, not a fresh capped section
   * body. `runLoop` drives it across the body's parks exactly as `runOnTrigger`
   * drives a section body. Optional: a host that does not wire it does not
   * support `loop`, and `runLoop` fails loudly. runLocal wires it.
   */
  spawnLoopIteration?: SpawnSuspendableChild;
  /**
   * Resolve a loop's `while`/`carry` refs to pure functions. Optional
   * for the same reason as `spawnLoopIteration`.
   */
  loopFns?: LoopFnRegistry;
  /**
   * Clock for timestamp generation. Tests inject a deterministic
   * implementation; production uses `new Date()`. Keeping the clock on
   * the env keeps the runtime body free of direct `Date` references
   * that would otherwise be the only branching point between local-dev
   * and production.
   */
  clock: () => Date;
  /** Random id generator for run ids, signal ids, timer ids. */
  newId: (prefix: string) => string;
  /**
   * Drain controller the runtime body observes at four sites: main
   * loop entry, retry-between-attempts in `runStep`, `waitForTimer`,
   * and `runAwaitSignal`. The runtime never mutates the controller;
   * the host implements the writing side. runLocal supplies a no-op
   * controller whose signal never fires.
   */
  drain: DrainController;
  /**
   * Whether a park in this run tree has anything upstream that could resolve
   * it.
   *
   * An untimed park waits on a signal that has to arrive from outside the
   * run. That only happens when the run is reachable from the control plane:
   * either it is the deployment's addressable run, or it is a child whose
   * parent relays a decision back down. A `childWorkflow` spawner forces
   * this true, because the parent relays. A run that sets it false refuses
   * an untimed park, whether or not a parent exists.
   *
   * The seam that spawns a run is the only layer that knows which case it is
   * in, so it states the fact here and the runtime enforces it at the park.
   *
   * Required rather than optional on purpose. An absent flag would have to
   * mean permissive, and a host that forgot to set it would silently inherit
   * the unanswerable park this exists to prevent. Requiring it makes that a
   * compile error instead.
   */
  hasUpstreamSignalResolver: boolean;
  /**
   * Optional suspension-notify sink. Fired once each time a step commits a
   * `SignalAwaited` on a reserved `signalName(correlationId)` channel -- the
   * agent-step suspend path, not a plain `awaitSignal` gate. The host uses it
   * to register the correlation out-of-band (production: the sidecar sends a
   * `signal.correlation.register` frame to the hub, which co-writes the run's
   * routing + approval rows so the resolver can route a delivered decision
   * back to the parked run). It fires exactly once per suspension, on the
   * initial park: a resume that finds the step already `awaiting-signal`
   * (including a crash-mid-park step the classifier recovers to
   * `awaiting-signal` via `readParkedApprovalOps`) skips the fresh-emit branch
   * and does not re-fire. Recovering a registration lost across a crash is
   * driven from durable state on a later re-establishment (the supervisor's
   * re-emit), whose hub write is idempotent on the correlationId. A host that
   * does not wire it does not register suspensions -- runLocal leaves it unset.
   */
  onPark?: (park: WorkflowPark) => void;
  /**
   * Optional author-signal park sink, the non-reserved-channel sibling of
   * `onPark`. Fired once each time a park on an author `awaitSignal` gate (a
   * plain, author-chosen `name`, not a reserved `signalName(correlationId)`
   * channel) must surface up for a container to relay, on the fresh park only
   * -- a re-park resume that finds the step already `awaiting-signal` does not
   * re-fire, the same discipline as `onPark`. Two sites fire it: a body's leaf
   * `awaitSignal` gate, and a container's own signal-relay await when that
   * container is itself a suspendable child (a loop iteration or onTrigger
   * section nested inside another), so the park composes up one layer at a time.
   * The suspendable-child seam wires it on every body env (loop iteration or
   * section body); a TOP-LEVEL container run and runLocal leave it unset, so the
   * outermost relay awaits the run's real channel directly and an author gate
   * off any suspendable-child path parks silently as before.
   */
  onSignalPark?: (park: WorkflowSignalPark) => void;
  /**
   * Fired when a re-park enters `awaitNext`, after that call has registered
   * its subscriber and before the runtime waits on it. A host channel tails
   * from head and does not replay a blob that landed before this
   * subscription. A re-park does not re-fire `onSignalPark`, so the caller
   * that already holds the decision waits for this registration and
   * delivers after it. Fresh parks do not fire it.
   */
  onSignalAwaiter?: (park: { runId: string; name: string }) => void;
  /**
   * Optional read-only recovery hook: enumerate the durable pending approval
   * operations a step left behind, keyed by `{ runId, stepId, attempt }`. The
   * resume classifier consults it for a step that crashed mid-invocation (a
   * durable `StepStarted` with no `StepCompleted`) to distinguish a step that
   * crashed AFTER the reactor durably recorded an approval suspension but
   * BEFORE the `SignalAwaited` flushed -- resumable, by reconstructing the
   * missing `SignalAwaited` and re-parking -- from a genuine crash mid-agent
   * turn, which stays a terminal failure. Production wires it to the sidecar's
   * durable step store. A host that does not
   * wire it -- runLocal -- leaves every crashed invocation a terminal failure,
   * the pre-recovery behavior.
   */
  readParkedApprovalOps?: ReadParkedApprovalOps;
  /**
   * Optional companion to `readParkedApprovalOps`, awaited once per recovered
   * park before its `SignalAwaited` is committed. The read can answer from
   * state only this host holds (a store the crash left ahead of the durable
   * copy); a park recorded over such state would name a pending operation no
   * other host can find. A rejection leaves the `SignalAwaited` uncommitted.
   * A host whose read answers only from durable state leaves it unset.
   */
  persistRecoveredPark?: PersistRecoveredPark;
  /**
   * Optional read of the approval snapshot a parked step stored with its
   * pending operation. A restart can find a container's body parked on an
   * approval the container never relayed; resume relays it from this
   * snapshot. Production wires it to the sidecar's step store. Without it,
   * such a resume fails the container step.
   */
  loadParkedApproval?: LoadParkedApproval;
  /**
   * Optional signal aborted when the host stops without cancelling the run
   * (standby, recycle, or shutdown). Parked waits detach storage and signal
   * listeners and unwind with `WorkflowHostStoppedError` without writing to
   * the run log. Active `invokeStep` / `invokeAction` calls also observe this
   * signal as an abort and unwind without writing `StepFailed` or `RunFailed`
   * (resume settles an unfinished invocation under the crash-mid-invocation
   * path, while an invocation that already returned an output still commits if
   * writes remain open).
   */
  hostStop?: AbortSignal;
}

/**
 * Public handle a caller of `runWorkflow` interacts with. The
 * `complete` promise resolves once the run reaches a terminal phase;
 * `cancel` and `signal` are control-plane operations.
 */
export interface WorkflowRun {
  runId: string;
  complete: Promise<RunResult>;
  cancel(origin: "self" | "supervisor-operator", reason: string): Promise<void>;
  signal(name: string, payload: unknown, signalId?: string): Promise<void>;
}

/**
 * The handle `runtimeRun` gives a workflow host. A host that writes the run's
 * log itself can commit a `CancelRequested` outside the runtime and then have
 * the runtime act on it.
 */
export interface RuntimeWorkflowRun extends WorkflowRun {
  /**
   * Resolves `true` once the run's `RunStarted` is durable, at once for a live
   * run whose log already holds one, and `false` when the run settles without
   * one or resumes from a log that has already ended. A host uses it to tell
   * when the trigger it delivered can no longer be lost.
   */
  started: Promise<boolean>;
  /**
   * Stop the run for a `CancelRequested` its log already holds. The request
   * is durable, so the run aborts even if the child cancellation cascade
   * fails; the run's cancelling branch retries that cascade.
   */
  applyCommittedCancellation(): Promise<void>;
}

export interface RunResult {
  runId: string;
  terminalStatus: TerminalRunPhase;
  /** Captured outputs of every step that reached `completed`. */
  outputs: Record<string, unknown>;
  /** The full event log as committed. */
  events: readonly WorkflowEvent[];
}

/** Discriminator for the executor's per-primitive dispatch. */
export type PrimitiveKind = Primitive["kind"];
