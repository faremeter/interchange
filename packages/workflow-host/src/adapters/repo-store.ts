// Production `WorkflowRuntimeEnv.RepoStore` adapter.
//
// The runtime body sees the runtime-env shape: `read(runId, afterSeq?)`,
// `append(runId, event)`, `subscribe(runId, opts)`. This adapter
// translates each call into operations against the workflow-run
// substrate (`@intx/hub-sessions` RepoStore plus the workflow-run kind
// handler) for a single deployment's workflow-run repo.
//
// On-disk envelope shape: every event blob committed under
// `runs/<runId>/events/<seq>.json` carries `{ seq, type, ...rest }`
// where `type` is the workflow-event discriminator (matching the
// substrate's `subscribeKind` `type` field and the workflow-run kind
// handler's `EventEnvelope` contract). The state-machine `WorkflowEvent`
// uses `kind` as its discriminator; the adapter performs the
// `kind` <-> `type` translation at the substrate boundary so the
// runtime body and state machine never see a mismatched discriminator.
//
// Append-result error translation (interface-decisions Bonus 1):
//   - `seq_conflict`: the caller supplied an `event.seq` that does not
//     match the seq computed from the substrate's prior tree. The
//     runtime body is the single writer to the run's event log; a
//     mismatch here means a parallel writer landed in between the
//     caller's read and the append under the substrate's per-repo lock.
//     Thrown as `RunEventSeqConflictError` inside the delta
//     computation, naming the run and the diverging seqs, so the commit
//     writes nothing. No retries: the runtime decides higher up.
//   - `validate_failed`: the substrate's kind handler rejected the
//     prospective tree via `validatePush`. Translated into a thrown
//     Error carrying the handler's `reason` text. No retries.

import { type } from "arktype";

import type {
  PriorDeltaReads,
  Principal,
  RepoId,
  RepoStore as SubstrateRepoStore,
} from "@intx/hub-sessions/substrate";
import type { AssertEqual } from "@intx/types/type-equality";
import {
  parseEventSeq,
  subscribeKind,
  WORKFLOW_RUN_EVENTS_DIR,
  WORKFLOW_RUN_EVENTS_FILE,
  WORKFLOW_RUN_RUNS_PREFIX,
  WORKFLOW_RUN_STEPS_DIR,
  workflowRunGrantsPath,
  splitCombinedEventLog,
} from "@intx/hub-sessions/substrate";
import type {
  RepoStore,
  StepStateDelta,
  StepStatePriorReads,
  WorkflowEvent,
} from "@intx/workflow";
import { beginDelivery } from "@intx/workflow/runtime";
import {
  classifyTerminalEvent,
  WORKFLOW_EVENT_KINDS,
} from "@intx/workflow/state-machine";

import {
  appendRunEventsDelta,
  runEventPath,
  workflowEventToOnDisk,
  type PriorRunEvent,
  type SubstrateDeltaReads,
} from "./on-disk-event";

/**
 * Local handle for the runtime-env subscribe options. The workflow
 * package's `RepoStore` interface declares the shape inline but does
 * not export the `SubscribeOpts` alias at the package root; reach in
 * via the parameter-utility so the adapter does not redeclare an
 * incompatible shape.
 */
type SubscribeOpts = Parameters<RepoStore["subscribe"]>[1];

/**
 * On-disk envelope shape committed under
 * `runs/<runId>/events/<seq>.json`. Carries the seq cross-check the
 * workflow-run kind handler validates against the filename, the `type`
 * discriminator the substrate's `subscribeKind` filters on, and an
 * open object for the rest of the workflow-event fields. Switching
 * from the catch-all `"+": "ignore"` to `"+": "delete"` would strip
 * unknown fields; the adapter wants them preserved so the round-trip
 * back into `WorkflowEvent` carries every state-machine field.
 */
const OnDiskEnvelope = type({
  seq: "number >= 0",
  type: "string",
  "[string]": "unknown",
});

// The runtime declares the prior-tree reads of a step-state change itself,
// so it does not import the substrate; the adapter passes the substrate's
// reads to it unchanged, which holds only while the two types agree.
const _stepStateReadsMatchSubstrate: AssertEqual<
  StepStatePriorReads,
  PriorDeltaReads
> = true;

export type WorkflowRunRepoStoreOpts = {
  /**
   * Substrate handle the adapter reads from and writes to. The caller
   * wires this against the substrate's registered workflow-run kind
   * handler -- the adapter's writes land under
   * `runs/<runId>/events/<seq>.json` and the handler's `validatePush`
   * is the layer that catches structural rejections.
   */
  substrate: SubstrateRepoStore;
  /**
   * Workflow-run repo identifying the owning deployment. A single
   * adapter instance services every run inside this deployment; the
   * adapter's `read` / `append` / `subscribe` calls take a `runId` to
   * route within the repo.
   */
  repoId: RepoId;
  /**
   * Principal the adapter presents to the substrate. The workflow-run
   * kind handler accepts a workflow-process principal scoped to the
   * deployment as the runtime body's writer; that is the principal
   * shape the production wiring supplies.
   */
  principal: Principal;
  /**
   * Principal used for a control-plane cancel append (a batch that is
   * entirely `CancelRequested`). The workflow-run kind handler requires a
   * `CancelRequested` be signed by a `supervisor` principal -- a
   * `workflow-process` principal may write run-body events but not a cancel.
   * An in-process child runs under real supervisor authority, so its host
   * supplies a supervisor principal here while run-body events keep their
   * `workflow-process` attribution. Absent when the writer issues no
   * in-process cancel, in which case a cancel fails loud at the push boundary
   * rather than being silently mis-attributed.
   */
  controlPlanePrincipal?: Principal;
  /**
   * Events ref the adapter reads from and writes to. The workflow-run
   * repo layout pins all `runs/<runId>/events/` blobs under a single
   * moving ref. Callers typically supply `"refs/heads/main"`.
   */
  ref: string;
};

/**
 * Construct the production `WorkflowRuntimeEnv.RepoStore` adapter for
 * the supplied deployment. The returned object satisfies the
 * runtime-env interface; the substrate handle and per-deployment
 * routing live in closure.
 */
export function createWorkflowRunRepoStore(
  opts: WorkflowRunRepoStoreOpts,
): RepoStore {
  return {
    // Adapters for one history must share the substrate object. The same
    // repo and ref can also exist on independent substrates.
    commitScope: {
      owner: opts.substrate,
      key: JSON.stringify([opts.repoId.kind, opts.repoId.id, opts.ref]),
    },
    async read(runId, afterSeq) {
      return readEventsForRun(opts, runId, afterSeq);
    },
    async append(runId, event) {
      await appendBatchEvents(opts, runId, [event], null);
    },
    async appendBatch(runId, events) {
      await appendBatchEvents(opts, runId, events, null);
    },
    async appendBatchWithStepState(runId, events, delta) {
      await appendBatchEvents(opts, runId, events, delta);
    },
    subscribe(runId, subOpts) {
      return subscribeRun(opts, runId, subOpts);
    },
  };
}

// The run's committed events in seq order, without the events whose seq
// is at or below `afterSeq`; `undefined` reads the whole log. An
// `afterSeq` the log does not hold throws (see `RepoStore.read`).
async function readEventsForRun(
  opts: WorkflowRunRepoStoreOpts,
  runId: string,
  afterSeq: number | undefined,
): Promise<readonly WorkflowEvent[]> {
  // Read the committed tree through the substrate, never the working
  // checkout under `getRepoDir`. `openCommittedReads` pins the ref to its
  // tip commit and serves every read from the git object store, so an
  // enumerate-then-read sequence is a single coherent snapshot even while
  // a concurrent append re-materializes the checkout. The prior
  // implementation read the working tree directly (raw readdir/readFile)
  // and raced that materialization: a blob `readdir` had just enumerated
  // could vanish before `readFile` on a contended filesystem, surfacing a
  // spurious ENOENT. Reading under the substrate's per-repo write lock was
  // the alternative considered and rejected -- it would serialize every
  // read behind the single writer and couple read latency to write
  // contention, whereas the pinned committed tree is lock-free and already
  // consistent because every append lands as exactly one commit.
  const reads = await opts.substrate.openCommittedReads(
    opts.principal,
    opts.repoId,
    opts.ref,
  );
  // Null mirrors the prior readdir-ENOENT contract: an uninitialised repo
  // or an unresolved ref holds no runs at all. Such a log holds no event
  // that `afterSeq` can name.
  if (reads === null) {
    if (afterSeq !== undefined) requireHeldSeq(runId, afterSeq, []);
    return [];
  }

  const runDir = `${WORKFLOW_RUN_RUNS_PREFIX}/${runId}`;
  const runChildren = await reads.listDir(runDir);
  const decoder = new TextDecoder();
  const entries: ParsedRunEvent[] = [];

  // A terminated run is sealed into a single combined `events.jsonl`; an
  // in-flight run keeps per-event `events/<seq>.json` files. The two forms
  // are mutually exclusive; a run carrying both is a botched seal, and
  // silently reading only the combined file would mask it, so surface it.
  const combined = runChildren.find(
    (e) => e.type === "blob" && e.name === WORKFLOW_RUN_EVENTS_FILE,
  );
  const perEventDir = runChildren.find(
    (e) => e.type === "tree" && e.name === WORKFLOW_RUN_EVENTS_DIR,
  );
  if (combined !== undefined) {
    forgetRunLog(opts.substrate, opts.repoId, runId);
    if (perEventDir !== undefined) {
      throw new Error(
        `workflow-runtime: run ${runId} carries both a combined ${WORKFLOW_RUN_EVENTS_FILE} and a per-event ${WORKFLOW_RUN_EVENTS_DIR}/ directory`,
      );
    }
    const combinedRaw = decoder.decode(await reads.readBlobByOid(combined.oid));
    for (const line of splitCombinedEventLog(combinedRaw)) {
      entries.push(
        parseEventEnvelope(
          line,
          `${opts.repoId.id}/${runId}/${WORKFLOW_RUN_EVENTS_FILE}`,
        ),
      );
    }
    entries.sort((a, b) => a.seq - b.seq);
    if (afterSeq !== undefined) {
      requireHeldSeq(
        runId,
        afterSeq,
        entries.map((e) => e.seq),
      );
    }
    return entries
      .filter((e) => afterSeq === undefined || e.seq > afterSeq)
      .map((e) => e.event);
  }

  // Per-event form. `listDir` on an absent or non-tree path returns the
  // empty array, so a run with no events reads as the empty log. The
  // listing decides which events the log holds; the cache only saves
  // reading and parsing a blob this store has parsed before.
  const eventBlobs = await reads.listDir(
    `${runDir}/${WORKFLOW_RUN_EVENTS_DIR}`,
  );
  const cached = takeRunLog(opts.substrate, opts.repoId, runId);
  const parsed = new Map<string, ParsedRunEvent>();
  const listed: { oid: string; name: string; seq: number }[] = [];
  for (const child of eventBlobs) {
    if (child.type !== "blob") continue;
    const seq = parseEventSeq(child.name);
    if (seq !== null) listed.push({ oid: child.oid, name: child.name, seq });
  }
  if (afterSeq !== undefined) {
    requireHeldSeq(
      runId,
      afterSeq,
      listed.map((b) => b.seq),
    );
  }
  // The log's last event decides whether the run ended, so it is parsed
  // even when the hint skips it. A reduce, not a spread into `Math.max`: a
  // spread passes one argument per event and overflows the call stack on a
  // long log.
  const lastSeq = listed.reduce((max, b) => Math.max(max, b.seq), -Infinity);
  let last: ParsedRunEvent | undefined;
  for (const blob of listed) {
    let entry = cached?.get(blob.oid);
    const skipped = afterSeq !== undefined && blob.seq <= afterSeq;
    if (skipped && blob.seq !== lastSeq) {
      // Keep a parsed event the caller skips, for a later whole read.
      if (entry !== undefined) parsed.set(blob.oid, entry);
      continue;
    }
    const source = `${opts.repoId.id}/${runId}/${WORKFLOW_RUN_EVENTS_DIR}/${blob.name}`;
    if (entry === undefined) {
      const raw = decoder.decode(await reads.readBlobByOid(blob.oid));
      entry = parseEventEnvelope(raw, source);
    }
    if (entry.seq !== blob.seq) {
      throw new Error(
        `workflow-runtime: read ${source} body.seq ${String(entry.seq)} does not match filename seq ${String(blob.seq)}`,
      );
    }
    parsed.set(blob.oid, entry);
    if (blob.seq === lastSeq) last = entry;
    if (!skipped) entries.push(entry);
  }
  entries.sort((a, b) => a.seq - b.seq);
  if (last === undefined || !classifyTerminalEvent(last.event.kind).terminal) {
    keepRunLog(opts.substrate, opts.repoId, runId, parsed);
  }
  // Each read owns its events, as it does without the cache, so a caller
  // that changes one cannot change what a later read returns.
  return entries.map((e) => structuredClone(e.event));
}

type ParsedRunEvent = { seq: number; event: WorkflowEvent };

function requireHeldSeq(
  runId: string,
  afterSeq: number,
  seqs: readonly number[],
): void {
  if (!seqs.includes(afterSeq)) {
    throw new Error(
      `workflow-runtime: read of run ${runId} after seq ${String(afterSeq)}, which its log does not hold`,
    );
  }
}

// A run's parsed events by blob oid, kept between reads so a long-lived
// child that reloads its state several times per turn reads and parses
// only the events added since its last read. A run's entry is dropped
// when a read or an append on this store sees the run end, and the
// least recently read runs beyond MAX_CACHED_RUN_LOGS are dropped.
const MAX_CACHED_RUN_LOGS = 32;
const runLogsByStore = new WeakMap<
  object,
  Map<string, ReadonlyMap<string, ParsedRunEvent>>
>();

function runLogsOf(
  substrate: SubstrateRepoStore,
): Map<string, ReadonlyMap<string, ParsedRunEvent>> {
  let logs = runLogsByStore.get(substrate);
  if (logs === undefined) {
    logs = new Map();
    runLogsByStore.set(substrate, logs);
  }
  return logs;
}

function takeRunLog(
  substrate: SubstrateRepoStore,
  repoId: RepoId,
  runId: string,
): ReadonlyMap<string, ParsedRunEvent> | undefined {
  const logs = runLogsOf(substrate);
  const key = runSummaryKey(repoId, runId);
  const log = logs.get(key);
  logs.delete(key);
  return log;
}

function keepRunLog(
  substrate: SubstrateRepoStore,
  repoId: RepoId,
  runId: string,
  log: ReadonlyMap<string, ParsedRunEvent>,
): void {
  const logs = runLogsOf(substrate);
  logs.set(runSummaryKey(repoId, runId), log);
  for (const key of logs.keys()) {
    if (logs.size <= MAX_CACHED_RUN_LOGS) break;
    logs.delete(key);
  }
}

function forgetRunLog(
  substrate: SubstrateRepoStore,
  repoId: RepoId,
  runId: string,
): void {
  runLogsByStore.get(substrate)?.delete(runSummaryKey(repoId, runId));
}

// Parse one on-disk event envelope -- a per-event file's bytes or one line
// of a combined `events.jsonl` (which holds the same bytes verbatim). The
// per-event caller additionally cross-checks the seq against the filename;
// the combined form carries the seq only in the body.
function parseEventEnvelope(raw: string, source: string): ParsedRunEvent {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (cause) {
    throw new Error(`workflow-runtime: read ${source} is not valid JSON`, {
      cause,
    });
  }
  const envelope = OnDiskEnvelope(parsed);
  if (envelope instanceof type.errors) {
    throw new Error(
      `workflow-runtime: read ${source} envelope invalid: ${envelope.summary}`,
    );
  }
  return { seq: envelope.seq, event: onDiskToWorkflowEvent(envelope) };
}

/**
 * Translate a validated on-disk envelope (`{seq, type, ...rest}`) into
 * the state-machine `WorkflowEvent` shape (`{seq, kind, ...rest}`).
 * The state-machine `WorkflowEvent` discriminated union is narrowed by
 * the next layer (`applyEvent` / `resumeFromLog`); the adapter
 * surfaces a structural object that carries the discriminator under
 * its state-machine field name without re-asserting through the
 * discriminated union here.
 */
function onDiskToWorkflowEvent(
  envelope: typeof OnDiskEnvelope.infer,
): WorkflowEvent {
  const { seq, type: typeStr, ...rest } = envelope;
  const built: Record<string, unknown> = { ...rest, kind: typeStr, seq };
  // The runtime body and state machine read events through
  // `WorkflowEvent`'s `kind` discriminator; the adapter has confirmed
  // the on-disk envelope carries a string `type` and integer `seq`, so
  // the constructed object satisfies the discriminator contract. The
  // narrow against the discriminated-union variants lives in the
  // state machine (`applyEvent` / `resumeFromLog`), not here -- the
  // in-memory store in `runlocal` follows the same pattern and stores
  // `WorkflowEvent` objects opaquely. Synthesizing a 17-variant
  // arktype validator at the adapter layer would duplicate the
  // state-machine narrow.
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- WorkflowEvent's discriminated union is narrowed downstream by the state machine; no runtime validator at this layer
  return built as unknown as WorkflowEvent;
}

/**
 * What a duplicate or terminal check reads from one event: whether it is
 * terminal, the `signalId` of a `SignalReceived`, and the `timerId` of a
 * `TimerFired`. An event whose bytes are not a JSON object yields no
 * facts.
 */
type RunEventFacts = {
  terminal: boolean;
  signalId: string | undefined;
  timerFiredId: string | undefined;
};

/**
 * What a run's log holds that a signal or timer append must not repeat:
 * whether the run has ended, and the signal ids and fired timer ids it
 * already holds.
 */
export type RunEventSummary = {
  terminal: boolean;
  signalIds: ReadonlySet<string>;
  timerFiredIds: ReadonlySet<string>;
};

// A live run's summary and the last event it has read. Validation keeps
// every committed event unchanged, so a summary stays true for as long as
// the parent still holds the same blob at the cursor's seq; any other
// listing (a reset, a restore, a sealed log) drops it.
type CachedRunSummary = {
  cursor: PriorRunEvent;
  signalIds: Set<string>;
  timerFiredIds: Set<string>;
};

// One map per substrate store, dropped with it. A run's entry is dropped
// when this store writes or reads the run's terminal event. A run that
// ends through another process, or is drained without ending, keeps its
// small entry until its next signal or timer append or until the store
// goes.
const runSummariesByStore = new WeakMap<
  object,
  Map<string, CachedRunSummary>
>();

function runSummaryKey(repoId: RepoId, runId: string): string {
  return `${repoId.kind}/${repoId.id}/${runId}`;
}

/**
 * Summarize `events`, the run's per-event log in the parent tree in seq
 * order. A run's appends on one `substrate` read each event once: a call
 * reads only the events past the previous call's cursor. An ended run,
 * which keeps no summary, costs one read, of its last event.
 */
export async function readRunEventSummary(
  substrate: SubstrateRepoStore,
  repoId: RepoId,
  runId: string,
  events: readonly PriorRunEvent[],
  prior: SubstrateDeltaReads,
): Promise<RunEventSummary> {
  let runs = runSummariesByStore.get(substrate);
  if (runs === undefined) {
    runs = new Map();
    runSummariesByStore.set(substrate, runs);
  }
  const key = runSummaryKey(repoId, runId);
  const read = new Map<string, RunEventFacts>();
  const factsOf = async (event: PriorRunEvent): Promise<RunEventFacts> => {
    let facts = read.get(event.oid);
    if (facts === undefined) {
      facts = eventFactsOf(await prior.readBlobByOid(event.oid));
      read.set(event.oid, facts);
    }
    return facts;
  };

  let cached = runs.get(key);
  if (cached !== undefined && !listingHolds(events, cached.cursor)) {
    runs.delete(key);
    cached = undefined;
  }
  let unread = events;
  if (cached === undefined) {
    const last = events.at(-1);
    if (last === undefined) {
      return {
        terminal: false,
        signalIds: new Set(),
        timerFiredIds: new Set(),
      };
    }
    // A terminal event can only be the last, so an ended run is known
    // from that one read and keeps no summary.
    if ((await factsOf(last)).terminal) {
      return { terminal: true, signalIds: new Set(), timerFiredIds: new Set() };
    }
    cached = { cursor: last, signalIds: new Set(), timerFiredIds: new Set() };
  } else {
    const cursorSeq = cached.cursor.seq;
    unread = events.filter((event) => event.seq > cursorSeq);
  }
  for (const event of unread) {
    const facts = await factsOf(event);
    if (facts.terminal) {
      runs.delete(key);
      return {
        terminal: true,
        signalIds: cached.signalIds,
        timerFiredIds: cached.timerFiredIds,
      };
    }
    if (facts.signalId !== undefined) cached.signalIds.add(facts.signalId);
    if (facts.timerFiredId !== undefined) {
      cached.timerFiredIds.add(facts.timerFiredId);
    }
    cached.cursor = event;
  }
  runs.set(key, cached);
  return {
    terminal: false,
    signalIds: cached.signalIds,
    timerFiredIds: cached.timerFiredIds,
  };
}

/** Drop the summary of a run that has ended. */
function forgetRunEventSummary(
  substrate: SubstrateRepoStore,
  repoId: RepoId,
  runId: string,
): void {
  runSummariesByStore.get(substrate)?.delete(runSummaryKey(repoId, runId));
}

function listingHolds(
  events: readonly PriorRunEvent[],
  cursor: PriorRunEvent,
): boolean {
  for (let i = events.length - 1; i >= 0; i--) {
    const event = events[i];
    if (event === undefined || event.seq < cursor.seq) return false;
    if (event.seq === cursor.seq) return event.oid === cursor.oid;
  }
  return false;
}

const EventFactsBody = type({
  type: "string",
  "signalId?": "unknown",
  "timerId?": "unknown",
  "+": "ignore",
});

function eventFactsOf(bytes: Uint8Array): RunEventFacts {
  const none = {
    terminal: false,
    signalId: undefined,
    timerFiredId: undefined,
  };
  let parsed: unknown;
  try {
    parsed = JSON.parse(new TextDecoder().decode(bytes));
  } catch {
    // A corrupt blob is rejected by validatePush at write time.
    return none;
  }
  const body = EventFactsBody(parsed);
  if (body instanceof type.errors) return none;
  return {
    terminal: classifyTerminalEvent(body.type).terminal,
    signalId:
      body.type === "SignalReceived" && typeof body.signalId === "string"
        ? body.signalId
        : undefined,
    timerFiredId:
      body.type === "TimerFired" && typeof body.timerId === "string"
        ? body.timerId
        : undefined,
  };
}

/** Whether the parent tree holds a file at `filePath` with `contents`. */
async function committedFileEquals(
  prior: SubstrateDeltaReads,
  filePath: string,
  contents: string,
): Promise<boolean> {
  const slash = filePath.lastIndexOf("/");
  const name = filePath.slice(slash + 1);
  const entries = await prior.listDirOids(filePath.slice(0, slash));
  const entry = entries.find((e) => e.name === name);
  if (entry === undefined) return false;
  const committed = await prior.readBlobByOid(entry.oid);
  const expected = new TextEncoder().encode(contents);
  return (
    committed.length === expected.length &&
    committed.every((byte, i) => byte === expected[i])
  );
}

/**
 * The events of an append do not continue the run's log in the parent
 * tree: another writer appended since the caller read the log, or the
 * caller assigned a wrong seq. Thrown inside the delta computation, so
 * the commit writes nothing, neither the events nor a step-state change
 * that rides with them.
 */
export class RunEventSeqConflictError extends Error {
  readonly runId: string;
  readonly expected: number;
  readonly supplied: number;

  constructor(args: { runId: string; expected: number; supplied: number }) {
    super(
      `workflow-runtime: seq conflict on append to ${args.runId}; single-writer invariant violated (expected seq ${String(args.expected)} from prior tree, caller supplied ${String(args.supplied)})`,
    );
    this.name = "RunEventSeqConflictError";
    this.runId = args.runId;
    this.expected = args.expected;
    this.supplied = args.supplied;
  }
}

/**
 * Append one or more contiguous events to a run's event log in a
 * SINGLE durable commit, with `stepState` in the same commit when it is
 * set. The events must carry strictly-monotonic, gap-free seqs
 * continuing the prior tree's tip (the first event's seq is
 * `priorLastSeq + 1`); N events cost one commit instead of N. An empty
 * `events` array is a no-op without a step-state change and an error
 * with one. The seq-contiguity check is performed against the supplied
 * events themselves so a caller that buffered a gap surfaces a
 * single-writer conflict rather than a silent gap in the tree.
 */
async function appendBatchEvents(
  opts: WorkflowRunRepoStoreOpts,
  runId: string,
  events: readonly WorkflowEvent[],
  stepState: StepStateDelta | null,
): Promise<void> {
  if (events.length === 0) {
    if (stepState === null) return;
    throw new Error(
      `workflow-runtime: a step-state change for run ${runId} must commit with at least one event`,
    );
  }
  if (stepState !== null) {
    requireStepsPrefixes(runId, stepState.changedPathPrefixes);
  }
  const firstEvent = events[0];
  if (firstEvent === undefined) throw new Error("unreachable");
  const lastEvent = events[events.length - 1];
  if (lastEvent === undefined) throw new Error("unreachable");
  // A control-plane cancel append (an isolated `CancelRequested`, which the
  // kind handler requires be signed by a supervisor principal) is written under
  // `controlPlanePrincipal` when the host supplied one; every other batch --
  // including run-body events -- keeps the workflow-process `principal`. A mixed
  // batch is never a cancel, so it stays on `principal`.
  const principal =
    opts.controlPlanePrincipal !== undefined &&
    events.every((event) => event.kind === "CancelRequested")
      ? opts.controlPlanePrincipal
      : opts.principal;
  const grants = stagedGrantsOf(opts.substrate, opts.repoId, runId);
  let grantsCommitted = false;
  const eventsMessage =
    events.length === 1
      ? `append workflow event ${firstEvent.kind} for run ${runId}`
      : `append ${String(events.length)} workflow events ${firstEvent.kind}..${lastEvent.kind} for run ${runId}`;
  try {
    await appendRunEventsDelta({
      substrate: opts.substrate,
      principal,
      repoId: opts.repoId,
      ref: opts.ref,
      runId,
      alsoChanges: [
        ...(grants !== undefined
          ? [`${WORKFLOW_RUN_RUNS_PREFIX}/${runId}/`]
          : []),
        ...(stepState?.changedPathPrefixes ?? []),
      ],
      message:
        stepState === null
          ? eventsMessage
          : `${eventsMessage}, with a step-state change`,
      compute: async (existing, prior) => {
        // The runtime body emits events at `state.lastSeq + 1` and
        // `emptyState.lastSeq = 0`, so the first append on an empty
        // events tree carries seq=1. The adapter mirrors that
        // convention: the prior tree's lastSeq is the highest seq under
        // the run's events, or 0 when no events exist yet; the expected
        // next seq is `priorLastSeq + 1`. Every event in the batch must
        // continue contiguously from there. The check comes before the
        // step-state change is computed, so a conflict aborts the whole
        // commit.
        const priorLastSeq = existing.at(-1)?.seq ?? 0;
        const puts: Record<string, string | Uint8Array> = {};
        let expectedSeq = priorLastSeq + 1;
        for (const event of events) {
          if (event.seq !== expectedSeq) {
            throw new RunEventSeqConflictError({
              runId,
              expected: expectedSeq,
              supplied: event.seq,
            });
          }
          puts[runEventPath(runId, expectedSeq)] = JSON.stringify(
            workflowEventToOnDisk(event, expectedSeq),
          );
          expectedSeq += 1;
        }
        if (grants !== undefined) {
          const grantsPath = workflowRunGrantsPath(runId);
          if (priorLastSeq === 0) {
            puts[grantsPath] = grants.file;
          } else if (
            !(await committedFileEquals(prior, grantsPath, grants.file))
          ) {
            throw new Error(
              `workflow-runtime: grants staged for run ${runId}, whose log already holds events`,
            );
          }
          grantsCommitted = true;
        }
        if (stepState === null) return { puts, deletes: [] };
        const change = await stepState.compute(prior);
        requireUnderPrefixes(runId, stepState.changedPathPrefixes, [
          ...Object.keys(change.puts),
          ...change.deletes,
        ]);
        return {
          puts: { ...puts, ...change.puts },
          deletes: change.deletes,
        };
      },
    });
  } catch (cause) {
    const message = cause instanceof Error ? cause.message : String(cause);
    if (message.startsWith("path_violation: ")) {
      const reason = message.slice("path_violation: ".length);
      throw new Error(reason, { cause });
    }
    throw cause;
  }
  if (grantsCommitted) {
    unstageGrants(opts.substrate, opts.repoId, runId);
  }
  if (events.some((event) => classifyTerminalEvent(event.kind).terminal)) {
    forgetRunEventSummary(opts.substrate, opts.repoId, runId);
    forgetRunLog(opts.substrate, opts.repoId, runId);
  }
}

// A step-state change writes only under some run's `steps/` directory.
// A prefix anywhere else could overlap the events or grants file of the
// same commit, and the change's puts replace those files in the merge.
function requireStepsPrefixes(
  runId: string,
  prefixes: readonly string[],
): void {
  for (const prefix of prefixes) {
    const [root, run, steps, ...rest] = prefix.split("/");
    const valid =
      root === WORKFLOW_RUN_RUNS_PREFIX &&
      run !== undefined &&
      steps === WORKFLOW_RUN_STEPS_DIR &&
      rest.length > 0;
    if (!valid) {
      throw new Error(
        `workflow-runtime: the step-state change committed with run ${runId}'s events names prefix ${JSON.stringify(prefix)}, which is not under a run's ${WORKFLOW_RUN_STEPS_DIR}/ directory`,
      );
    }
  }
}

// Each put and delete of a step-state change must lie under one of the
// prefixes the change names, and the commit scopes its validation to
// them. `requireStepsPrefixes` bounds the prefixes themselves.
function requireUnderPrefixes(
  runId: string,
  prefixes: readonly string[],
  paths: readonly string[],
): void {
  for (const p of paths) {
    if (!prefixes.some((prefix) => p.startsWith(prefix))) {
      throw new Error(
        `workflow-runtime: the step-state change committed with run ${runId}'s events writes ${JSON.stringify(p)}, which is under none of its prefixes ${JSON.stringify(prefixes)}`,
      );
    }
  }
}

// A spawned run's grants file, staged to land in the same commit as the
// run's first events rather than in a commit of its own. Every reader of
// the file runs after that first append: a run spawns no child before its
// first events are durable. In this process, an entry whose run never
// appends stays, and the next spawn of the same run id reuses it, as it
// would reuse the write-once file; a new process stages again from the
// parent's current grants. Such an entry is kept for the life of the
// process and not cleared on a failed spawn: it is one small array for a
// run that never started, and the spawn path cannot tell a dead run from
// one that will be spawned again. An append whose commit lands but whose
// call throws, as when its reply is lost, also leaves the entry staged.
// The next append finds events in the log and the grants file already
// committed; when that file holds the staged bytes, the append does not
// write it again and unstages the entry, so the run can write its later
// events. A log with events and no such file, or a file with other
// bytes, still fails the append.
type StagedGrants = { grants: readonly unknown[]; file: string };
const stagedGrantsByStore = new WeakMap<object, Map<string, StagedGrants>>();

export function stageRunGrants(
  substrate: SubstrateRepoStore,
  repoId: RepoId,
  runId: string,
  grants: readonly unknown[],
): void {
  let staged = stagedGrantsByStore.get(substrate);
  if (staged === undefined) {
    staged = new Map();
    stagedGrantsByStore.set(substrate, staged);
  }
  staged.set(runSummaryKey(repoId, runId), {
    grants,
    file: JSON.stringify({ grants }, null, 2),
  });
}

/** The grants staged for a run whose first events have not landed yet. */
export function readStagedRunGrants(
  substrate: SubstrateRepoStore,
  repoId: RepoId,
  runId: string,
): readonly unknown[] | undefined {
  return stagedGrantsOf(substrate, repoId, runId)?.grants;
}

function stagedGrantsOf(
  substrate: SubstrateRepoStore,
  repoId: RepoId,
  runId: string,
): StagedGrants | undefined {
  return stagedGrantsByStore.get(substrate)?.get(runSummaryKey(repoId, runId));
}

function unstageGrants(
  substrate: SubstrateRepoStore,
  repoId: RepoId,
  runId: string,
): void {
  stagedGrantsByStore.get(substrate)?.delete(runSummaryKey(repoId, runId));
}

async function* subscribeRun(
  opts: WorkflowRunRepoStoreOpts,
  runId: string,
  subOpts: SubscribeOpts,
): AsyncIterableIterator<{ seq: number; event: WorkflowEvent }> {
  // `subscribeKind` yields nothing for an empty `kinds` filter; supplying
  // every known workflow-event `type` keeps the runtime body's contract
  // intact (it wants every event for the run, not a subset). The substrate
  // helper also surfaces per-run attribution via the entry's `runId`, which
  // we use to filter just this run's events.
  //
  // `{ seq }` is a seq in this run's log, which the substrate's replay does
  // not count in, and the child's proxy store does not replay at all. So the
  // tail always starts at head and the replay comes from the run's log.
  const stopTail = new AbortController();
  const kindOpts: Parameters<typeof subscribeKind>[5] = {
    signal: AbortSignal.any([subOpts.signal, stopTail.signal]),
    from: "head",
    kinds: WORKFLOW_EVENT_KINDS,
  };
  if (subOpts.bufferLimit !== undefined) {
    kindOpts.bufferLimit = subOpts.bufferLimit;
  }
  const tail = subscribeKind(
    opts.substrate,
    opts.principal,
    opts.repoId,
    opts.ref,
    OnDiskEnvelope,
    kindOpts,
  );
  // This pull attaches the tail. A commit during the read below is then in the
  // tail even when the read missed it, and the seq drops it when it did not.
  let pending = tail.next();
  void pending.catch(() => undefined);
  let replayedThrough = 0;
  try {
    if (subOpts.from !== "head") {
      // Committed input can sit in this read with no subscriber to count it,
      // so it counts until the consumer has taken what the read found.
      const endRead = beginDelivery();
      try {
        for (const event of await readEventsForRun(opts, runId, undefined)) {
          if (event.seq < subOpts.from.seq) continue;
          if (subOpts.signal.aborted) return;
          replayedThrough = event.seq;
          yield { seq: event.seq, event };
        }
      } finally {
        endRead();
      }
    }
    for (;;) {
      const next = await pending;
      if (next.done === true) return;
      const entry = next.value;
      if (entry.runId === runId && entry.event.seq > replayedThrough) {
        const event = onDiskToWorkflowEvent(entry.event);
        yield { seq: entry.event.seq, event };
      }
      pending = tail.next();
    }
  } finally {
    // A return closes a generator only between its pulls, so end the pull
    // still pending before closing the tail.
    stopTail.abort();
    await pending.catch(() => undefined);
    await tail.return();
  }
}
