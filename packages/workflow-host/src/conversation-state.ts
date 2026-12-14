// Durable conversation state for agent steps (design §3c, §4 Phase D1).
//
// An inference step holds its multi-turn conversation in the reactor's turn
// buffer, backed by an in-memory `ContextStore` (`memory-context-store.ts`)
// that lives for one invocation. Every step builds its inference loop for
// each turn and closes it when the turn ends, so that store alone does not
// carry the conversation to the next turn, a child respawn, or a
// replacement host.
//
// This module makes the step's conversation DURABLE in the workflow-run
// substrate (the single-writer proxy `RepoStore`, written through the
// supervisor). The durable copy lives under the deployment's top-level run,
// in the state directory of the step's key
// (`runs/<topLevelRunId>/steps/<key>/state/`). The key is the step's path of
// step ids joined with `.`, plus `[i]` for a map item (`stepPlaceKey`), so a
// top-level step's key is its step id. The Hub's copy of the repo carries
// the state to a replacement host.
//
// Each invocation opens the store scoped to that invocation
// (`DurableConversationLifetime`): it restores the key's committed
// conversation into the in-memory store BEFORE the reactor loads,
// and settles once the turn settles, so a conversational step continues
// across turns, respawns and failover. Each commit of the inference loop
// adds an entry with its cycle record, durably, before the loop goes on, so
// the repo's history records every step of the turn. The settle writes
// nothing: it returns the change that adds the turn's base entry, and the
// runtime commits that change in the same commit as the run event that
// records the turn (its `StepCompleted`, approval `SignalAwaited`,
// `StepFailed` or `CancelPropagated`). The state is the conversation up to
// the last base, so the step's state and the run log never disagree about
// a turn. Many invocations share one key (loop iterations, onTrigger events,
// a childWorkflow step run again, retries), and each continues the
// conversation the last one settled. A turn that fails settles nothing, so
// its entries stay unsettled, and the next invocation deletes them in its
// first commit and continues from the last base. The committed state is
// stamped with the invocation that wrote it. An invocation continues its
// own state as it is; any other invocation drops the pending operations and
// parked reply targets, and rolls back a turn parked on an approval to that
// turn's start (`parkedTurnStart`), since only the invocation that parked
// can resume the gate.
//
// The in-memory store is working storage only. Each restore loads it from
// the committed state: a turn that a crash stopped before its settle
// committed is lost from the state, since the run log never recorded it.
// The repo's history keeps its entries.
//
// A step can carry a seed: a snapshot the Hub commits beside its state
// directory for the step to start from. A restore that continues no committed
// state starts from the seed instead, and the first change carries the
// seeded turns as the step's own state. A restore that finds neither starts
// the step with no conversation.
//
// The conversation is committed in the step-state format that
// `@intx/hub-sessions/substrate` defines: append-only entry files, each with
// the turns it adds and the full metadata, and the tool output spills the
// turns name. Each write adds the turns since the last write and puts the
// spills written since then. A settle's change adds exactly one base, even
// a turnless one, so metadata advanced without a new turn is still durable.
// A spill is named by the hash of its bytes, so putting one the repo holds
// changes nothing. The first write of an invocation deletes the unsettled
// entries. Over a rolled-back conversation (see `rolledBase`) it deletes
// every entry instead, and adds the rolled-back state as a base before its
// own entry, so a crash after it still leaves a base to continue from. A
// replace keeps the spills. Restore reconstructs through the same format
// module, so it rebuilds the exact turn list and metadata the base
// committed.
//
// Persistence sink. The store keeps its own connector router and persists
// the router's `snapshot()` with the conversation; a restore hands the
// committed connector state to the router's `restore()`. An entry of the
// inference loop commits through the proxy substrate on its own, and the
// settle's change commits with the run events. The supervisor is the single
// writer and serializes every write to the workflow-run ref under a per-repo
// lock.
//
// Commit granularity. Each commit of the reactor, one for each cycle it
// records, writes a loop entry, and the step invoker settles the store once
// per invocation, after the turn settles. The seed
// and the park advance the connector router, so the next write carries them
// with the turn's conversation. The reply advances the connector router
// too: every write takes the connector state from the router.
//
// Defensive: a restore that finds entries but cannot parse them THROWS (a
// lost or corrupt conversation on respawn is a correctness failure, not a
// silently-fresh start). A failed write of an entry fails the turn, and a
// failed commit of the settle's change fails the run.

import { getLogger } from "@intx/log";
import { createConnectorRouter } from "@intx/harness";
import type { ConnectorReplyParts, RouteDecision } from "@intx/harness";
import type {
  CommittedReads,
  Principal,
  ReconstructedStepState,
  RepoId,
  RepoStore,
  StepStateContent,
  StepStateInvocation,
  StepStateMetadata,
} from "@intx/hub-sessions/substrate";
import {
  STEP_STATE_ENTRIES_DIR,
  createCommittedStepStateReader,
  isSameStepStateInvocation,
  maxStepStateEntryNumber,
  readCommittedStepStateSeed,
  reconstructStepState,
  serializeStepStateEntry,
  stepStateEntryBucket,
  stepStateEntryPath,
  STEP_STATE_ENTRY_FILE_RE,
  stepStateSpillPath,
  workflowRunStepStatePrefix,
} from "@intx/hub-sessions/substrate";
import type { ContextStore } from "@intx/types/context-store";
import type { CycleRecord } from "@intx/types/cycle-record";
import type { InboundMessage, SendReceipt } from "@intx/types/mail-transport";
import { emptyTokenUsage } from "@intx/types/conversation";
import type { StepStateDelta } from "@intx/workflow";

import { createMemoryContextStore } from "./memory-context-store";

const logger = getLogger(["sidecar", "workflow-child", "conversation-state"]);

/**
 * What a store's durable state belongs to. A step's store serves one
 * invocation, named by its run, its scoped step id and its attempt, and
 * stamps the state with it. The invocation continues the conversation its
 * key holds; when another invocation wrote that state, the store drops that
 * invocation's pending operations and parked reply targets and rolls back a
 * turn it left parked on an approval.
 */
export type DurableConversationLifetime = {
  readonly invocation: StepStateInvocation;
};

export interface DurableConversationStoreOpts {
  /** Proxy workflow-run substrate (single-writer via the supervisor). */
  substrate: RepoStore;
  /** Workflow-run repo identity for the deployment. */
  workflowRunRepoId: RepoId;
  /** Workflow-run repo ref the conversation snapshot is committed to. */
  workflowRunRef: string;
  /** Principal the substrate write is authored under. */
  principal: Principal;
  /**
   * The deployment's top-level run; the state lives under its `steps/`
   * directory.
   */
  runId: string;
  /**
   * The step segment under the run: the key of the step's place
   * (`stepPlaceKey`). A top-level step's key is its step id.
   */
  stepId: string;
  lifetime: DurableConversationLifetime;
  /**
   * The deployment mailbox address the step's agent receives mail at. The
   * connector router keeps it out of the thread's addressed recipients.
   */
  mailboxAddress: string;
}

/**
 * A `ContextStore` for an inference step whose conversation content is
 * durably committed to the workflow-run substrate. The reactor sees a
 * normal `ContextStore` held in memory; `restoreFromSubstrate` reads the
 * conversation from the durable substrate layout into it, and `settle`
 * returns the change that records its turn back.
 */
export interface DurableConversationStore {
  /**
   * The store the step's env binds as `storage`: the conversation and
   * connector state.
   */
  readonly storage: ContextStore;
  /**
   * Pull the prior conversation from the substrate (every entry, in order)
   * into the in-memory store so the reactor's `load()` sees it. The store
   * continues the committed state, rolled back when another invocation wrote
   * it. A step that continues no committed state starts from its seed, when
   * there is one, and with no conversation when there is none. A committed
   * `parkedTurnStart` past the committed turns throws. Called before the
   * agent is built. Returns `false` only when the step starts with no
   * conversation. A read that finds entries or a seed but cannot parse them
   * throws -- a corrupt durable copy is a correctness failure that must not
   * silently start the agent fresh.
   */
  restoreFromSubstrate(): Promise<boolean>;
  /**
   * End the invocation and build the change that adds the turn's base: the
   * in-memory store's turns since the last write and the full metadata, with
   * the spills no write put yet. When nothing was written yet, the change
   * also deletes the unsettled entries, or, over a rolled-back conversation,
   * every entry, and adds the rolled-back state as a base first. It writes
   * nothing: the runtime commits the change in the same commit as the event
   * that records the turn. The step invoker settles the store once, after the
   * turn settles and the step's inference loop has closed. The change records
   * the connector state the router holds. A settle before a restore throws,
   * and so does a settle after a loop entry write failed.
   *
   * After the settle, also one that throws, every other operation of the
   * store throws, except `storage`: the in-memory store stays usable, but no
   * change of the store carries a later write to it.
   */
  settle(): Promise<StepStateDelta>;
  /**
   * Advance the connector router from a received inbound message so the
   * step agent's reply path has thread state. Runs the router's pure
   * `route()` then `commit()`; the router owns what each decision does to
   * the thread. The settle's change carries the advanced connector state
   * from the router, and a respawn restore re-seeds the router from the
   * commit. Called before the step's send so `composeReply()` can compose a
   * threaded reply.
   * A start or continue sets the router's turn mode to `thread`. A
   * passthrough message leaves the thread unchanged and sets the turn mode
   * to `passthrough`, with its sender as the reply target. The router holds
   * the turn mode in memory until `parkTurn` files it.
   */
  seedInbound(message: InboundMessage): Promise<void>;
  /**
   * Mark the start of a step agent turn (the router's `beginTurn`). A turn
   * that resumes the approval gate `turn.resume` takes the turn mode
   * `parkTurn` filed under that correlation id and removes the filed
   * mode. Any other turn sets the turn mode to `none`, so a turn that seeds
   * no mail replies to nobody: not to an earlier passthrough sender, and not
   * on the thread. Called before `seedInbound` on every step turn.
   */
  beginTurn(turn: { resume?: string }): Promise<void>;
  /**
   * Park the current turn on the approval gate `correlationId` (the
   * router's `parkTurn`): file the turn mode under that id. The settle's
   * change carries it from the router, so the approval resume answers the
   * same mail, also after a child respawn. A turn that answers no mail files
   * nothing.
   */
  parkTurn(correlationId: string): Promise<void>;
  /**
   * Whether the current turn answers mail (the router's
   * `turnAnswersMail`): its input was mail, or it resumes a parked turn
   * whose input was mail.
   */
  turnAnswersMail(): boolean;
  /**
   * Produce the threading headers for a reply (the router's
   * `composeReply`): to the turn's passthrough sender when a passthrough
   * seed set one, and on the active connector thread when a start or
   * continue seed set the mode. Returns `null` when the passthrough sender
   * has no address. Throws `TurnAnswersNoMailError` when the turn answers
   * no mail, and `NoActiveConnectorThreadError` when a thread turn has no
   * active thread. The step invoker reads this to address the reply
   * of its turn.
   */
  composeReply(): ConnectorReplyParts | null;
  /**
   * Advance the connector thread after a reply was sent. Forwards to the
   * router's `onReplySent`, which makes the sent reply the parent of the
   * next one: `lastMessageId` becomes its Message-ID, so the next inbound
   * continuation matches, and `lastReferences` becomes `references`, the
   * chain it carried. A reply to a passthrough sender leaves the thread
   * unchanged. The settle's change takes the advance from the router.
   * Called by the step invoker after the outbound send of its turn's reply
   * settles. Throws `TurnAnswersNoMailError` when the turn answers no
   * mail, and `NoActiveConnectorThreadError` when a thread turn has no active
   * thread -- advancing outbound state has no meaning without a seeded
   * thread. Such a throw leaves the thread as it was.
   */
  onReplySent(
    receipt: SendReceipt,
    references: readonly string[],
  ): Promise<void>;
}

export function createDurableConversationStore(
  opts: DurableConversationStoreOpts,
): DurableConversationStore {
  // The router owns the connector state: the settle's change and the
  // in-memory store's `load` both read it from here.
  const connectorRouter = createConnectorRouter({
    ownAddress: opts.mailboxAddress,
  });

  const statePrefix = workflowRunStepStatePrefix(opts.runId, opts.stepId);
  const memory = createMemoryContextStore({
    substrate: opts.substrate,
    workflowRunRepoId: opts.workflowRunRepoId,
    workflowRunRef: opts.workflowRunRef,
    principal: opts.principal,
    stateDir: statePrefix,
    stepId: opts.stepId,
    connectorState: () => connectorRouter.snapshot(),
    onCommit: (cycle) => serializeStateOp(() => writeLoopEntry(cycle)),
  });

  const entriesDir = `${statePrefix}${STEP_STATE_ENTRIES_DIR}`;
  const stamped = { invocation: opts.lifetime.invocation };
  // The first write of the invocation deletes every entry numbered above
  // this one: the unsettled entries after the last base, or every entry
  // (`-1`) over a rolled-back conversation. `null` once a write succeeded.
  let deleteAbove: number | null = null;
  // The rolled-back state the store continues, which the first write adds
  // as a base before its own entry. `null` when the store continues the
  // committed state as it is, and once a write succeeded.
  let rolledBase: StepStateEntryContent | null = null;

  // The turn count at the start of the current logical turn, which the
  // change records as `parkedTurnStart` when the turn parked on an approval.
  // An approval resume continues the turn it resumes, so it keeps the start.
  // `null` until a restore sets it.
  let turnStart: number | null = null;

  // The number of turns the written entries hold. A write adds only
  // `turns.slice(writtenTurnCount)`, which keeps each entry O(1) in the turn
  // count. It advances only after a write succeeds.
  let writtenTurnCount = 0;
  // The keys of the spills a write already put.
  const writtenSpills = new Set<string>();
  // Set when a loop write fails. The write can have landed although it
  // reported a failure, so the settle refuses to record the turn again.
  let loopWriteFailed = false;

  // Set by `settle`. The invocation has ended, so every later operation
  // other than `storage` throws.
  let closed = false;

  function throwIfClosed(): void {
    if (closed) {
      throw new Error(
        `sidecar conversation-state: the store for ${opts.stepId} settled, so it refuses every later state operation`,
      );
    }
  }

  // Serialize the store's state operations. `restoreFromSubstrate` sets the
  // state above and `settle` reads it. A single per-instance tail runs every
  // such op one-at-a-time regardless of entry point, so the settle never
  // reads state an op is still changing. The stored tail swallows rejections
  // so one failed op does not poison the chain, while each caller still
  // observes its own op's result (or rejection) through the returned
  // promise.
  let stateOpTail: Promise<unknown> = Promise.resolve();
  function serializeStateOp<T>(op: () => Promise<T>): Promise<T> {
    const guarded = (): Promise<T> => {
      throwIfClosed();
      return op();
    };
    const result = stateOpTail.then(guarded, guarded);
    stateOpTail = result.then(
      () => undefined,
      () => undefined,
    );
    return result;
  }

  function restoreFromSubstrate(): Promise<boolean> {
    return serializeStateOp(runRestore);
  }

  function settle(): Promise<StepStateDelta> {
    return serializeStateOp(async () => {
      try {
        if (loopWriteFailed) {
          throw new Error(
            `sidecar conversation-state: a loop entry write for ${opts.stepId} failed, so the store refuses to settle the turn`,
          );
        }
        return entriesChange(pendingWrite());
      } finally {
        closed = true;
      }
    });
  }

  function seedInbound(message: InboundMessage): Promise<void> {
    return serializeStateOp(() => runSeed(message));
  }

  function beginTurn(turn: { resume?: string }): Promise<void> {
    return serializeStateOp(() => runBeginTurn(turn));
  }

  function parkTurn(correlationId: string): Promise<void> {
    return serializeStateOp(() => runParkTurn(correlationId));
  }

  function turnAnswersMail(): boolean {
    throwIfClosed();
    return connectorRouter.turnAnswersMail();
  }

  function composeReply(): ConnectorReplyParts | null {
    throwIfClosed();
    return connectorRouter.composeReply();
  }

  function onReplySent(
    receipt: SendReceipt,
    references: readonly string[],
  ): Promise<void> {
    return serializeStateOp(() => runReplySent(receipt, references));
  }

  function openCommittedReads(): Promise<CommittedReads | null> {
    return opts.substrate.openCommittedReads(
      opts.principal,
      opts.workflowRunRepoId,
      opts.workflowRunRef,
    );
  }

  /**
   * The state this store continues from its key's committed state, or
   * `null` when it continues none. An invocation continues the state it
   * stamped as it is; that is a resume of the invocation, such as an
   * approval resume. Any other invocation continues the committed
   * conversation with the pending operations and parked reply targets of the
   * invocation that wrote it dropped, since they name gates only that
   * invocation can resume. When that invocation's last turn parked on an
   * approval, the conversation is rolled back to the start of that turn: the
   * park was never answered, and a turn left on a tool call with no result
   * cannot be continued. A later attempt of the same run and step is never
   * continued over.
   *
   * This relies on two invocations of one key never settling at the same
   * time: onTrigger drives one body at a time, loop iterations and map items
   * run in sequence, and a retry starts after the failure it retries.
   */
  function continuedState(
    committed: ReconstructedStepState | null,
  ): ContinuedState | null {
    if (committed === null) return committed;
    const { parkedTurnStart } = committed;
    if (
      parkedTurnStart !== undefined &&
      parkedTurnStart > committed.turns.length
    ) {
      throw new Error(
        `sidecar conversation-state: ${statePrefix} records a parked turn starting at turn ${String(parkedTurnStart)}, past its ${String(committed.turns.length)} turns; refusing to restore corrupt step state`,
      );
    }
    const own = opts.lifetime.invocation;
    const stamp = committed.invocation;
    if (isSameStepStateInvocation(stamp, own)) return committed;
    if (
      stamp.runId === own.runId &&
      stamp.stepId === own.stepId &&
      stamp.attempt > own.attempt
    ) {
      throw new Error(
        `sidecar conversation-state: ${statePrefix} holds attempt ${String(stamp.attempt)} of step ${stamp.stepId} in run ${stamp.runId}, later than attempt ${String(own.attempt)}; refusing to replace it`,
      );
    }
    return rollBack(committed);
  }

  async function runRestore(): Promise<boolean> {
    const reads = await openCommittedReads();
    const committed =
      reads === null
        ? null
        : await reconstructCommitted(reads, statePrefix, opts.stepId);
    const continued = continuedState(committed);
    if (continued !== null && continued !== committed) {
      deleteAbove = -1;
      rolledBase = {
        turns: continued.turns,
        metadata: {
          pendingOperations: continued.pendingOperations,
          tokenUsage: continued.tokenUsage,
          connectorState: continued.connectorState,
          parkedReplyTargets: continued.parkedReplyTargets,
          ...stamped,
        },
      };
    } else {
      deleteAbove = committed?.baseNumber ?? -1;
      rolledBase = null;
    }
    writtenTurnCount = continued?.turns.length ?? 0;
    // The seed applies only when the store continues no committed state.
    // Its turns are not yet the step's own state, so the change carries them
    // along with the step's first turn.
    const seed =
      continued !== null || reads === null
        ? null
        : await readCommittedStepStateSeed(reads, opts.runId, opts.stepId);
    const seeded: StepStateContent | null =
      seed === null
        ? null
        : { ...seed, pendingOperations: [], parkedReplyTargets: {} };
    turnStart = startOfTurn(continued ?? seeded);
    load(
      continued ??
        seeded ?? {
          turns: [],
          pendingOperations: [],
          tokenUsage: emptyTokenUsage(),
          connectorState: null,
          parkedReplyTargets: {},
        },
    );
    return continued !== null || seeded !== null;
  }

  /**
   * Seed the in-memory store with a conversation, so the reactor's `load()`
   * reads it, and the router with its connector state and parked reply
   * targets, so the next connector op starts from the restored state.
   */
  function load(state: StepStateContent): void {
    memory.seed({
      turns: state.turns,
      pendingOperations: state.pendingOperations,
      tokenUsage: state.tokenUsage,
    });
    connectorRouter.restore(state.connectorState);
    connectorRouter.restoreParkedReplyTargets(state.parkedReplyTargets);
  }

  /**
   * The change that adds `entries` from `n = max + 1` on, where `max` is the
   * largest entry number of the parent tree, and puts `spills`. It also
   * deletes the entries the first write of the invocation deletes (see
   * `deleteAbove`). The parent tree holds the entries this store restored
   * from, because the supervisor is the single writer and two invocations
   * of one key never run at the same time (see `continuedState`). The run
   * store checks the seq of a settle's run event against the parent, which
   * catches only a commit to the same run's log since the restore. An entry
   * of the inference loop rides no run event, so nothing checks it.
   */
  function entriesChange(write: PendingWrite): StepStateDelta {
    const drop = deleteAbove;
    return {
      changedPathPrefixes: [statePrefix],
      compute: async (prior) => {
        const listNames = async (path: string) =>
          (await prior.listDirOids(path)).map((entry) => entry.name);
        const n =
          ((await maxStepStateEntryNumber(listNames, entriesDir)) ?? -1) + 1;
        const deletes: string[] = [];
        if (drop !== null) {
          for (const bucket of await listNames(entriesDir)) {
            if (Number.parseInt(bucket, 10) < stepStateEntryBucket(drop + 1)) {
              continue;
            }
            for (const file of await listNames(`${entriesDir}/${bucket}`)) {
              const m = STEP_STATE_ENTRY_FILE_RE.exec(file)?.[1];
              if (m !== undefined && Number.parseInt(m, 10) > drop) {
                deletes.push(`${entriesDir}/${bucket}/${file}`);
              }
            }
          }
        }
        const puts: Record<string, string | Uint8Array> = { ...write.spills };
        write.entries.forEach((entry, i) => {
          puts[stepStateEntryPath(statePrefix, n + i)] =
            serializeStepStateEntry(entry.turns, entry.metadata, entry.cycle);
        });
        return { puts, deletes };
      },
    };
  }

  /**
   * What the next write adds: the rolled-back base the first write adds,
   * then an entry with the turns since the last write, the full metadata
   * and `cycle`, and the spills no write put yet. Without `cycle` the entry
   * is a base. Every write adds one entry, even a turnless one, so metadata
   * advanced without a new turn is still durable.
   */
  function pendingWrite(cycle?: CycleRecord): PendingWrite {
    if (turnStart === null) {
      throw new Error(
        `sidecar conversation-state: the store for ${opts.stepId} wrote before it restored`,
      );
    }
    const storeMetadata = memory.metadata();
    const spills: Record<string, Uint8Array> = {};
    const spillKeys: string[] = [];
    for (const [key, bytes] of memory.spills()) {
      if (writtenSpills.has(key)) continue;
      const spillPath = stepStateSpillPath(statePrefix, key);
      if (spillPath === null) {
        throw new Error(
          `sidecar conversation-state: the store for ${opts.stepId} holds a spill whose key ${JSON.stringify(key)} is not a content hash`,
        );
      }
      spills[spillPath] = bytes;
      spillKeys.push(key);
    }

    // A pending approval gate carries the call it re-runs
    // (`suspendedCall`); an async-tool marker does not. Only a park on a gate
    // records where its turn started, so another invocation can roll it back.
    const parkedOnGate = storeMetadata.pendingOperations.some(
      (op) => op.suspendedCall !== undefined,
    );
    // The router owns the connector state.
    const metadata: StepStateMetadata = {
      ...storeMetadata,
      connectorState: connectorRouter.snapshot(),
      parkedReplyTargets: connectorRouter.parkedReplyTargets(),
      ...stamped,
      ...(parkedOnGate ? { parkedTurnStart: turnStart } : {}),
    };
    const entry: StepStateEntryContent = {
      turns: memory.turns().slice(writtenTurnCount),
      metadata,
      ...(cycle !== undefined ? { cycle } : {}),
    };
    return {
      entries: rolledBase === null ? [entry] : [rolledBase, entry],
      spills,
      spillKeys,
      turnCount: writtenTurnCount + entry.turns.length,
    };
  }

  /**
   * Add the entry of one commit of the inference loop, with its cycle
   * record, before the commit resolves. A failure rejects the commit, which
   * fails the turn, and the settle then refuses to record the turn, so the
   * store writes nothing more of it.
   */
  async function writeLoopEntry(cycle: CycleRecord): Promise<void> {
    const write = pendingWrite(cycle);
    const change = entriesChange(write);
    try {
      await opts.substrate.writeTreeDelta(
        opts.principal,
        opts.workflowRunRepoId,
        opts.workflowRunRef,
        {
          changedPathPrefixes: new Set(change.changedPathPrefixes),
          computeDelta: async (_parentCommitSha, prior) =>
            change.compute(prior),
          message: `add an inference loop entry (${String(write.turnCount - writtenTurnCount)} turn(s)) for ${opts.stepId}`,
        },
      );
    } catch (cause) {
      loopWriteFailed = true;
      throw cause;
    }
    writtenTurnCount = write.turnCount;
    deleteAbove = null;
    rolledBase = null;
    for (const key of write.spillKeys) writtenSpills.add(key);
  }

  // Classify an inbound message, treating a `route()` throw as passthrough.
  // The router throws when the speaker (the authenticated sender, else
  // `message.headers.from`) is not a parseable bare addr-spec; per the router contract that is a passthrough (deliver the
  // message to the agent -- the caller's send is separate -- but do not
  // advance the thread), not a programmer error, so it must not fail the
  // seed. A synthesized passthrough decision names no sender, so its commit
  // leaves the turn with no reply address.
  function routeOrPassthrough(message: InboundMessage): RouteDecision {
    try {
      return connectorRouter.route(message);
    } catch (cause) {
      logger.warn`connector route for ${opts.stepId} could not parse the inbound sender; leaving the thread unadvanced: ${cause instanceof Error ? cause.message : String(cause)}`;
      return { kind: "passthrough" };
    }
  }

  async function runSeed(message: InboundMessage): Promise<void> {
    connectorRouter.commit(routeOrPassthrough(message));
  }

  // The router's removal of a resumed turn's filed mode reaches the
  // substrate only with this turn's change, so a child respawn before that
  // change commits restores the mode still filed.
  //
  // A turn that is not an approval resume starts a new logical turn at the
  // store's current turn count; an approval resume continues the turn that
  // parked, so it keeps that turn's start.
  async function runBeginTurn(turn: { resume?: string }): Promise<void> {
    if (turn.resume === undefined) {
      turnStart = memory.turns().length;
    }
    connectorRouter.beginTurn(turn);
  }

  async function runParkTurn(correlationId: string): Promise<void> {
    connectorRouter.parkTurn(correlationId);
  }

  // `onReplySent` throws when the turn answers no mail or when no thread is
  // active, which fails the reply's settlement in its persist phase rather
  // than recording a phantom advance.
  async function runReplySent(
    receipt: SendReceipt,
    references: readonly string[],
  ): Promise<void> {
    connectorRouter.onReplySent(receipt, references);
  }

  return {
    storage: memory,
    restoreFromSubstrate,
    settle,
    seedInbound,
    beginTurn,
    parkTurn,
    turnAnswersMail,
    composeReply,
    onReplySent,
  };
}

type CommittedStepStateArgs = {
  substrate: RepoStore;
  workflowRunRepoId: RepoId;
  workflowRunRef: string;
  principal: Principal;
  /** The deployment's top-level run, whose `steps/` holds the state. */
  runId: string;
  /**
   * The step segment under the run: the key of the step's place
   * (`stepPlaceKey`). A top-level step's key is its step id.
   */
  stepId: string;
};

/**
 * Read a step's committed state from its state directory, without writing.
 * Returns `null` when the step has none.
 */
export async function readStepState(
  args: CommittedStepStateArgs,
): Promise<ReconstructedStepState | null> {
  const reads = await openStepStateReads(args);
  if (reads === null) return null;
  return reconstructCommitted(
    reads,
    workflowRunStepStatePrefix(args.runId, args.stepId),
    args.stepId,
  );
}

function openStepStateReads(
  args: CommittedStepStateArgs,
): Promise<CommittedReads | null> {
  return args.substrate.openCommittedReads(
    args.principal,
    args.workflowRunRepoId,
    args.workflowRunRef,
  );
}

/**
 * Reconstruct the step state under `stateDir` from a committed tree; see
 * `reconstructStepState`. Step state is always read from a commit, never from
 * the working tree the substrate materializes: a write removes and rewrites
 * its prefix in the working tree before it commits, so a crash in between, or
 * a commit that fails, leaves a working tree that matches no commit.
 */
function reconstructCommitted(
  reads: CommittedReads,
  stateDir: string,
  label: string,
): Promise<ReconstructedStepState | null> {
  return reconstructStepState(
    createCommittedStepStateReader(reads, stateDir),
    label,
  );
}

/** The state a store continues, with the start of its parked turn. */
type ContinuedState = StepStateContent & { parkedTurnStart?: number };

/** The content of one entry. Without `cycle` the entry is a base. */
type StepStateEntryContent = {
  turns: readonly unknown[];
  metadata: StepStateMetadata;
  cycle?: CycleRecord;
};

/**
 * The entries one write adds, the spills it puts, by path and by key, and
 * the number of turns the written entries hold once it lands.
 */
type PendingWrite = {
  entries: StepStateEntryContent[];
  spills: Record<string, Uint8Array>;
  spillKeys: string[];
  turnCount: number;
};

/**
 * Roll a committed state back for an invocation that did not write it: drop
 * the pending operations and parked reply targets, and, when the last turn
 * parked on an approval, the turns from that turn's start. The connector
 * state and token usage stay. Returns the state itself when it has nothing
 * to drop, so continuing it appends to the committed history instead of
 * rewriting it.
 */
function rollBack(committed: ReconstructedStepState): ContinuedState {
  if (
    committed.parkedTurnStart === undefined &&
    committed.pendingOperations.length === 0 &&
    Object.keys(committed.parkedReplyTargets).length === 0
  ) {
    return committed;
  }
  return {
    turns: committed.turns.slice(
      0,
      committed.parkedTurnStart ?? committed.turns.length,
    ),
    pendingOperations: [],
    tokenUsage: committed.tokenUsage,
    connectorState: committed.connectorState,
    parkedReplyTargets: {},
  };
}

/** Where the turn a store continues starts. */
function startOfTurn(state: ContinuedState | null): number {
  if (state === null) return 0;
  return state.parkedTurnStart ?? state.turns.length;
}
