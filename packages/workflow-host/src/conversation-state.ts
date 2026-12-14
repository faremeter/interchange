// Durable conversation state for agent steps (design §3c, §4 Phase D1).
//
// An agent step's agent holds its multi-turn conversation in the reactor's
// in-memory turn buffer, backed by a per-step isogit `ContextStore` rooted
// per run/attempt. Every agent step builds its agent for each turn and closes
// it when the turn ends, so that local store alone does not carry the
// conversation to the next turn, a child respawn, or a replacement host.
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
// conversation into the agent's local store BEFORE the agent's reactor loads,
// and settles once the turn settles, so a conversational step continues
// across turns, respawns and failover. The settle writes nothing: it returns
// the change that records the turn, and the runtime commits that change in
// the same commit as the run event that records the turn (its
// `StepCompleted`, approval `SignalAwaited`, `StepFailed` or
// `CancelPropagated`). The step's state and the run log therefore never
// disagree about a turn. Many invocations share one key (loop iterations,
// onTrigger events, a childWorkflow step run again, retries), and each
// continues the conversation the last one committed. A turn that fails
// commits nothing, so a retry continues from the last committed turn. The
// committed state is stamped with the invocation that wrote it. An
// invocation continues its own state as it is; any other invocation drops
// the pending operations and parked reply targets, and rolls back a turn
// parked on an approval to that turn's start (`parkedTurnStart`), since only
// the invocation that parked can resume the gate.
//
// The per-attempt local store is working storage only. Each restore loads
// it from the committed state, and nothing reads it back: a turn that a
// crash left there before its change committed is lost, since the run log
// never recorded it.
//
// A step can carry a seed: a snapshot the Hub commits beside its state
// directory for the step to start from. A restore that continues no committed
// state starts from the seed instead, and the first change carries the
// seeded turns as the step's own state. A restore that finds neither starts
// the step with no conversation.
//
// The conversation is committed in the step-state format that
// `@intx/hub-sessions/substrate` defines: append-only entry files, each with
// the turns it adds and the full metadata. A settle's change adds exactly one
// entry, even a turnless one, so metadata advanced without a new turn is
// still durable. A change over a rolled-back conversation (see
// `replacesCommitted`) deletes the entries and adds one that holds every
// turn. Restore reconstructs through the same format module, so it rebuilds
// the exact turn list and metadata the change committed.
//
// Persistence sink. The store keeps its own connector router and persists
// the router's `snapshot()` with the conversation; a restore hands the
// committed connector state to the router's `restore()`. The change commits
// through the proxy substrate with the run events. The supervisor is the
// single writer and serializes every write to the workflow-run ref under a
// per-repo lock.
//
// Commit granularity. The step invoker settles the store once per
// invocation, after the turn settles. The seed and the park advance the
// connector router and the local store, so the turn's change carries them
// with the turn's conversation. The reply advances only the connector
// router: the change takes the connector state from the router.
//
// Defensive: a restore that finds entries but cannot parse them THROWS (a
// lost or corrupt conversation on respawn is a correctness failure, not a
// silently-fresh start). A failed commit of the change fails the run.

import { getLogger } from "@intx/log";
import { emptyCycleRecord } from "@intx/types/cycle-record";
import { createConnectorRouter } from "@intx/harness";
import type { ConnectorReplyParts, RouteDecision } from "@intx/harness";
import type { IsogitStorage } from "@intx/storage-isogit";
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
  workflowRunStepStatePrefix,
} from "@intx/hub-sessions/substrate";
import type { ContextStore } from "@intx/types/context-store";
import type { InboundMessage, SendReceipt } from "@intx/types/mail-transport";
import { emptyTokenUsage } from "@intx/types/conversation";
import type { StepStateDelta } from "@intx/workflow";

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
  /**
   * Local per-agent isogit store root. It must be unique to the
   * invocation, so another invocation, a retried attempt included, never
   * loads an earlier invocation's store and continues from the committed
   * state instead. It is working storage only: each restore loads it from
   * the committed state.
   */
  localStoreDir: string;
  /** Storage the local isogit store lives in. */
  isogit: IsogitStorage;
  /** Commit signer for the local isogit store. */
  signer: (payload: string) => Promise<string>;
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
 * A `ContextStore` for an agent step whose conversation content is
 * durably committed to the workflow-run substrate. The reactor sees a
 * normal `ContextStore` (its per-cycle commits land in the fast local
 * isogit store); `restoreFromSubstrate` reads the conversation from the
 * durable substrate layout into the local store, and `settle` returns the
 * change that records the local store's turn back.
 */
export interface DurableConversationStore {
  /**
   * The store the step's env binds as `storage`: the conversation and
   * connector state.
   */
  readonly storage: ContextStore;
  /**
   * Pull the prior conversation from the substrate (every entry, in order)
   * into the local store so the agent's reactor `load()` sees it.
   * The store continues the committed state, rolled back when another
   * invocation wrote it. A step that continues no committed state starts
   * from its seed, when there is one, and with no conversation when there
   * is none. The restore replaces whatever the local store held. A
   * committed `parkedTurnStart` past the committed turns throws. Called
   * before the agent is built. Returns `false` only when the step starts
   * with no conversation. A read that finds entries or a seed but cannot
   * parse them throws -- a corrupt durable copy is a correctness
   * failure that must not silently start the agent fresh.
   */
  restoreFromSubstrate(): Promise<boolean>;
  /**
   * End the invocation and build the change that records the local store's
   * new turn(s) as one added entry, or, over a rolled-back conversation, as
   * one entry that replaces the committed ones. It writes nothing: the
   * runtime commits the change in the same commit as the event that records
   * the turn. The step invoker settles the store once, after the turn
   * settles and the step's inference loop has closed. The change records the
   * connector state the router holds. A settle before a restore, or while
   * the local store's last checkpoint has failed, throws.
   *
   * After the settle, also one that throws, every other operation of the
   * store throws, except `storage`: the local store stays usable, but no
   * change of the store carries a later write to it.
   */
  settle(): Promise<StepStateDelta>;
  /**
   * Advance the connector router from a received inbound message so the
   * step agent's reply path has thread state. Runs the router's pure
   * `route()` then `commit()`; the router owns what each decision does to
   * the thread. The advanced connector state is flushed into the local
   * store's metadata. The settle's change carries it from the router, and a
   * respawn restore re-seeds the router from the commit. Called before
   * the step agent's send so `composeReply()` can compose a threaded reply.
   * A start or continue sets the router's turn mode to `thread`. A
   * passthrough message leaves the thread unchanged and sets the turn mode
   * to `passthrough`, with its sender as the reply target. The router holds
   * the turn mode in memory until `parkTurn` files it. A metadata write
   * failure surfaces.
   */
  seedInbound(message: InboundMessage): Promise<void>;
  /**
   * Mark the start of a step agent turn (the router's `beginTurn`). A turn
   * that resumes the approval gate `turn.resume` takes the turn mode
   * `parkTurn` filed under that correlation id, and the removal of the
   * filed mode is flushed into the local store's metadata. Any other turn
   * sets the turn mode to `none`, so a turn that seeds no mail replies to
   * nobody: not to an earlier passthrough sender, and not on the thread.
   * Called before `seedInbound` on every step turn. A metadata write
   * failure surfaces.
   */
  beginTurn(turn: { resume?: string }): Promise<void>;
  /**
   * Park the current turn on the approval gate `correlationId` (the
   * router's `parkTurn`): file the turn mode under that id and flush it
   * into the local store's metadata. The settle's change carries it from
   * the router, so the approval resume answers the same mail, also after a
   * child respawn. A turn that answers no mail writes nothing. A metadata
   * write failure surfaces.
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
   * unchanged. The store writes nothing here: the settle's change takes the
   * advance from the router. Called by the step invoker after the outbound send of its turn's
   * reply settles. Throws `TurnAnswersNoMailError` when the turn answers no
   * mail, and `NoActiveConnectorThreadError` when a thread turn has no active
   * thread -- advancing outbound state has no meaning without a seeded
   * thread. Such a throw leaves the thread as it was.
   */
  onReplySent(
    receipt: SendReceipt,
    references: readonly string[],
  ): Promise<void>;
}

export async function createDurableConversationStore(
  opts: DurableConversationStoreOpts,
): Promise<DurableConversationStore> {
  await opts.isogit.normalizedRuntime.fs.mkdir(opts.localStoreDir, {
    recursive: true,
  });
  const baseStorage = await opts.isogit.createIsogitStore(
    opts.localStoreDir,
    opts.signer,
  );

  // The settle's change takes the connector state from the router.
  const connectorRouter = createConnectorRouter({
    ownAddress: opts.mailboxAddress,
  });

  const statePrefix = workflowRunStepStatePrefix(opts.runId, opts.stepId);
  const entriesDir = `${statePrefix}${STEP_STATE_ENTRIES_DIR}`;
  const stamped = { invocation: opts.lifetime.invocation };
  // Set when the change replaces the committed entries with one that holds
  // every turn: the store continues a rolled-back conversation, which the
  // entries do not end in.
  let replacesCommitted = false;

  // The turn count at the start of the current logical turn, which the
  // change records as `parkedTurnStart` when the turn parked on an approval.
  // An approval resume continues the turn it resumes, so it keeps the start.
  // `null` until a restore sets it.
  let turnStart: number | null = null;

  // The number of turns the committed entries hold. The change adds only
  // `turns.slice(committedTurnCount)`, which keeps each entry O(1) in the
  // turn count.
  let committedTurnCount = 0;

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
  // state above and `settle` reads it, and the connector ops write the local
  // store's metadata that the settle reads. A single per-instance tail runs
  // every such op one-at-a-time regardless of entry point, so the settle
  // never reads state an op is still changing. The stored tail swallows
  // rejections so one failed op does not poison the chain, while each caller
  // still observes its own op's result (or rejection) through the returned
  // promise.
  //
  // This does NOT address the reactor-vs-settle peek-snapshot window
  // documented on `buildChange` below (nothing must append to the reactor's
  // turn array between its last writeTurns and the settle's peekTurns) --
  // that is a different concurrency axis and is out of scope here.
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
        return await buildChange();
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
    committedTurnCount = committed?.turns.length ?? 0;
    replacesCommitted = continued !== committed;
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
    // Writing the state back re-seeds the store's turn snapshot and
    // connector buffer, which a fresh store instance starts without. It
    // replaces what the local store holds, so the change builds only on the
    // state restored here.
    if (continued !== null) {
      await loadIntoLocalStore(
        continued,
        `restore conversation for ${opts.stepId} from substrate`,
      );
      return true;
    }
    if (seeded !== null) {
      await loadIntoLocalStore(seeded, `start ${opts.stepId} from its seed`);
      return true;
    }
    await loadIntoLocalStore(
      {
        turns: [],
        pendingOperations: [],
        tokenUsage: emptyTokenUsage(),
        connectorState: null,
        parkedReplyTargets: {},
      },
      `start ${opts.stepId} with no conversation`,
    );
    return false;
  }

  /**
   * Write a conversation into the local store's working tree and commit, so
   * the agent's reactor `load()` reads it. `setConnectorState` and
   * `setParkedReplyTargets` buffer the connector state and the parked reply
   * targets for the metadata write; the router takes both so the next
   * connector op starts from the restored state.
   */
  async function loadIntoLocalStore(
    state: StepStateContent,
    message: string,
  ): Promise<void> {
    baseStorage.setConnectorState(state.connectorState);
    baseStorage.setParkedReplyTargets(state.parkedReplyTargets);
    connectorRouter.restore(state.connectorState);
    connectorRouter.restoreParkedReplyTargets(state.parkedReplyTargets);
    await baseStorage.writeMetadata({
      pendingOperations: state.pendingOperations,
      tokenUsage: state.tokenUsage,
    });
    await baseStorage.writeTurns(state.turns);
    await baseStorage.commit({ message, cycle: emptyCycleRecord() });
  }

  /**
   * The change that adds the entry `n = max + 1`, where `max` is the largest
   * entry number of the parent tree. A replace also deletes every entry of
   * the parent tree: each bucket other than the bucket of `n` whole, and the
   * entries of that bucket one by one, since a delta cannot put a file under
   * a directory it deletes. The parent tree holds the entries this store
   * restored from, because two invocations of one key never settle at the
   * same time (see `continuedState`). The run store checks the seq of the
   * run event against the parent, which catches only a commit to the same
   * run's log since the restore.
   */
  function entryChange(
    turns: readonly unknown[],
    metadata: StepStateMetadata,
    replace: boolean,
  ): StepStateDelta {
    return {
      changedPathPrefixes: [`${entriesDir}/`],
      compute: async (prior) => {
        const listNames = async (path: string) =>
          (await prior.listDirOids(path)).map((entry) => entry.name);
        const n =
          ((await maxStepStateEntryNumber(listNames, entriesDir)) ?? -1) + 1;
        const deletes: string[] = [];
        if (replace) {
          const ownBucket = String(stepStateEntryBucket(n));
          for (const bucket of await listNames(entriesDir)) {
            const bucketDir = `${entriesDir}/${bucket}`;
            if (bucket !== ownBucket) {
              deletes.push(`${bucketDir}/`);
              continue;
            }
            for (const file of await listNames(bucketDir)) {
              deletes.push(`${bucketDir}/${file}`);
            }
          }
        }
        return {
          puts: {
            [stepStateEntryPath(statePrefix, n)]: serializeStepStateEntry(
              turns,
              metadata,
            ),
          },
          deletes,
        };
      },
    };
  }

  async function buildChange(): Promise<StepStateDelta> {
    if (turnStart === null) {
      throw new Error(
        `sidecar conversation-state: the store for ${opts.stepId} settled before it restored`,
      );
    }
    // After a failed local checkpoint the files lag the agent's state, and
    // the change would record that older state as this turn's.
    if (baseStorage.hasFailedCheckpoint()) {
      throw new Error(
        `sidecar conversation-state: the local store for ${opts.stepId} failed its last checkpoint, so its state cannot be settled`,
      );
    }

    // Slice the new turns from the reactor's in-memory array (retained
    // by the local single-writer store at the last writeTurns) instead
    // of re-reading and re-parsing the whole turns.jsonl; only the bounded
    // metadata.json is read from disk. This rests on a sequencing invariant
    // the store cannot enforce: nothing mutates the reactor's turn array
    // between its last writeTurns and this read. The settle runs after the
    // step's inference loop has closed, and the reactor only appends inside a
    // cycle (each ending in writeTurns), so peekTurns() equals the on-disk
    // state here.
    const turns = baseStorage.peekTurns().slice();
    const localMetadata = await baseStorage.loadMetadata();

    // A pending approval gate carries the call it re-runs
    // (`suspendedCall`); an async-tool marker does not. Only a park on a gate
    // records where its turn started, so another invocation can roll it back.
    const parkedOnGate = localMetadata.pendingOperations.some(
      (op) => op.suspendedCall !== undefined,
    );
    // The router owns the connector state. The local metadata does not hold
    // a sent reply's thread advance (see `runReplySent`).
    const metadata = {
      ...localMetadata,
      connectorState: connectorRouter.snapshot(),
      parkedReplyTargets: connectorRouter.parkedReplyTargets(),
      ...stamped,
      ...(parkedOnGate ? { parkedTurnStart: turnStart } : {}),
    };

    // One entry per settle -- even when the turn added no turns -- so a
    // settle that adds no turn still records its metadata (token usage,
    // pending operations, connector state).
    return replacesCommitted
      ? entryChange(turns, metadata, true)
      : entryChange(turns.slice(committedTurnCount), metadata, false);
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

  // Advance the connector router from a received inbound message and flush
  // the resulting connector state into the local store's metadata. The
  // settle's change takes the connector state from the router. The write
  // preserves the reactor's staged pendingOperations / tokenUsage -- a seed
  // advances only connectorState.
  // A passthrough commit sets only the router's in-memory turn mode and
  // leaves the thread unchanged, so it writes nothing.
  async function runSeed(message: InboundMessage): Promise<void> {
    const decision = routeOrPassthrough(message);
    connectorRouter.commit(decision);
    if (decision.kind === "passthrough") return;
    await writeConnectorMetadata(`seed connector thread for ${opts.stepId}`);
  }

  // An approval resume removes the turn mode its parked turn filed, so
  // the removal is flushed the same way `runSeed` flushes a thread advance.
  // It reaches the substrate with this turn's settle, so a child respawn
  // before that commit restores the mode still filed.
  //
  // A turn that is not an approval resume starts a new logical turn at the
  // store's current turn count; an approval resume continues the turn that
  // parked, so it keeps that turn's start.
  async function runBeginTurn(turn: { resume?: string }): Promise<void> {
    if (turn.resume === undefined) {
      turnStart = baseStorage.peekTurns().length;
    }
    if (!connectorRouter.beginTurn(turn)) return;
    await writeConnectorMetadata(`resume parked turn mode for ${opts.stepId}`);
  }

  async function runParkTurn(correlationId: string): Promise<void> {
    if (!connectorRouter.parkTurn(correlationId)) return;
    await writeConnectorMetadata(`park turn mode for ${opts.stepId}`);
  }

  // Flush the router's connector state and parked turn modes into the
  // local store's metadata and commit it. The write preserves the reactor's
  // staged pendingOperations / tokenUsage.
  async function writeConnectorMetadata(message: string): Promise<void> {
    const metadata = await baseStorage.loadMetadata();
    baseStorage.setConnectorState(connectorRouter.snapshot());
    baseStorage.setParkedReplyTargets(connectorRouter.parkedReplyTargets());
    await baseStorage.writeMetadata({
      pendingOperations: metadata.pendingOperations,
      tokenUsage: metadata.tokenUsage,
    });
    await baseStorage.commit({ message, cycle: emptyCycleRecord() });
  }

  // Advance the connector thread after a reply was sent. `onReplySent` makes
  // the reply the thread's parent. The store does not write: the reply went
  // out, so its turn must commit, and a failed local write would stop the
  // settle. The settle's change takes the advance from the router.
  // `onReplySent` throws when the turn answers no mail or when no thread is
  // active, which fails the reply's settlement in its persist phase rather
  // than persisting a phantom advance.
  async function runReplySent(
    receipt: SendReceipt,
    references: readonly string[],
  ): Promise<void> {
    connectorRouter.onReplySent(receipt, references);
  }

  return {
    storage: baseStorage,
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
