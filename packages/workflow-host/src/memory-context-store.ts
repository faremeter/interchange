// The `ContextStore` an inference step's reactor runs against: the step's
// conversation, its metadata and the tool output spills of one invocation,
// held in memory. The step's durable copy is its state in the workflow-run
// repo (`conversation-state.ts`), which seeds this store before the reactor
// loads. Each commit of the reactor hands its cycle record to `onCommit`,
// which makes the commit durable before the commit resolves, and the settle
// of the invocation takes the turns, metadata and spills from the store.
//
// A spill is named by the hash of its bytes (`toolOutputKey`), so a spill
// that the step committed in an earlier invocation reads back from the
// workflow-run repo, also on another host.

import type {
  ConnectorThreadState,
  ContextCommit,
  ContextStore,
} from "@intx/types/context-store";
import {
  emptyTokenUsage,
  type ConversationTurn,
  type TokenUsage,
} from "@intx/types/conversation";
import type { CycleRecord } from "@intx/types/cycle-record";
import type { PersistedPendingOperation } from "@intx/types/reactor";
import type {
  Principal,
  RepoId,
  RepoStore,
} from "@intx/hub-sessions/substrate";
import { stepStateSpillPath } from "@intx/hub-sessions/substrate";

/** The reactor metadata the store holds besides the turns. */
export type MemoryContextMetadata = {
  pendingOperations: PersistedPendingOperation[];
  tokenUsage: TokenUsage;
};

export type MemoryContextStoreOpts = {
  /** The workflow-run substrate the step's committed spills are read from. */
  substrate: RepoStore;
  workflowRunRepoId: RepoId;
  workflowRunRef: string;
  principal: Principal;
  /** The step's state directory, with a trailing slash. */
  stateDir: string;
  /** The key of the step's place (`stepPlaceKey`), for error messages. */
  stepId: string;
  /**
   * Reads the step's connector state from its owner, the step's connector
   * router, so the store holds no copy that can fall behind it.
   */
  connectorState: () => ConnectorThreadState | null;
  /**
   * Make a commit of the reactor durable, with its cycle record. A
   * rejection fails the commit.
   */
  onCommit: (cycle: CycleRecord) => Promise<void>;
};

export interface MemoryContextStore extends ContextStore {
  /**
   * Replace the turns and the metadata, as a restore of the step's
   * committed state does before the reactor loads.
   */
  seed(state: MemoryContextMetadata & { turns: ConversationTurn[] }): void;
  /** The turns the last `writeTurns` wrote, or the seeded turns. */
  turns(): readonly ConversationTurn[];
  /** The metadata the last `writeMetadata` wrote, or the seeded metadata. */
  metadata(): MemoryContextMetadata;
  /** The spills written to the store, keyed by their key. */
  spills(): ReadonlyMap<string, Uint8Array>;
}

export function createMemoryContextStore(
  opts: MemoryContextStoreOpts,
): MemoryContextStore {
  let turns: ConversationTurn[] = [];
  let metadata: MemoryContextMetadata = {
    pendingOperations: [],
    tokenUsage: emptyTokenUsage(),
  };
  const spills = new Map<string, Uint8Array>();
  // The store keeps no history, so a commit is named by its order.
  let commitCount = 0;

  // `key` can come from the model, through a `tool-output:///` URI a tool
  // call names, so a key that is not a content hash names no spill.
  async function readCommittedSpill(key: string): Promise<Uint8Array | null> {
    const spillPath = stepStateSpillPath(opts.stateDir, key);
    if (spillPath === null) return null;
    const reads = await opts.substrate.openCommittedReads(
      opts.principal,
      opts.workflowRunRepoId,
      opts.workflowRunRef,
    );
    if (reads === null) return null;
    const slash = spillPath.lastIndexOf("/");
    const name = spillPath.slice(slash + 1);
    const entry = (await reads.listDir(spillPath.slice(0, slash))).find(
      (candidate) => candidate.name === name && candidate.type === "blob",
    );
    if (entry === undefined) return null;
    return reads.readBlobByOid(entry.oid);
  }

  return {
    async load() {
      return {
        turns: [...turns],
        pendingOperations: [...metadata.pendingOperations],
        tokenUsage: metadata.tokenUsage,
        connectorState: opts.connectorState(),
      };
    },
    setConnectorState() {
      throw new Error(
        `the connector router of step ${JSON.stringify(opts.stepId)} owns its connector state, so its context store refuses a write of it`,
      );
    },
    async writeTurns(next) {
      // A copy, so a later change to the caller's array does not reach the
      // turns the settle takes.
      turns = [...next];
    },
    async writeMetadata(next) {
      metadata = {
        pendingOperations: [...next.pendingOperations],
        tokenUsage: next.tokenUsage,
      };
    },
    async commit({ message, cycle }): Promise<ContextCommit> {
      await opts.onCommit(cycle);
      commitCount += 1;
      return {
        hash: `memory-${String(commitCount)}`,
        message,
        timestamp: Date.now(),
      };
    },
    async writeBlob(key, bytes) {
      if (stepStateSpillPath(opts.stateDir, key) === null) {
        throw new Error(
          `tool output key ${JSON.stringify(key)} is not "sha256-" and 64 lowercase hex characters`,
        );
      }
      spills.set(key, bytes);
    },
    async readBlob(key) {
      const bytes = spills.get(key) ?? (await readCommittedSpill(key));
      if (bytes === null) {
        throw new Error(`Blob not found for key: ${JSON.stringify(key)}`);
      }
      return bytes;
    },
    seed(state) {
      turns = [...state.turns];
      metadata = {
        pendingOperations: [...state.pendingOperations],
        tokenUsage: state.tokenUsage,
      };
    },
    turns() {
      return turns;
    },
    metadata() {
      return metadata;
    },
    spills() {
      return spills;
    },
  };
}
