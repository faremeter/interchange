import { type } from "arktype";
import type { TransformRecord } from "./context-strategy";
import type {
  AssistantTurn,
  ConversationTurn,
  TokenUsage,
} from "./conversation";
import type { PersistedPendingOperation } from "./reactor";

// ---------------------------------------------------------------------------
// Context Store (INFERENCE.md § Context Management › Context Store,
//                ARCHITECTURE.md § Change History)
// ---------------------------------------------------------------------------

/**
 * A named commit point in the context store. Corresponds to a git commit.
 *
 * (ARCHITECTURE.md § Change History › Named Checkpoints)
 */
export type ContextCommit = {
  hash: string;
  message: string;
  timestamp: number;
  parentHash?: string;
};

/**
 * The state of an active connector thread. The connector is one durable
 * thread per agent; participants accumulate as they speak. Persisted
 * alongside the conversation context so the thread survives sidecar
 * restarts.
 *
 * `replyTo` is the most recent speaker — the primary recipient (`to`)
 * on the next outbound reply. `cc` is every other participant who has
 * spoken on the thread, deduplicated, in arrival order — they ride as
 * `cc` on the next outbound reply so everyone stays in the loop.
 * `addressed` is every recipient that a message which started or continued
 * the thread named in `To` or `Cc`, other than the agent, deduplicated.
 * An addressed recipient can join the thread by speaking on it, but it is
 * not on outbound mail until it does. It is absent when empty, and in
 * state persisted before the field existed.
 * `subject` is set when the thread starts and preserved for its life.
 * The parent of the next thread reply is the most recent message on the
 * thread in either direction. `lastMessageId` is its Message-ID, absent
 * when it named none. `lastReferences` is its References chain, so the
 * reply's References is `lastReferences` followed by `lastMessageId`, when
 * present (RFC 5322 3.6.4). It is absent when that chain is empty, and in
 * state persisted before the field existed.
 *
 * Defined as an arktype so the wire layer (sidecar↔hub frames) and
 * other parsing boundaries can validate snapshots without
 * re-declaring the shape.
 */
export const ConnectorThreadState = type({
  "threadRoot?": "string",
  "lastMessageId?": "string",
  "lastReferences?": "string[]",
  replyTo: "string",
  cc: "string[]",
  "addressed?": "string[]",
  "subject?": "string",
});
export type ConnectorThreadState = typeof ConnectorThreadState.infer;

/**
 * The threading headers for a connector reply. The caller composes the
 * full outbound message by adding its own `content` and `type` fields.
 *
 * `inReplyTo` is the Message-ID of the parent, the message the reply
 * answers. It is absent when the parent named no id. `references` is the
 * full References chain for the reply: the parent's References followed by
 * `inReplyTo`, when present (RFC 5322 3.6.4). It is absent when that chain
 * is empty.
 */
export const ConnectorReplyParts = type({
  to: "string",
  cc: "string[]",
  "inReplyTo?": "string",
  "references?": "string[]",
  "subject?": "string",
});
export type ConnectorReplyParts = typeof ConnectorReplyParts.infer;

/**
 * The mail that an agent turn parked on an approval gate answers, kept
 * until the approval resumes the turn. `{ mode: "thread" }` is a turn that
 * answers the connector thread. `{ parts }` is a turn that answers a
 * passthrough message: its reply goes to `parts`. `parts` is `null` when
 * that message had no sender address: the resumed turn then sends no
 * reply, and does not reply on the thread.
 */
export const ParkedReplyTarget = type({
  "+": "reject",
  parts: ConnectorReplyParts.or("null"),
}).or({ "+": "reject", mode: "'thread'" });
export type ParkedReplyTarget = typeof ParkedReplyTarget.infer;

/** Parked reply targets, keyed by the correlation id of the parked gate. */
export const ParkedReplyTargets = type({
  "[string]": ParkedReplyTarget,
});
export type ParkedReplyTargets = typeof ParkedReplyTargets.infer;

/**
 * The reply target of an agent turn, kept while the turn can still reply.
 * A `thread` target answers the connector thread: `parts` is the thread
 * reply as it stood when the turn's message was applied, updated by each
 * reply the turn sent. `current` is `true` when no other start, continue
 * or restore was applied after that message, so the turn's next reply
 * still becomes the thread's parent. A `passthrough` target answers a
 * passthrough message: `parts` is `null` when that message had no sender
 * address, and the turn then sends no reply.
 */
export const TurnReplyTarget = type({
  "+": "reject",
  kind: "'thread'",
  parts: ConnectorReplyParts,
  current: "boolean",
}).or({
  "+": "reject",
  kind: "'passthrough'",
  parts: ConnectorReplyParts.or("null"),
});
export type TurnReplyTarget = typeof TurnReplyTarget.infer;

/** Turn reply targets, keyed by turn id. */
export const TurnReplyTargets = type({
  "[string]": TurnReplyTarget,
});
export type TurnReplyTargets = typeof TurnReplyTargets.infer;

/**
 * Persists the reply targets of an agent's turns across a restart. Kept off
 * `ContextStore` because only a caller that binds a reply target to each
 * turn uses it.
 */
export interface TurnReplyTargetStore {
  /**
   * Buffer the turn reply targets for the next `writeMetadata`, the same
   * way `setConnectorState` buffers the connector state. The buffer does
   * not start from the persisted targets: a `writeMetadata` with nothing
   * buffered writes none.
   */
  setTurnReplyTargets(targets: TurnReplyTargets): void;

  /**
   * Read the turn reply targets from the metadata that `load` reads.
   * Returns none when the metadata holds none.
   */
  loadTurnReplyTargets(signal?: AbortSignal): Promise<TurnReplyTargets>;
}

/**
 * The context store interface. Implementations back the store with git
 * (filesystem, in-memory, or virtual) depending on the execution environment.
 * The reactor accepts any implementation that satisfies this interface.
 *
 * The store holds the turn history and reactor metadata. Forking creates
 * a git branch. Compaction commits the compacted history.
 *
 * (INFERENCE.md § Context Management › Context Store)
 */
export interface ContextStore {
  /**
   * Load the current turn history and reactor metadata from the store.
   * Called during reactor initialization.
   */
  load(signal?: AbortSignal): Promise<{
    turns: ConversationTurn[];
    pendingOperations: PersistedPendingOperation[];
    tokenUsage: TokenUsage;
    connectorState: ConnectorThreadState | null;
  }>;

  /**
   * Buffer connector thread state for the next commit. The harness calls
   * this before each checkpoint so that connector state is persisted
   * atomically with the conversation context.
   */
  setConnectorState(state: ConnectorThreadState | null): void;

  /**
   * Commit whatever currently lives in the working tree, using the supplied
   * commit message. The reactor's per-cycle checkpoint routes through this
   * overload after writing the per-cycle files via `writeTurns`,
   * `writePrompt`, `writeResponse`, `writeManifest`, and any `writeBlob`
   * calls produced by transforms.
   */
  commit(
    options: { message: string },
    signal?: AbortSignal,
  ): Promise<ContextCommit>;

  /**
   * Create a branch for a fork operation. The branch starts from the current
   * HEAD commit.
   */
  branch(name: string, signal?: AbortSignal): Promise<void>;

  /**
   * List recent commits. Used by the agent's history query tools.
   */
  log(limit?: number, signal?: AbortSignal): Promise<ContextCommit[]>;

  /**
   * Read the turn history at a specific commit hash. Used for history
   * inspection and rollback.
   */
  readAt(hash: string, signal?: AbortSignal): Promise<ConversationTurn[]>;

  /**
   * Write an opaque blob to the working tree under `tool-output/`. Used by
   * `ToolResultTransform`s that spill oversized payloads out of the inline
   * conversation. The file is staged at the next `commit({ message })`.
   *
   * `key` is sanitized for filesystem safety; callers should pass the tool
   * call id. `contentType` selects a file extension when known.
   */
  writeBlob(
    key: string,
    bytes: Uint8Array,
    contentType?: string,
    signal?: AbortSignal,
  ): Promise<void>;

  /**
   * Read a blob previously written via `writeBlob`. Throws if no blob with
   * that key exists.
   */
  readBlob(key: string, signal?: AbortSignal): Promise<Uint8Array>;

  /**
   * Overwrite `prompt.jsonl` with the materialized prompt for the current
   * inference cycle. One `ConversationTurn` per line. Staged at the next
   * `commit({ message })`.
   */
  writePrompt(turns: ConversationTurn[], signal?: AbortSignal): Promise<void>;

  /**
   * Overwrite `response.jsonl` with the assistant turn returned for the
   * current cycle. Single-line JSONL for consistency with the per-cycle file
   * conventions. Staged at the next `commit({ message })`.
   */
  writeResponse(turn: AssistantTurn, signal?: AbortSignal): Promise<void>;

  /**
   * Overwrite `manifest.jsonl` with the ordered transform records produced
   * for the current cycle. One `TransformRecord` per line. Staged at the
   * next `commit({ message })`.
   */
  writeManifest(
    records: TransformRecord[],
    signal?: AbortSignal,
  ): Promise<void>;

  /**
   * Overwrite `turns.jsonl` with the durable conversation history. One
   * `ConversationTurn` per line. Staged at the next `commit({ message })`.
   */
  writeTurns(turns: ConversationTurn[], signal?: AbortSignal): Promise<void>;

  /**
   * Overwrite `metadata.json` with non-turn-shaped reactor state needed for
   * restart: pending async operations and cumulative token usage. The store
   * combines this with the most recently buffered connector state (from
   * `setConnectorState`) and writes the merged payload. Staged at the next
   * `commit({ message })`. It takes the persisted shape that `load` returns,
   * so a caller can write back the operations it loaded without a change.
   */
  writeMetadata(
    metadata: {
      pendingOperations: PersistedPendingOperation[];
      tokenUsage: TokenUsage;
    },
    signal?: AbortSignal,
  ): Promise<void>;

  /**
   * Read manifest entries from the most recent `limit` commits that contain
   * a `manifest.jsonl`. Newest commit first; records within a commit are
   * returned in their natural in-file order (chronological per-cycle).
   */
  readManifestHistory(
    limit: number,
    signal?: AbortSignal,
  ): Promise<TransformRecord[]>;
}
