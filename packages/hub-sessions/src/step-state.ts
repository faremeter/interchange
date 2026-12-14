// On-repo format of an agent step's durable state: the conversation turns,
// pending operations, token usage and reply-thread (connector) state the
// step's agent needs to continue where it left off.
//
// The state is a directory of entry files and tool output spills in the
// workflow-run repo:
//
//   <state dir>/entries/<bucket>/<n>.json
//   <state dir>/tool-output/<shard>/<hex>
//
// A writer adds an entry and never changes it. An entry holds the turns it
// adds and the full metadata at the time it was written. A new entry takes
// the largest number in the tree plus 1, so numbers grow in the order the
// entries were written. `bucket = floor(n / STEP_STATE_ENTRY_BUCKET_SIZE)`
// bounds the size of one directory, so no commit rewrites a tree that grows
// with the conversation.
//
// Each commit of the inference loop adds an entry that holds the commit's
// cycle record. An entry with no cycle record is a base: the entry the
// settle of a turn adds, with the run event that records the turn, or the
// state a rollback starts from. The state is the turns of every entry up to
// the last base, with that base's metadata. An entry after the last base
// is unsettled: no settle recorded it, because the turn failed or a crash
// stopped it. The next writer deletes the unsettled entries, and to replace
// the conversation it deletes every entry. The repo's history keeps the
// deleted entries.
//
// A step stamps its metadata with the invocation that wrote the state: the
// run it ran in, its scoped step id and its attempt. Many invocations share
// one state directory (loop iterations, onTrigger events, retries), and each
// continues the conversation the last one committed. The stamp tells an
// invocation whether a pending approval in the state is its own park, which
// it resumes, or another invocation's, which it rolls back.
//
// A step's state that holds a pending approval also records
// `parkedTurnStart`: the turn count at the start of the turn that parked, so
// another invocation can roll the state back to that turn's start.
//
// A spill holds the full output of a tool result that the size cap moved out
// of a turn. It is named by the lowercase hex SHA-256 of its bytes, and its
// shard is the first two characters of the name, so the same output is the
// same file. A writer never changes a spill, and a replace of the entries
// keeps the spills.
//
// Parked reply targets hold the mail each turn parked on an approval gate
// answers, keyed by the gate's correlation id: the connector thread, or a
// passthrough reply target.
//
// Every reader reconstructs through `reconstructStepState` behind the
// `StepStateReader` seam, whatever it reads the files from.

import { type } from "arktype";

import {
  ConnectorThreadState,
  ParkedReplyTargets,
} from "@intx/types/context-store";
import { ConversationTurn, TokenUsage } from "@intx/types/conversation";
import { CycleRecord } from "@intx/types/cycle-record";
import { PersistedPendingOperation } from "@intx/types/reactor";

import type { CommittedReads, CommittedTreeEntry } from "./repo-store/types";

export const STEP_STATE_ENTRIES_DIR = "entries";
export const STEP_STATE_TOOL_OUTPUT_DIR = "tool-output";
export const STEP_STATE_ENTRY_BUCKET_SIZE = 128;

/**
 * The invocation that wrote a step's state: the run it ran in, its scoped
 * step id (`<id>[<index>]` for a map item) and its attempt.
 */
export const StepStateInvocation = type({
  runId: "string",
  stepId: "string",
  attempt: "number.integer >= 0",
});
export type StepStateInvocation = typeof StepStateInvocation.infer;

/** Whether two invocation stamps name the same invocation. */
export function isSameStepStateInvocation(
  a: StepStateInvocation,
  b: StepStateInvocation,
): boolean {
  return (
    a.runId === b.runId && a.stepId === b.stepId && a.attempt === b.attempt
  );
}

const StepStateMetadata = type({
  pendingOperations: PersistedPendingOperation.array(),
  tokenUsage: TokenUsage,
  connectorState: ConnectorThreadState.or("null"),
  parkedReplyTargets: ParkedReplyTargets,
  invocation: StepStateInvocation,
  "parkedTurnStart?": "number.integer >= 0",
});

/** The non-turn state every entry carries. */
export type StepStateMetadata = typeof StepStateMetadata.infer;

export const StepStateEntry = type({
  turns: ConversationTurn.array(),
  metadata: StepStateMetadata,
  "cycle?": CycleRecord,
});

export type StepStateContent = {
  turns: ConversationTurn[];
  pendingOperations: PersistedPendingOperation[];
  tokenUsage: TokenUsage;
  connectorState: ConnectorThreadState | null;
  parkedReplyTargets: ParkedReplyTargets;
};

/**
 * The reconstructed state. `baseNumber` is the number of the last base, and
 * `invocation` and `parkedTurnStart` are that base's.
 */
export type ReconstructedStepState = StepStateContent & {
  baseNumber: number;
  invocation: StepStateInvocation;
  parkedTurnStart?: number;
};

/**
 * Read access to one step's state directory. Paths are relative to that
 * directory. `readFile` returns `null` for an absent file and `listDir`
 * returns `null` for an absent directory.
 */
export type StepStateReader = {
  readFile(relPath: string): Promise<string | null>;
  listDir(relPath: string): Promise<string[] | null>;
};

/**
 * Read one step's state directory from a pinned committed tree. `stateDir`
 * is repo-relative with a trailing slash.
 */
export function createCommittedStepStateReader(
  reads: CommittedReads,
  stateDir: string,
): StepStateReader {
  const root = stateDir.slice(0, -1);
  const decoder = new TextDecoder();
  // The reads are pinned to one commit, so each directory is listed once
  // rather than once per entry read from it.
  const listings = new Map<string, Promise<CommittedTreeEntry[]>>();
  const list = (relPath: string): Promise<CommittedTreeEntry[]> => {
    let listing = listings.get(relPath);
    if (listing === undefined) {
      listing = reads.listDir(relPath === "" ? root : `${root}/${relPath}`);
      listings.set(relPath, listing);
    }
    return listing;
  };
  return {
    async readFile(relPath) {
      const slash = relPath.lastIndexOf("/");
      const dir = slash === -1 ? "" : relPath.slice(0, slash);
      const name = relPath.slice(slash + 1);
      const entry = (await list(dir)).find(
        (candidate) => candidate.name === name && candidate.type === "blob",
      );
      if (entry === undefined) return null;
      return decoder.decode(await reads.readBlobByOid(entry.oid));
    },
    async listDir(relPath) {
      const entries = await list(relPath);
      return entries.length === 0 ? null : entries.map((entry) => entry.name);
    },
  };
}

export function stepStateEntryBucket(n: number): number {
  return Math.floor(n / STEP_STATE_ENTRY_BUCKET_SIZE);
}

/**
 * The repo-relative directory of one entry bucket, with a trailing slash.
 * `stateDir` is the step's state directory, also with a trailing slash.
 */
export function stepStateEntryBucketPrefix(
  stateDir: string,
  bucket: number,
): string {
  return `${stateDir}${STEP_STATE_ENTRIES_DIR}/${String(bucket)}/`;
}

export function stepStateEntryPath(stateDir: string, n: number): string {
  return `${stepStateEntryBucketPrefix(stateDir, stepStateEntryBucket(n))}${String(n)}.json`;
}

/** A spill shard directory name: two lowercase hex characters. */
export const STEP_STATE_SPILL_SHARD_RE = /^[0-9a-f]{2}$/;

/** A spill file name: the 64 lowercase hex characters of a SHA-256. */
export const STEP_STATE_SPILL_FILE_RE = /^[0-9a-f]{64}$/;

const TOOL_OUTPUT_KEY_RE = /^sha256-([0-9a-f]{64})$/;

/**
 * The repo-relative path of the spill stored under `key` (`sha256-<hex>`,
 * from `toolOutputKey`), or `null` when `key` has another shape.
 * `stateDir` is the step's state directory, with a trailing slash.
 */
export function stepStateSpillPath(
  stateDir: string,
  key: string,
): string | null {
  const name = TOOL_OUTPUT_KEY_RE.exec(key)?.[1];
  if (name === undefined) return null;
  return `${stateDir}${STEP_STATE_TOOL_OUTPUT_DIR}/${name.slice(0, 2)}/${name}`;
}

/**
 * The bytes of an entry: the turns it adds, the full metadata and, for an
 * entry of an inference loop commit, the commit's cycle record.
 */
export function serializeStepStateEntry(
  turns: readonly unknown[],
  metadata: StepStateMetadata,
  cycle?: CycleRecord,
): string {
  return JSON.stringify(
    cycle === undefined ? { turns, metadata } : { turns, metadata, cycle },
  );
}

/**
 * An entry file name: `<n>.json` with a decimal `n` of at most 15 digits,
 * so every number is a safe integer.
 */
export const STEP_STATE_ENTRY_FILE_RE = /^(0|[1-9][0-9]{0,14})\.json$/;

/**
 * The largest entry number under `entriesDir`, the repo-relative entries
 * directory of a step's state with no trailing slash, or `null` when it
 * holds none. `listNames` lists the child names of a directory, and none for
 * an absent one. An entry is in the bucket of its number, so the largest
 * entry is in the largest bucket.
 */
export async function maxStepStateEntryNumber(
  listNames: (path: string) => Promise<readonly string[]>,
  entriesDir: string,
): Promise<number | null> {
  const buckets = (await listNames(entriesDir)).map((bucket) =>
    Number.parseInt(bucket, 10),
  );
  if (buckets.length === 0) return null;
  const files = await listNames(
    `${entriesDir}/${String(Math.max(...buckets))}`,
  );
  return Math.max(
    ...files.map((file) => Number.parseInt(file.slice(0, -".json".length), 10)),
  );
}

/**
 * Reconstruct a step's state: the turns of every entry in number order up
 * to the last base, with that base's metadata. The unsettled entries after
 * it are left out. This is pure reconstruction from recorded outputs, never
 * re-inference. Returns `null` when the state has no base. Throws on a
 * misnamed, unparseable or out-of-shape entry: a damaged durable copy must
 * surface, never silently start the agent fresh or drop a turn. `label`
 * names the state in error messages.
 */
export async function reconstructStepState(
  reader: StepStateReader,
  label: string,
): Promise<ReconstructedStepState | null> {
  const entries = await readEntries(reader, label);
  const baseIndex = entries.findLastIndex((entry) => entry.cycle === undefined);
  const base = entries[baseIndex];
  if (base === undefined) return null;
  const { metadata } = base;
  return {
    turns: entries.slice(0, baseIndex + 1).flatMap((entry) => entry.turns),
    pendingOperations: metadata.pendingOperations,
    tokenUsage: metadata.tokenUsage,
    connectorState: metadata.connectorState,
    parkedReplyTargets: metadata.parkedReplyTargets,
    baseNumber: base.n,
    invocation: metadata.invocation,
    ...(metadata.parkedTurnStart !== undefined
      ? { parkedTurnStart: metadata.parkedTurnStart }
      : {}),
  };
}

async function readEntries(
  reader: StepStateReader,
  label: string,
): Promise<({ n: number } & typeof StepStateEntry.infer)[]> {
  const buckets = await reader.listDir(STEP_STATE_ENTRIES_DIR);
  if (buckets === null) return [];
  const entries: ({ n: number } & typeof StepStateEntry.infer)[] = [];
  for (const bucket of buckets) {
    const bucketPath = `${STEP_STATE_ENTRIES_DIR}/${bucket}`;
    for (const file of (await reader.listDir(bucketPath)) ?? []) {
      const entryPath = `${bucketPath}/${file}`;
      const n = STEP_STATE_ENTRY_FILE_RE.exec(file)?.[1];
      if (n === undefined) {
        throw new Error(
          `step state ${label}: entry ${entryPath} does not match <n>.json`,
        );
      }
      const raw = await reader.readFile(entryPath);
      if (raw === null) {
        throw new Error(
          `step state ${label}: entry ${entryPath} vanished while reading`,
        );
      }
      const validated = StepStateEntry(parseJSONOrThrow(raw, label, entryPath));
      if (validated instanceof type.errors) {
        throw new Error(
          `step state ${label}: entry ${entryPath} failed validation: ${validated.summary}; refusing to start the agent fresh on a corrupt entry`,
        );
      }
      entries.push({ n: Number.parseInt(n, 10), ...validated });
    }
  }
  return entries.sort((a, b) => a.n - b.n);
}

function parseJSONOrThrow(raw: string, label: string, file: string): unknown {
  try {
    return JSON.parse(raw);
  } catch (cause) {
    throw new Error(
      `step state ${label}: ${file} is not valid JSON; refusing to start the agent fresh on a corrupt durable copy`,
      { cause },
    );
  }
}
