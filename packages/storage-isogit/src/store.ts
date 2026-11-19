import git from "isomorphic-git";
import {
  ConversationTurn,
  TokenUsage,
  emptyTokenUsage,
  type AssistantTurn,
} from "@intx/types/conversation";
import {
  ParkedReplyTargets,
  TurnReplyTargets,
  type ContextStore,
  type ContextCommit,
  type ConnectorThreadState,
  type TurnReplyTargetStore,
} from "@intx/types/context-store";
import { PersistedPendingOperation } from "@intx/types/reactor";
import {
  TransformRecord,
  type TransformRecord as TransformRecordType,
} from "@intx/types/context-strategy";
import {
  type AuditStore,
  AuditRecord,
  type AuditRecord as AuditRecordType,
  type ErrorRecord,
} from "@intx/types/audit";
import { type } from "arktype";
import { AUTHOR } from "./init";
import type { CommitSigner } from "./signer";
import {
  buildSigningArgs,
  commitDurably,
  createIndexRollback,
  restoreIndexAfterFailedCommit,
} from "./commit-helpers";
import { withRepoDirLock } from "./repo-lock";
import {
  decodeUTF8,
  flushRuntime,
  pathExists,
  type FileSystemStat,
  type NormalizedStorageRuntime,
} from "./runtime";
import { hasCode } from "@intx/types/has-code";
import { hexEncode } from "@intx/types/hex";

const TURNS_FILE = "turns.jsonl";
const PROMPT_FILE = "prompt.jsonl";
const RESPONSE_FILE = "response.jsonl";
const MANIFEST_FILE = "manifest.jsonl";
const METADATA_FILE = "metadata.json";
const TOOL_OUTPUT_DIR = "tool-output";

const BLOB_EXTENSIONS: Readonly<Record<string, string>> = {
  "text/plain": ".txt",
  "application/json": ".json",
};

function blobExtensionFor(contentType: string | undefined): string {
  if (contentType === undefined) return "";
  const ext = BLOB_EXTENSIONS[contentType];
  return ext ?? "";
}

const ConnectorThreadStateSchema = type({
  "threadRoot?": "string",
  "lastMessageId?": "string",
  "lastReferences?": "string[]",
  replyTo: "string",
  cc: "string[]",
  "addressed?": "string[]",
  "subject?": "string",
});

// A file written before parked or turn reply targets existed omits the
// field, and reads as holding none.
const MetadataSchema = type({
  pendingOperations: PersistedPendingOperation.array(),
  tokenUsage: TokenUsage,
  connectorState: type("null").or(ConnectorThreadStateSchema),
  "parkedReplyTargets?": ParkedReplyTargets,
  "turnReplyTargets?": TurnReplyTargets,
});

type MetadataData = {
  pendingOperations: PersistedPendingOperation[];
  tokenUsage: TokenUsage;
  connectorState: ConnectorThreadState | null;
  parkedReplyTargets: ParkedReplyTargets;
  turnReplyTargets: TurnReplyTargets;
};

function parseMetadata(raw: unknown): MetadataData {
  const result = MetadataSchema(raw);
  if (result instanceof type.errors) {
    throw new Error(
      `metadata.json has unexpected structure: ${result.summary}`,
    );
  }
  return {
    pendingOperations: result.pendingOperations,
    tokenUsage: result.tokenUsage,
    connectorState: result.connectorState,
    parkedReplyTargets: result.parkedReplyTargets ?? {},
    turnReplyTargets: result.turnReplyTargets ?? {},
  };
}

/**
 * Walk the first-parent commit chain from HEAD, newest-first, stopping at
 * `limit` entries. A repo with no HEAD yet has no history. Nothing prunes these
 * repos, so a missing parent is lost data, and the read throws.
 */
async function readCommitChain(
  runtime: NormalizedStorageRuntime,
  dir: string,
  limit: number,
): Promise<Awaited<ReturnType<typeof git.readCommit>>[]> {
  const out: Awaited<ReturnType<typeof git.readCommit>>[] = [];
  let oid: string | undefined;
  try {
    oid = await git.resolveRef({ fs: runtime.fs.git, dir, ref: "HEAD" });
  } catch {
    return out;
  }
  while (oid !== undefined && out.length < limit) {
    const entry = await git.readCommit({ fs: runtime.fs.git, dir, oid });
    out.push(entry);
    oid = entry.commit.parent[0];
  }
  return out;
}

async function readCommitLog(
  runtime: NormalizedStorageRuntime,
  dir: string,
  limit: number,
): Promise<ContextCommit[]> {
  const entries = await readCommitChain(runtime, dir, limit);
  return entries.map((e) => {
    const base = {
      hash: e.oid,
      message: e.commit.message.trimEnd(),
      timestamp: e.commit.author.timestamp * 1000,
    };
    const parent = e.commit.parent[0];
    return parent !== undefined ? { ...base, parentHash: parent } : base;
  });
}

const AUDIT_DIR = "state/audit";
const ERRORS_DIR = "state/errors";

type DurableRecordFile = {
  filepath: string;
  directory: string;
  contents: string;
  duplicateMessage: string;
};

const SAFE_PATH_SEGMENT = /^[a-zA-Z0-9_-]+$/;
const UNSAFE_FILENAME_CHARS = /[^a-zA-Z0-9_-]/g;

function assertSafeSegment(value: string, label: string): void {
  if (!SAFE_PATH_SEGMENT.test(value)) {
    throw new Error(
      `${label} contains unsafe characters: ${JSON.stringify(value)}`,
    );
  }
}

/**
 * Validate a callId for use in a filesystem path and return the sanitized
 * form used as the filename. Rejects path traversal (`..`, `/`) outright;
 * other unsafe characters are replaced with `_`.
 */
function sanitizeCallId(callId: string): string {
  if (callId.includes("..") || callId.includes("/")) {
    throw new Error(
      `callId contains unsafe characters: ${JSON.stringify(callId)}`,
    );
  }
  return callId.replace(UNSAFE_FILENAME_CHARS, "_");
}

// A symlinked directory would put spills outside the repository, and git.add
// would stage it as a link without its outputs.
async function requireToolOutputDirectoryIfPresent(
  runtime: NormalizedStorageRuntime,
  fullPath: string,
): Promise<boolean> {
  let entry: FileSystemStat;
  try {
    entry = await runtime.fs.lstat(fullPath);
  } catch (cause) {
    if (hasCode(cause) && cause.code === "ENOENT") {
      return false;
    }
    throw cause;
  }
  if (!entry.isDirectory()) {
    throw new Error(`${TOOL_OUTPUT_DIR} is not a directory: ${fullPath}`);
  }
  return true;
}

function encodeJsonlLines(records: readonly unknown[]): string {
  if (records.length === 0) return "";
  return records.map((r) => JSON.stringify(r)).join("\n") + "\n";
}

function decodeJsonlLines(text: string): unknown[] {
  if (text.length === 0) return [];
  const lines = text.split("\n");
  if (lines[lines.length - 1] === "") lines.pop();
  return lines.map((line) => JSON.parse(line) as unknown);
}

async function readBlobAtCommit(
  runtime: NormalizedStorageRuntime,
  dir: string,
  oid: string,
  filepath: string,
): Promise<Uint8Array | null> {
  try {
    const { blob } = await git.readBlob({
      fs: runtime.fs.git,
      dir,
      oid,
      filepath,
    });
    return blob;
  } catch (cause) {
    if (
      cause instanceof Error &&
      "code" in cause &&
      (cause.code === "NotFoundError" || cause.code === "ENOENT")
    ) {
      return null;
    }
    throw cause;
  }
}

function parseTurns(text: string): ConversationTurn[] {
  const lines = decodeJsonlLines(text);
  const turns: ConversationTurn[] = [];
  for (const raw of lines) {
    const result = ConversationTurn(raw);
    if (result instanceof type.errors) {
      throw new Error(
        `turns.jsonl has unexpected structure: ${result.summary}`,
      );
    }
    turns.push(result);
  }
  return turns;
}

/**
 * isomorphic-git-backed implementation of ContextStore and AuditStore.
 *
 * Conversation state lives in `turns.jsonl`; per-cycle prompt/response/manifest
 * data lives in `prompt.jsonl`, `response.jsonl`, and `manifest.jsonl`. Pending
 * operations, token usage, connector state, and parked and turn reply targets
 * are serialized into `metadata.json`. Audit records are written as individual JSON files under
 * `state/audit/{sessionId}/`. All files are tracked by the git repository at
 * `dir`. The caller is responsible for calling `initAgentRepo(dir)` before
 * constructing.
 */
/**
 * Extra reads the durable WAL mirror needs beyond `ContextStore`, kept
 * off the shared interface because they are isogit-specific.
 */
export interface DurableMirrorReads {
  /**
   * The turns most recently handed to `writeTurns`, by reference -- the
   * reactor's live array, not a copy. Lets the WAL mirror slice the new
   * turns from memory instead of re-reading and re-parsing `turns.jsonl`
   * every boundary. Safe because the local store is single-writer and
   * in-process: nothing else writes `turns.jsonl`, so the last-written
   * array equals the on-disk state at the mirror boundary.
   */
  peekTurns(): ConversationTurn[];
  /**
   * Read only `metadata.json` (pending operations, token usage, connector
   * state, parked reply targets), skipping the O(N) turns parse `load`
   * pays. The mirror gets its turns from `peekTurns`.
   */
  loadMetadata(): Promise<{
    pendingOperations: PersistedPendingOperation[];
    tokenUsage: TokenUsage;
    connectorState: ConnectorThreadState | null;
    parkedReplyTargets: ParkedReplyTargets;
  }>;
  /**
   * Whether the last checkpoint failed, so the files may not hold the state
   * it was saving. A checkpoint runs from `writeTurns` through `commit`; a
   * write it skipped after an earlier failure counts. The next checkpoint
   * that completes clears it.
   */
  hasFailedCheckpoint(): boolean;
}

/**
 * The parked reply targets of a durable agent conversation, kept off the
 * shared `ContextStore` interface because only the durable conversation
 * store parks them.
 */
export interface ParkedReplyTargetBuffer {
  /**
   * Buffer the parked reply targets for the next `writeMetadata`, the same
   * way `setConnectorState` buffers the connector state.
   */
  setParkedReplyTargets(targets: ParkedReplyTargets): void;
}

export class IsogitStore
  implements
    ContextStore,
    AuditStore,
    DurableMirrorReads,
    ParkedReplyTargetBuffer,
    TurnReplyTargetStore
{
  private readonly runtime: NormalizedStorageRuntime;
  private readonly dir: string;
  private readonly signer: CommitSigner | undefined;
  private pendingConnectorState: ConnectorThreadState | null = null;
  private pendingParkedReplyTargets: ParkedReplyTargets = {};
  private pendingTurnReplyTargets: TurnReplyTargets = {};
  private lastTurns: ConversationTurn[] = [];
  // `retrying` is a checkpoint opened after a failed one: until it completes,
  // the files can still hold the failed checkpoint's partial state.
  private checkpoint: "open" | "retrying" | "complete" | "failed" = "complete";

  constructor(
    runtime: NormalizedStorageRuntime,
    dir: string,
    signer?: CommitSigner,
  ) {
    this.runtime = runtime;
    this.dir = dir;
    this.signer = signer;
  }

  private signingArgs() {
    return buildSigningArgs(this.signer);
  }

  /** Persist append-only record files with retry-safe publication semantics. */
  private async commitRecordFiles(
    files: readonly DurableRecordFile[],
    commitMessage: (count: number) => string,
  ): Promise<void> {
    const prepared: {
      file: DurableRecordFile;
      exists: boolean;
      committed: boolean;
    }[] = [];
    const headOid = await git.resolveRef({
      fs: this.runtime.fs.git,
      dir: this.dir,
      ref: "HEAD",
    });

    for (const file of files) {
      const committedBlob = await readBlobAtCommit(
        this.runtime,
        this.dir,
        headOid,
        file.filepath,
      );
      const committed = committedBlob !== null;
      if (
        committedBlob !== null &&
        decodeUTF8(committedBlob) !== file.contents
      ) {
        throw new Error(file.duplicateMessage);
      }

      const fullPath = this.runtime.path.join(this.dir, file.filepath);
      try {
        const existing = await this.runtime.fs.readTextFile(fullPath);
        if (existing !== file.contents) {
          throw new Error(file.duplicateMessage);
        }
        prepared.push({ file, exists: true, committed });
      } catch (cause) {
        if (hasCode(cause) && cause.code === "ENOENT") {
          prepared.push({ file, exists: false, committed });
        } else {
          throw cause;
        }
      }
    }

    try {
      for (const { file, exists } of prepared) {
        if (!exists) {
          await this.runtime.fs.mkdir(file.directory, { recursive: true });
          await this.runtime.fs.writeFile(
            this.runtime.path.join(this.dir, file.filepath),
            file.contents,
          );
        }
        await git.add({
          fs: this.runtime.fs.git,
          dir: this.dir,
          filepath: file.filepath,
        });
      }

      const changedCount = prepared.filter(
        ({ committed }) => !committed,
      ).length;
      if (changedCount === 0) {
        await flushRuntime(this.runtime);
      } else {
        await commitDurably(this.runtime, this.dir, {
          message: commitMessage(changedCount),
          author: AUTHOR,
          ...this.signingArgs(),
        });
      }
    } catch (cause) {
      try {
        await restoreIndexAfterFailedCommit(
          this.runtime,
          this.dir,
          prepared.map(({ file }) => file.filepath),
        );
      } catch (resetCause) {
        throw new Error("Could not restore the record index after failure", {
          cause: new AggregateError([cause, resetCause]),
        });
      }
      throw cause;
    }
    await flushRuntime(this.runtime);
  }

  setConnectorState(state: ConnectorThreadState | null): void {
    this.pendingConnectorState = state;
  }

  setParkedReplyTargets(targets: ParkedReplyTargets): void {
    this.pendingParkedReplyTargets = targets;
  }

  setTurnReplyTargets(targets: TurnReplyTargets): void {
    this.pendingTurnReplyTargets = targets;
  }

  async loadTurnReplyTargets(_signal?: AbortSignal): Promise<TurnReplyTargets> {
    return (await this.readMetadata()).turnReplyTargets;
  }

  async load(_signal?: AbortSignal): Promise<{
    turns: ConversationTurn[];
    pendingOperations: PersistedPendingOperation[];
    tokenUsage: TokenUsage;
    connectorState: ConnectorThreadState | null;
  }> {
    const turnsPath = this.runtime.path.join(this.dir, TURNS_FILE);

    let turns: ConversationTurn[] = [];
    if (await pathExists(this.runtime, turnsPath)) {
      const text = await this.runtime.fs.readTextFile(turnsPath);
      turns = parseTurns(text);
    }

    const metadata = await this.loadMetadata();
    return { turns, ...metadata };
  }

  async loadMetadata(): Promise<{
    pendingOperations: PersistedPendingOperation[];
    tokenUsage: TokenUsage;
    connectorState: ConnectorThreadState | null;
    parkedReplyTargets: ParkedReplyTargets;
  }> {
    const data = await this.readMetadata();
    return {
      pendingOperations: data.pendingOperations,
      tokenUsage: data.tokenUsage,
      connectorState: data.connectorState,
      parkedReplyTargets: data.parkedReplyTargets,
    };
  }

  private async readMetadata(): Promise<MetadataData> {
    const metadataPath = this.runtime.path.join(this.dir, METADATA_FILE);
    if (!(await pathExists(this.runtime, metadataPath))) {
      return {
        pendingOperations: [],
        tokenUsage: emptyTokenUsage(),
        connectorState: null,
        parkedReplyTargets: {},
        turnReplyTargets: {},
      };
    }
    const text = await this.runtime.fs.readTextFile(metadataPath);
    return parseMetadata(JSON.parse(text));
  }

  async commit(
    options: { message: string },
    _signal?: AbortSignal,
  ): Promise<ContextCommit> {
    const committed = withRepoDirLock(this.runtime, this.dir, async () => {
      const tracked = [
        TURNS_FILE,
        PROMPT_FILE,
        RESPONSE_FILE,
        MANIFEST_FILE,
        METADATA_FILE,
      ];
      const stagedFilepaths: string[] = [];
      for (const filepath of tracked) {
        const fullPath = this.runtime.path.join(this.dir, filepath);
        if (await pathExists(this.runtime, fullPath)) {
          stagedFilepaths.push(filepath);
        }
      }

      const pathsToAdd = [...stagedFilepaths];
      const blobsDir = this.runtime.path.join(this.dir, TOOL_OUTPUT_DIR);
      if (await requireToolOutputDirectoryIfPresent(this.runtime, blobsDir)) {
        pathsToAdd.push(TOOL_OUTPUT_DIR);
      }

      const rollbackIndex = await createIndexRollback(this.runtime, this.dir, [
        ...stagedFilepaths,
        TOOL_OUTPUT_DIR,
      ]);

      let oid: string;
      try {
        await git.add({
          fs: this.runtime.fs.git,
          dir: this.dir,
          filepath: pathsToAdd,
          parallel: false,
        });

        oid = await commitDurably(this.runtime, this.dir, {
          message: options.message,
          author: AUTHOR,
          ...this.signingArgs(),
        });
      } catch (cause) {
        try {
          await rollbackIndex(cause);
        } catch (resetCause) {
          const detail = cause instanceof Error ? cause.message : String(cause);
          throw new Error(
            `Could not restore the context index after failure: ${detail}`,
            { cause: new AggregateError([cause, resetCause]) },
          );
        }
        throw cause;
      }

      const described = await this.describeHead(oid, options.message);
      return described;
    });
    const commit = await this.checkpointStep(committed);
    if (this.checkpoint === "open" || this.checkpoint === "retrying") {
      this.checkpoint = "complete";
    }
    return commit;
  }

  private async describeHead(
    expectedOid: string,
    message: string,
  ): Promise<ContextCommit> {
    const entries = await git.log({
      fs: this.runtime.fs.git,
      dir: this.dir,
      depth: 2,
    });
    const entry = entries[0];
    if (entry === undefined || entry.oid !== expectedOid) {
      throw new Error(
        `Unexpected log state after commit: expected ${expectedOid} as HEAD`,
      );
    }
    const parentOid = entries[1]?.oid;
    const base = {
      hash: expectedOid,
      message: message.trimEnd(),
      timestamp: entry.commit.author.timestamp * 1000,
    };
    return parentOid !== undefined ? { ...base, parentHash: parentOid } : base;
  }

  async branch(name: string, _signal?: AbortSignal): Promise<void> {
    await git.branch({ fs: this.runtime.fs.git, dir: this.dir, ref: name });
    await flushRuntime(this.runtime);
  }

  async log(limit?: number, _signal?: AbortSignal): Promise<ContextCommit[]> {
    return readCommitLog(this.runtime, this.dir, limit ?? 10);
  }

  async readAt(
    hash: string,
    _signal?: AbortSignal,
  ): Promise<ConversationTurn[]> {
    const blob = await readBlobAtCommit(
      this.runtime,
      this.dir,
      hash,
      TURNS_FILE,
    );
    if (blob === null) return [];
    const text = decodeUTF8(blob);
    return parseTurns(text);
  }

  async writeBlob(
    key: string,
    bytes: Uint8Array,
    contentType?: string,
    _signal?: AbortSignal,
  ): Promise<void> {
    const safeKey = sanitizeCallId(key);
    const filename = `${safeKey}${blobExtensionFor(contentType)}`;
    const dirPath = this.runtime.path.join(this.dir, TOOL_OUTPUT_DIR);
    if (!(await requireToolOutputDirectoryIfPresent(this.runtime, dirPath))) {
      await this.runtime.fs.mkdir(dirPath, { recursive: true });
    }
    await this.runtime.fs.writeFile(
      this.runtime.path.join(dirPath, filename),
      bytes,
    );
  }

  async readBlob(key: string, _signal?: AbortSignal): Promise<Uint8Array> {
    const safeKey = sanitizeCallId(key);
    const dirPath = this.runtime.path.join(this.dir, TOOL_OUTPUT_DIR);
    await requireToolOutputDirectoryIfPresent(this.runtime, dirPath);
    let entries: string[];
    try {
      entries = await this.runtime.fs.readdir(dirPath);
    } catch (cause) {
      if (hasCode(cause) && cause.code === "ENOENT") {
        throw new Error(`Blob not found for key: ${JSON.stringify(key)}`);
      }
      throw cause;
    }

    const match = entries.find(
      (entry) => entry === safeKey || entry.startsWith(`${safeKey}.`),
    );
    if (match === undefined) {
      throw new Error(`Blob not found for key: ${JSON.stringify(key)}`);
    }
    return this.runtime.fs.readFile(this.runtime.path.join(dirPath, match));
  }

  async writePrompt(
    turns: ConversationTurn[],
    _signal?: AbortSignal,
  ): Promise<void> {
    await this.runtime.fs.writeFile(
      this.runtime.path.join(this.dir, PROMPT_FILE),
      encodeJsonlLines(turns),
    );
  }

  async writeResponse(
    turn: AssistantTurn,
    _signal?: AbortSignal,
  ): Promise<void> {
    await this.runtime.fs.writeFile(
      this.runtime.path.join(this.dir, RESPONSE_FILE),
      encodeJsonlLines([turn]),
    );
  }

  async writeManifest(
    records: TransformRecordType[],
    _signal?: AbortSignal,
  ): Promise<void> {
    await this.checkpointStep(
      this.runtime.fs.writeFile(
        this.runtime.path.join(this.dir, MANIFEST_FILE),
        encodeJsonlLines(records),
      ),
    );
  }

  async writeTurns(
    turns: ConversationTurn[],
    _signal?: AbortSignal,
  ): Promise<void> {
    this.checkpoint =
      this.checkpoint === "failed" || this.checkpoint === "retrying"
        ? "retrying"
        : "open";
    await this.checkpointStep(
      this.writeFileAtomically(TURNS_FILE, encodeJsonlLines(turns)),
    );
    // Advance the in-memory marker only after the durable write succeeds.
    // peekTurns must never surface an array that failed to persist -- a
    // write failure leaves it pointing at the last array that did.
    this.lastTurns = turns;
  }

  peekTurns(): ConversationTurn[] {
    return this.lastTurns;
  }

  hasFailedCheckpoint(): boolean {
    return this.checkpoint === "failed" || this.checkpoint === "retrying";
  }

  // A failed step leaves the checkpoint failed even when the writer stops
  // there, so the files it skipped count too.
  private async checkpointStep<T>(step: Promise<T>): Promise<T> {
    try {
      return await step;
    } catch (cause) {
      this.checkpoint = "failed";
      throw cause;
    }
  }

  /**
   * Write `metadata.json` containing pending operations, token usage, and the
   * currently-buffered connector state and parked and turn reply targets. The reactor
   * calls this once per cycle
   * before issuing the working-tree commit so the file is staged atomically
   * with the per-cycle conversation data.
   *
   * The reactor and a durable-conversation mirror can write and read this
   * file concurrently, so it is written atomically.
   */
  async writeMetadata(
    metadata: {
      pendingOperations: PersistedPendingOperation[];
      tokenUsage: TokenUsage;
    },
    _signal?: AbortSignal,
  ): Promise<void> {
    const payload: MetadataData = {
      pendingOperations: metadata.pendingOperations,
      tokenUsage: metadata.tokenUsage,
      connectorState: this.pendingConnectorState,
      parkedReplyTargets: this.pendingParkedReplyTargets,
      turnReplyTargets: this.pendingTurnReplyTargets,
    };
    await this.checkpointStep(
      this.writeFileAtomically(METADATA_FILE, JSON.stringify(payload, null, 2)),
    );
  }

  /**
   * Replace a working-tree file through a per-write staging file renamed over
   * it, so a concurrent reader or a second writer sees either the prior
   * complete file or the new one, and a process that dies mid-write leaves the
   * prior file rather than a partial one. Nothing is fsynced, so this does not
   * hold across an OS crash or power loss.
   */
  private async writeFileAtomically(
    filepath: string,
    contents: string,
  ): Promise<void> {
    const target = this.runtime.path.join(this.dir, filepath);
    const staged = `${target}.${hexEncode(crypto.getRandomValues(new Uint8Array(8)))}.tmp`;
    try {
      await this.runtime.fs.writeFile(staged, contents);
      await this.runtime.fs.rename(staged, target);
    } catch (cause) {
      await this.runtime.fs
        .remove(staged, { force: true })
        .catch(() => undefined);
      throw cause;
    }
  }

  async readManifestHistory(
    limit: number,
    _signal?: AbortSignal,
  ): Promise<TransformRecordType[]> {
    if (limit <= 0) return [];
    const entries = await readCommitChain(this.runtime, this.dir, limit);
    const collected: TransformRecordType[] = [];
    for (const entry of entries) {
      let blob: Uint8Array;
      try {
        ({ blob } = await git.readBlob({
          fs: this.runtime.fs.git,
          dir: this.dir,
          oid: entry.oid,
          filepath: MANIFEST_FILE,
        }));
      } catch {
        continue;
      }
      const text = decodeUTF8(blob);
      const parsedLines = decodeJsonlLines(text);
      for (const raw of parsedLines) {
        const result = TransformRecord(raw);
        if (result instanceof type.errors) {
          throw new Error(
            `Invalid manifest record at commit ${entry.oid}: ${result.summary}`,
          );
        }
        collected.push(result);
      }
    }
    return collected;
  }

  async commitAudit(
    records: AuditRecordType[],
    _signal?: AbortSignal,
  ): Promise<void> {
    if (records.length === 0) return;
    await withRepoDirLock(this.runtime, this.dir, async () => {
      const planned: DurableRecordFile[] = [];
      for (const record of records) {
        assertSafeSegment(record.sessionId, "sessionId");
        const safeCallId = sanitizeCallId(record.callId);

        const filepath = this.runtime.path.join(
          AUDIT_DIR,
          record.sessionId,
          `${safeCallId}.json`,
        );
        planned.push({
          filepath,
          directory: this.runtime.path.join(
            this.dir,
            AUDIT_DIR,
            record.sessionId,
          ),
          contents: JSON.stringify(record, null, 2),
          duplicateMessage: `Duplicate audit record: ${record.sessionId}/${record.callId}`,
        });
      }
      await this.commitRecordFiles(planned, (count) => {
        const noun = count === 1 ? "record" : "records";
        return `Record ${count} tool audit ${noun}`;
      });
    });
  }

  async commitErrors(
    records: ErrorRecord[],
    _signal?: AbortSignal,
  ): Promise<void> {
    if (records.length === 0) return;
    await withRepoDirLock(this.runtime, this.dir, async () => {
      const planned: DurableRecordFile[] = [];
      for (const record of records) {
        assertSafeSegment(record.sessionId, "sessionId");

        const sanitizedCategory = record.category.replace(
          /[^a-zA-Z0-9_-]/g,
          "_",
        );
        const seq = String(record.seq).padStart(8, "0");
        const filepath = this.runtime.path.join(
          ERRORS_DIR,
          record.sessionId,
          `${seq}-${sanitizedCategory}.json`,
        );
        planned.push({
          filepath,
          directory: this.runtime.path.join(
            this.dir,
            ERRORS_DIR,
            record.sessionId,
          ),
          contents: JSON.stringify(record, null, 2),
          duplicateMessage: `Duplicate error record: ${record.sessionId}/${seq}-${sanitizedCategory}`,
        });
      }
      await this.commitRecordFiles(planned, (count) => {
        const noun = count === 1 ? "record" : "records";
        return `Record ${count} error ${noun}`;
      });
    });
  }

  async loadAudit(
    sessionId: string,
    _signal?: AbortSignal,
  ): Promise<AuditRecordType[]> {
    assertSafeSegment(sessionId, "sessionId");
    const sessionDir = this.runtime.path.join(this.dir, AUDIT_DIR, sessionId);

    let entries: string[];
    try {
      entries = await this.runtime.fs.readdir(sessionDir);
    } catch (cause) {
      if (
        cause instanceof Error &&
        "code" in cause &&
        cause.code === "ENOENT"
      ) {
        return [];
      }
      throw cause;
    }

    const records: AuditRecordType[] = [];
    for (const entry of entries) {
      if (!entry.endsWith(".json")) continue;
      const fullPath = this.runtime.path.join(sessionDir, entry);
      const raw = await this.runtime.fs.readTextFile(fullPath);
      const parsed = JSON.parse(raw) as unknown;
      const result = AuditRecord(parsed);
      if (result instanceof type.errors) {
        throw new Error(`Invalid audit record in ${entry}: ${result.summary}`);
      }
      records.push(result);
    }

    records.sort((a, b) => a.seq - b.seq);
    return records;
  }
}
