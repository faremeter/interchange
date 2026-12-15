import { type } from "arktype";
import type { FsClient } from "isomorphic-git";
import type {
  FileSystemStat,
  StoragePath,
  IsogitStorage,
} from "@intx/storage-isogit";
import { RefNotDurableError } from "@intx/storage-isogit";
import { RepoAction as RepoActionSchema } from "@intx/types/repo";
import type { RepoKind, RepoId, RepoAction } from "@intx/types/repo";

import type {
  CommitDispatchEvidence,
  WorkflowDispatchEvidence,
} from "../workflow-dispatch-evidence";

export type { RepoKind, RepoId, RepoAction };

/**
 * arktype validator for the `user` principal variant. The substrate
 * only requires the `kind` discriminant; kind handlers that accept
 * user-token-authenticated requests rely on this shape to
 * cross-check the pre-resolved authz verdict against the bearer
 * token's claims. The validator is exported alongside the type so
 * handlers can call it for a structural narrow without re-declaring
 * the shape.
 *
 * Field semantics:
 *   - `authz`: the pre-resolved grant verdict from the route layer.
 *     The kind handler does NOT re-query the grant store; it only
 *     sanity-checks that the verdict targets the right resource and
 *     grant verb, then defers to `effect`.
 *   - `tokenClaims`: the bearer-token's scope. The kind handler
 *     verifies the requested `(ref, action)` falls inside this scope
 *     synchronously (`actions.includes(action)`,
 *     `glob.match(refPattern, ref)`, `Date.now() < expiresAt`).
 */
export const UserPrincipal = type({
  kind: "'user'",
  principalId: "string",
  tenantId: "string",
  authz: {
    effect: "'allow' | 'deny'",
    resource: "string",
    grantVerb: "string",
  },
  tokenClaims: {
    refPattern: "string",
    actions: RepoActionSchema.array(),
    expiresAt: "number",
  },
});

export type UserPrincipal = typeof UserPrincipal.infer;

/**
 * Regex defining the shape of a valid `RepoId.id`. The substrate
 * validates against this at every public operation and throws an Error
 * prefixed with `"repo_id_invalid: "` on mismatch.
 */
export const SAFE_REPO_ID = /^[a-zA-Z0-9_-]+$/;

/**
 * Whether one segment of a write path is a plain name. An empty, `.` or `..`
 * segment lands somewhere else on disk than in the commit, `.git` in any case
 * reaches repository metadata, a NUL cannot be stored, and isomorphic-git
 * refuses to read back a tree with a backslash in an entry name.
 */
export function isPlainPathSegment(segment: string): boolean {
  return (
    segment !== "" &&
    segment !== "." &&
    segment !== ".." &&
    segment.toLowerCase() !== ".git" &&
    !segment.includes("\\") &&
    !segment.includes("\0")
  );
}

/**
 * Principal is a discriminated-union extension point. The substrate
 * requires only the `kind` discriminant; concrete principal shapes live
 * in kind-handler packages and are narrowed via `principal.kind === "..."`
 * checks plus arktype validation in the handler. No index signature is
 * declared here so that handlers do not need `as Type` casts to access
 * their own fields.
 */
export type Principal = { readonly kind: string };

/**
 * Authorization callback supplied to the repo-store. Called once per
 * substrate operation that requires gating (`writeTree`, `receivePack`,
 * `createPack`, `resolveRef`, plus the bulk-read variants below). The
 * substrate translates an `allowed: false` verdict into a thrown Error
 * prefixed with `"authorize_denied: "` carrying the supplied reason.
 *
 * The substrate passes the literal string `"*"` as `ref` when it calls
 * the authorize hook on behalf of the bulk-read methods `listRefs` and
 * `resolveHead`. Both methods enumerate refs across the whole repo and
 * have no single ref to feed into a per-ref claim check; the sentinel
 * lets kind handlers recognise the call and skip the per-ref
 * `refPattern` match while still gating on `action` (always
 * `"resolveRef"` for the bulk case) and expiry. Per-ref refPattern
 * filtering for the response payload is the responsibility of the
 * caller (the advertise-refs layer), not the authorize hook.
 */
export type AuthorizeFn = (
  principal: Principal,
  repoId: RepoId,
  ref: string,
  action: RepoAction,
) => { allowed: true } | { allowed: false; reason: string };

/**
 * A run whose terminal event (e.g. `RunCompleted`) is *newly added* by the
 * commit under validation -- present in the prospective tree and absent from
 * the prior tree. The kind handler authoritatively detects this during its
 * validation walk and surfaces it so callers do not re-derive terminal-ness
 * by sniffing committed path shapes. `status` is the terminal run state the
 * terminal event maps to, matching the `workflow_run.status` vocabulary, so a
 * caller flips the run's row without re-parsing the event type.
 * `terminalEventJson` carries the raw bytes of the terminal event blob so a
 * caller that needs the full event (the supervisor's terminal-write broadcast)
 * can reconstruct it without a second read. A commit that carries an
 * already-terminal run forward unchanged (e.g. a later compaction commit) is
 * NOT newly terminal and does not appear here.
 */
export type NewlyTerminalRun = {
  runId: string;
  status: "completed" | "failed" | "cancelled";
  terminalEventJson: string;
};

/**
 * The last word the commit under validation adds on one approval a run
 * waits on. `waiting` is true when the run began to wait on the approval and
 * false when it retired the wait and went on. Like `NewlyTerminalRun`, only
 * an event this commit adds counts. A run that is terminal in the commit
 * reports none: its approvals end with it.
 */
export type ApprovalWaitChange = {
  runId: string;
  correlationId: string;
  waiting: boolean;
};

/** What a kind handler found in one commit it accepted. */
export type PushFindings = {
  newlyTerminalRuns: NewlyTerminalRun[];
  approvalWaitChanges: ApprovalWaitChange[];
  /**
   * The dispatch evidence the commit added, and the consumed entries it
   * pruned.
   */
  dispatchEvidence: CommitDispatchEvidence;
};

export type ValidatePushResult =
  | ({ ok: true } & Partial<PushFindings>)
  | { ok: false; reason: string };

/**
 * Result of a `writeTree` / `writeTreePreservingPrefix` commit. `commitSha` is
 * the new commit. `newlyTerminalRuns` surfaces the kind handler's terminal
 * detection (empty for handlers and commits that produce none) so callers can
 * react to a run reaching a terminal event without re-deriving it from the
 * committed path shape.
 */
export type WriteResult = {
  commitSha: string;
  newlyTerminalRuns: readonly NewlyTerminalRun[];
};

/**
 * Per-call options for `initRepo`. Currently a single override —
 * `gitignore` — that overrides the body written to `.gitignore` in
 * the genesis tree. When omitted, the substrate's default body is
 * used. The asset REST handler supplies a richer body that includes
 * OS/editor cruft, common build output, and `keys/`.
 */
export type InitRepoOpts = {
  gitignore?: string;
};

/**
 * How `resolveRef`, `openCommittedReads`, `listRefs` and `resolveHead` read
 * a ref, and `openCommittedReadsAtCommit` a commit. Pass `durable` before
 * recording in SQL what the read names, deciding on it something a restart
 * must not undo, or handing it outside the store: a failed ref write or a
 * stopped process can leave a ref that a crash rolls back. The read then
 * runs under the repo lock once what the repo's failed or earlier writes
 * left unsynced is synced and flushed, and once its whole git dir is, for
 * a repo an older store wrote, so the caller must hold no database lock. A
 * failed sync or flush throws.
 */
export type RefReadOpts = {
  readonly durable?: boolean;
};

/**
 * A single ref entry returned by `RepoStore.listRefs`. `name` is the
 * fully-qualified ref name (`refs/heads/main`, `refs/tags/v1`, ...);
 * `sha` is the SHA-1 the ref currently resolves to.
 */
export type RefEntry = {
  readonly name: string;
  readonly sha: string;
};

export type TreeContent = {
  /**
   * Map of repo-relative path to file contents. The write is purely
   * additive: every other path in the parent tree carries forward. A path
   * with a segment that fails `isPlainPathSegment`, which includes a
   * leading `/`, rejects the write.
   */
  files: Record<string, string | Uint8Array>;
  /** Commit message for the resulting commit. */
  message: string;
};

/**
 * Per-call options for `RepoStore.writeTreePreservingPrefix`. The
 * substrate enumerates existing blobs under `preservePrefix` from the
 * current ref tip while holding the per-repo lock, calls the caller's
 * `merge` callback with those entries, and writes the returned set as
 * the new value of the prefix subtree. Two concurrent callers
 * targeting the same prefix serialize at the lock so neither one
 * observes a stale pre-image of the other's commit.
 */
export type WriteTreePreservingPrefixArgs = {
  /**
   * Directory-subtree prefix whose existing blobs are surfaced to
   * `merge` and then replaced wholesale by its return value. Must end
   * with `/`, and every segment must pass `isPlainPathSegment`.
   */
  preservePrefix: string;
  /**
   * Called under the per-repo lock with the current set of blobs
   * directly under `preservePrefix` (keyed by repo-root-relative
   * path, including the prefix). Returns the full set of files the
   * substrate should write at the prefix; the prefix subtree is
   * cleared and replaced with this set in a single commit. Every
   * returned path must be a file path under the prefix whose every
   * segment passes `isPlainPathSegment`, or the substrate rejects the
   * write; paths outside the prefix are carried forward unchanged.
   * The callback may throw to abort the write; the substrate releases
   * the lock and propagates the error.
   */
  merge: (
    existing: ReadonlyMap<string, Uint8Array>,
  ) => Promise<Record<string, string | Uint8Array>>;
  /** Commit message for the resulting commit. */
  message: string;
};

/**
 * Per-call options for `RepoStore.writeTreeDelta`. `computeDelta` runs
 * under the per-repo lock against the pinned parent tip (`parentCommitSha`,
 * null when the ref does not yet exist) and returns the exact files to
 * write and paths to delete; the substrate carries every other entry
 * forward by its object id. An empty delta against an existing tip
 * commits nothing and returns that tip. A delete ending in `/` clears
 * that subtree; any other delete clears the single file at that path. A
 * delete whose base entry is the wrong type -- a no-slash delete naming a
 * directory, or a trailing-slash delete descending into a file -- is
 * rejected.
 *
 * `changedPathPrefixes` is the validation scoping hint for the touched
 * region (e.g. `addresses/<seg>/`), supplied by the caller because a
 * delta has no single prefix to derive it from; `undefined` means
 * validate the whole tree. Each prefix names a directory and ends in
 * `/`; a write with any other scope is rejected.
 *
 * The `prior` argument exposes cache-backed reads of that pinned parent
 * tree -- `listDirOids` for a directory's `{name, oid}` children and
 * `readBlobByOid` for a blob by its object id -- so the callback reads
 * through the store's per-repo object cache under the same lock rather
 * than re-opening the repo.
 */
export type PriorDeltaReads = {
  readBlobByOid: (oid: string) => Promise<Uint8Array>;
  listDirOids: (path: string) => Promise<{ name: string; oid: string }[]>;
};

export type WriteTreeDeltaArgs = {
  computeDelta: (
    parentCommitSha: string | null,
    prior: PriorDeltaReads,
  ) => Promise<{
    puts: Record<string, string | Uint8Array>;
    deletes: readonly string[];
  }>;
  changedPathPrefixes: ReadonlySet<string> | undefined;
  message: string;
};

export interface KindHandler {
  kind: RepoKind;
  /**
   * On-disk directory under `dataDir` for repos of this kind. Allows
   * each kind to declare its own layout (e.g. "assets/skill") so the
   * substrate does not hard-code a `<kind>/<id>` path.
   */
  directoryPrefix: string;
  /**
   * Inspect the prospective commit's tree before the ref is
   * advanced. Return `{ ok: false, reason }` to reject the write.
   * The substrate translates rejection into a thrown Error whose
   * message begins with `"path_violation: "`.
   *
   * Runs on every `receivePack` and every `writeTree` independently
   * of the authorize verdict: authorize gates access, validatePush
   * enforces content rules.
   *
   * Every move of a kind's ref calls validatePush for the new tip last,
   * in the same lock span as the move, before `onRefUpdated`. The store's
   * own retained refs are not kind refs and call neither. This holds for a
   * receive that brings no new commit too: a ref that moves to a commit
   * the store holds already validates that commit against its own first
   * parent. A handler may so stage state in validatePush for its
   * `onRefUpdated` to install, as the skill kind does. A receive that
   * leaves the ref where it is calls no `onRefUpdated`. The one
   * exception to the lock span is `prepareReceivePack`, which validates
   * with no lock and so accepts only the workflow-run kind, whose
   * handler stages nothing.
   *
   * `topLevelTreePaths` lists the names directly under the prospective
   * tree root. `readBlob` reads any blob in the prospective tree by
   * repo-root-relative POSIX path (e.g. `greet/SKILL.md`). `listDir`
   * enumerates the names directly under a tree-root-relative POSIX
   * directory path (no trailing slash, no leading slash); pass the
   * empty string to list the root. Handlers that only need path-level
   * checks can ignore `readBlob` and `listDir`. `readBlob` throws
   * `NoBlobAtPathError` when the prospective tree holds no blob at the
   * path.
   *
   * Any other error from a read is a fault of the store, not of the
   * content. A handler that lets it propagate lets the substrate reject
   * a missing object as `missing_objects`, which makes a workflow-run
   * sender resend the full history; a returned rejection hides it.
   *
   * `priorReadBlob` and `priorListDir` mirror `readBlob` / `listDir`
   * against the parent commit's tree — the ref's tip at the moment
   * validatePush runs. Handlers use these to compare prospective
   * content against the immediately-prior bytes (e.g. enforcing
   * append-only invariants by rejecting any path whose prior bytes
   * differ from the prospective bytes). `priorReadBlob` returns
   * `null` when the path did not exist at the prior tree (or the
   * ref has no prior commit — first push). `priorListDir` returns
   * an empty array in the same cases.
   *
   * `principal` is the principal performing the push, the same value
   * fed to the `authorize` hook. Handlers use it for principal-vs-
   * payload cross-checks that a structural shape validator cannot
   * express (e.g. "only a `hub` principal may write a `CancelRequested`
   * whose origin is `hub-admin`").
   *
   * `changedPathPrefixes` is the set of repo-root-relative POSIX path
   * prefixes (each ending in `/`) under which this commit could have
   * mutated tree entries -- for a `writeTreePreservingPrefix`, the
   * replaced prefix; for a `writeTreeDelta`, the scope its caller
   * declared; for a received pack, the entries whose mode or object
   * differs from the parent commit. Every path the commit can have changed
   * relative to its parent is under one of these prefixes; any path
   * outside them is carried forward byte-identical by the substrate. It
   * is `undefined` when the substrate cannot bound the change set (a
   * plain `writeTree`, a delta declaring no scope, or a pack with no
   * parent to diff against), in which case every path is in scope.
   * Whatever the scope, a handler may skip a subtree whose tree OID
   * equals the parent's: the parent was validated when it was written. A
   * handler with per-subtree invariants that cannot be affected by a
   * commit outside that subtree (workflow-run's per-run append-only
   * log) uses this to skip re-validating subtrees the commit provably
   * did not touch; a handler with no such structure ignores it and
   * validates unconditionally.
   *
   * `priorListDirOids` mirrors `priorListDir` but returns each child
   * entry's git object id alongside its name, read straight from the
   * prior commit's tree (git trees are content-addressed, so the listing
   * already carries the OID). A handler that validates a large retained
   * subtree by its per-commit delta uses it to prove a retained entry is
   * byte-unchanged by OID equality instead of re-reading the blob. It
   * returns an empty array in the same cases as `priorListDir`.
   *
   * `listDirOids` is the prospective-side mirror of `priorListDirOids`:
   * each child entry's OID read straight from the prospective tree's
   * listing, so a handler comparing a retained subtree by OID gets the
   * prospective OID without re-reading the entry's bytes.
   *
   * Both listings carry each entry's `type`. A handler that needs a blob
   * at a path treats an entry of another type as absent, as
   * `priorReadBlob` does, because a tree can carry the same OID on both
   * sides.
   *
   * `validationScope` identifies a set of validatePush calls whose
   * results a handler may share. A pack receive passes one object for
   * every commit of the pack, and a write passes a new object. A handler
   * may key a cache of parsed blobs on it (for example in a `WeakMap`),
   * so a blob that many commits of one pack carry is parsed once. Such a
   * cache must key each entry by the blob's OID, because the bytes at a
   * path change between commits.
   */
  validatePush: (args: {
    repoId: RepoId;
    ref: string;
    principal: Principal;
    topLevelTreePaths: string[];
    readBlob: (path: string) => Promise<Uint8Array>;
    listDir: (path: string) => Promise<string[]>;
    listDirOids: (path: string) => Promise<CommittedTreeEntry[]>;
    priorReadBlob: (path: string) => Promise<Uint8Array | null>;
    priorListDir: (path: string) => Promise<string[]>;
    priorListDirOids: (path: string) => Promise<CommittedTreeEntry[]>;
    changedPathPrefixes?: ReadonlySet<string> | undefined;
    validationScope: object;
  }) => Promise<ValidatePushResult> | ValidatePushResult;
  /**
   * What the dispatch evidence that `validatePush` reported for a pack's
   * commits, oldest first, adds up to for the whole pack. A prepared
   * receive reports it before it moves the ref. A kind whose
   * `validatePush` reports no dispatch evidence leaves it out.
   */
  dispatchEvidenceOfPack?: (
    commits: readonly CommitDispatchEvidence[],
  ) => WorkflowDispatchEvidence;
  /**
   * Fired after a successful ref update from any operation. `oldSha`
   * is `null` when the ref did not exist before the update. The last
   * `validatePush` call for this ref validated `newSha`, in the same
   * lock span except for `prepareReceivePack`.
   */
  onRefUpdated: (args: {
    repoId: RepoId;
    ref: string;
    oldSha: string | null;
    newSha: string;
  }) => Promise<void> | void;
}

/**
 * A single child entry returned by `CommittedReads.listDir` and by the
 * `listDirOids` and `priorListDirOids` closures of `validatePush`. `name` is
 * the entry's own path segment (no parent prefix); `oid` is its git
 * object id; `type` is the git tree-entry kind. `oid` lets a consumer
 * read a blob's bytes via `readBlobByOid` without re-resolving the path,
 * and lets it prove a subtree byte-unchanged by OID equality.
 */
export type CommittedTreeEntry = {
  readonly name: string;
  readonly oid: string;
  readonly type: "blob" | "tree" | "commit";
};

/**
 * Cache-backed reads pinned to the commit a ref resolved to at the
 * moment `openCommittedReads` was called. Every read resolves against
 * the git object store, never the materialized working tree, so a
 * consumer observes committed state even when the on-disk checkout lags
 * the committed tree. The pin is fixed at open time: a concurrent commit
 * that advances the ref afterwards does not shift the reads, so an
 * enumerate-then-read sequence sees a single coherent snapshot.
 *
 * `listDir` returns the direct children of a repo-root-relative POSIX
 * directory path (no leading or trailing slash; the empty string lists
 * the root). A path that is absent, or resolves to a non-tree, lists as
 * the empty array — mirroring the prior-tree closures the substrate
 * hands a kind handler. `readBlobByOid` reads a blob's bytes by its
 * object id; a read fault surfaces as a thrown error rather than an
 * empty result so a consumer cannot silently degrade a missing object
 * into an absent event.
 */
export type CommittedReads = {
  listDir(relPath: string): Promise<CommittedTreeEntry[]>;
  readBlobByOid(oid: string): Promise<Uint8Array>;
  /**
   * The git tree object id of the subtree at `relPath` (the empty string
   * or "." is the commit's root tree), or `null` when `relPath` is absent
   * or resolves to a non-tree. This is the content identity a source
   * closure freezes for a package materialized from the tree: the sidecar
   * re-checks the checked-out subtree against it.
   */
  treeOid(relPath: string): Promise<string | null>;
};

/**
 * A call that moves a ref but cannot sync it, a prepared receive's
 * `commit()` included, runs the ref's hooks and then throws
 * `RefNotDurableError`; a write throws `WriteNotDurableError`.
 */
export interface RepoStore {
  /**
   * Bookkeeping primitive. Idempotent. Creates the repo directory
   * and initializes git when not already present. Not gated by
   * `authorize`: the only state it can produce is an empty repo, so
   * the higher-level question of who may mint a new `<kind>/<id>`
   * lives at the caller. The substrate also calls `initRepo`
   * internally from `writeTree` and `receivePack`, so first-touch
   * operations succeed without an explicit init call. A workflow-run
   * repo starts with no commit, so its refs are unborn and `opts` has
   * no effect; every other kind starts with a genesis commit on `main`.
   */
  initRepo(repoId: RepoId, opts?: InitRepoOpts): Promise<void>;
  writeTree(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    content: TreeContent,
  ): Promise<WriteResult>;
  /**
   * Read-then-write variant for use cases that mutate a single
   * directory subtree against its current contents (overwrite one
   * entry, delete one entry, augment by one entry). The substrate
   * enumerates blobs under `args.preservePrefix` while holding the
   * per-repo lock, invokes `args.merge` with those entries, and
   * commits the returned set as the new value of the prefix.
   *
   * Two concurrent callers targeting the same prefix serialize at the
   * lock, so the merge callback's pre-image is always the previous
   * commit's tip — there is no read-outside-the-lock window where one
   * caller could base its write on a stale view of the prefix.
   *
   * The substrate clears the prefix and commits internally; paths
   * outside the prefix are untouched.
   */
  writeTreePreservingPrefix(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    args: WriteTreePreservingPrefixArgs,
  ): Promise<WriteResult>;
  /**
   * Delta variant for mutating a few named entries in a large subtree
   * without re-materializing the untouched siblings. `computeDelta` runs
   * under the per-repo lock against the pinned parent tip and returns the
   * files to put and the paths to delete; everything else is carried
   * forward by object id. Use this over `writeTreePreservingPrefix` when
   * the untouched remainder of the prefix is large (e.g. a claim-check
   * move that adds one entry and deletes another while the consumed dedup
   * index carries forward unchanged).
   */
  writeTreeDelta(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    args: WriteTreeDeltaArgs,
  ): Promise<WriteResult>;
  /**
   * Receive a packfile and advance `ref` to `commitSha`.
   *
   * `expectedOldSha` is a compare-and-set guard the substrate runs
   * under the per-repo lock. Pass a SHA string to require the ref
   * currently points there; pass `null` to require the ref does not
   * yet exist. On mismatch the call throws `IncorrectOldValueError`
   * and leaves the ref untouched. The error covers three cases: the
   * caller required no ref but the ref exists, the caller expected a SHA
   * but the ref does not exist, and the ref points at a different SHA.
   *
   * The receive runs in git's receive-pack order: it validates the pack,
   * writes its objects into the repo, checks the update, and then runs
   * the compare-and-set. On a workflow-run branch (`refs/heads/`) the
   * update check refuses a commit that does not descend from
   * `expectedOldSha` with `NonFastForwardError`, before the
   * compare-and-set, so a stale push that is also not a descendant gets
   * that error. A refused update or compare-and-set keeps the pack's
   * objects, with no ref naming them.
   *
   * Callers that do not have the old SHA in hand should resolve it
   * via `resolveRef` first; the substrate exposes no force-write
   * mode because silently overwriting a losing concurrent update is
   * never the right behavior.
   *
   * Returns the runs the received pack drove to a terminal event,
   * aggregated across every commit it carried. The kind handler
   * detects terminal-ness authoritatively during validation; the
   * substrate forwards it so a caller can react (flip the run's DB
   * row, deactivate its principal) without re-deriving terminal-ness
   * from the committed path shape. Empty for kinds and packs that
   * produce none.
   *
   * The pack is validated before it enters the repo, so a pack that
   * fails validation is never visible to any reader.
   */
  receivePack(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    pack: Uint8Array,
    commitSha: string,
    expectedOldSha: string | null,
  ): Promise<NewlyTerminalRun[]>;
  createPack(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    pinned?: { commitSha: string; retain: boolean },
  ): Promise<{ pack: Uint8Array; commitSha: string; ref: string }>;
  /**
   * Commit the "last shipped tip" for an incremental (`workflow-run`)
   * pack ref, advancing the cursor `createPack` walks back to. The
   * caller invokes this only once the receiver has acked the transfer
   * that shipped `commitSha`, or reported holding it, so an incremental
   * pack the receiver never acknowledged — a transfer a reconnect
   * cancelled before its ack — leaves the cursor where it was and the
   * next `createPack` re-ships the un-acked commits. Building a pack
   * must NOT advance the cursor itself: a built-but-un-acked transfer
   * would then strand the receiver with a chain whose base commit the
   * pack omits. The cursor lives as long as the store. A no-op for
   * kinds whose packs are not incremental.
   */
  commitPackedTip(repoId: RepoId, ref: string, commitSha: string): void;
  /**
   * Drop the "last shipped tip" of an incremental (`workflow-run`) pack
   * ref, so the next `createPack` ships the ref's full history. The
   * caller invokes this when the receiver reports that it lacks objects
   * the cursor says it holds, or may hold less than it acked. A no-op
   * for kinds whose packs are not incremental.
   */
  forgetPackedTip(repoId: RepoId, ref: string): void;
  /**
   * The "last shipped tip" `createPack` walks back to for an incremental
   * (`workflow-run`) pack ref, as `commitPackedTip` left it; null when
   * there is none, or `forgetPackedTip` dropped it, and for kinds whose
   * packs are not incremental.
   */
  packedTip(repoId: RepoId, ref: string): string | null;
  resolveRef(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    opts?: RefReadOpts,
  ): Promise<string | null>;
  /**
   * Enumerate the repo's refs (branches and tags), lexicographically
   * sorted by name. The principal is gated under the same
   * `resolveRef` action that `resolveRef` itself enforces — the
   * substrate does not duplicate the check on a per-ref basis. When
   * the on-disk repo does not yet exist (the bookkeeping primitive
   * `initRepo` has never been called), the result is the empty list.
   */
  listRefs(
    principal: Principal,
    repoId: RepoId,
    opts?: RefReadOpts,
  ): Promise<RefEntry[]>;
  /**
   * Resolve HEAD into the ref it symbolically points at plus the SHA
   * that ref currently resolves to. The principal is gated under the
   * same `resolveRef` action that `resolveRef` and `listRefs`
   * enforce. Returns `null` when:
   *   - The on-disk repo does not yet exist (mirrors `listRefs`'s
   *     empty-list contract for uninitialised repos).
   *   - HEAD is detached (no symbolic target).
   *   - HEAD's symbolic target does not resolve (unborn ref).
   * The smart-HTTP advertise layer uses the result to emit
   * `symref=HEAD:<target>` so stock `git clone` lands on a real
   * branch instead of leaving the working tree unborn.
   */
  resolveHead(
    principal: Principal,
    repoId: RepoId,
    opts?: RefReadOpts,
  ): Promise<{ symbolicTarget: string; sha: string } | null>;
  /**
   * Synchronously return the directory backing the repo, as a path in
   * the store's runtime. The path is the result of composing the
   * substrate's `dataDir`, the kind handler's `directoryPrefix`, and the
   * validated `repoId.id`. This carries no authorize gate: it is a pure
   * path computation. Consumers of the path (the smart-HTTP wire
   * handlers) remain authorize-gated through the substrate methods
   * they reach into for ref-listing and pack negotiation.
   */
  getRepoDir(repoId: RepoId): string;
  /**
   * Read-only access to the store's runtime, for the directories
   * `getRepoDir` names. It does not check that a path is one of them. A
   * consumer reads a repository directory through this, never through a
   * filesystem of its own.
   */
  readonly directoryReads: RepoDirectoryReads;
  /**
   * Open cache-backed reads of the committed tree at `ref`'s tip. The
   * ref is resolved once, at call time, and every read the returned
   * handle serves is pinned to that commit and resolves through the git
   * object store — not the materialized working tree `getRepoDir` points
   * at. A consumer that must observe committed state (e.g. start-time
   * recovery reconstructing a ledger from the persisted log) reads
   * through this rather than the working tree, which a non-atomic
   * post-commit materialization can leave lagging on a contended
   * filesystem.
   *
   * Gated under the same `resolveRef` action as `resolveRef` / `listRefs`
   * / `subscribe`. Returns `null` when the repo does not yet exist
   * (mirrors `listRefs`'s empty-list contract for uninitialised repos)
   * or when `ref` does not resolve to a commit.
   */
  openCommittedReads(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    opts?: RefReadOpts,
  ): Promise<CommittedReads | null>;
  /**
   * Open cache-backed reads of the committed tree at an explicit commit,
   * the by-SHA counterpart of `openCommittedReads`. A consumer that
   * already holds a commit id — e.g. the `newSha`/`oldSha` of a
   * ref-update event it is diffing — reads that exact commit through
   * this, even after the ref has advanced past it. Every read the handle
   * serves resolves through the git object store, pinned to `commitSha`.
   *
   * Gated under the same `resolveRef` action as `openCommittedReads`.
   * `commitSha` is validated at the boundary: a malformed SHA throws
   * `commit_sha_invalid`. Returns `null` when the repo does not yet exist
   * or when `commitSha` names no commit object in the object store (an
   * annotated tag is not peeled), so a caller diffing a commit the repo
   * does not hold gets an empty view rather than a mid-walk throw.
   */
  openCommittedReadsAtCommit(
    principal: Principal,
    repoId: RepoId,
    commitSha: string,
    opts?: RefReadOpts,
  ): Promise<CommittedReads | null>;
  /**
   * Tail a ref's commit log. Returns an async iterator that emits
   * `{ seq, event }` entries: one per commit on the ref. `seq` is
   * zero-indexed at the ref's root commit and counts ancestors
   * walking forward to HEAD, so the same commit always carries the
   * same `seq` across restarts. A history with a missing parent (a
   * pack that carries only its tip) replays no entries. Its live `seq` advances by the readable commits each
   * update adds while the ref has a subscriber, and starts again from
   * 0 at the oldest readable commit after a restart or after an update
   * with no subscriber. The emitted `event` is
   * the substrate-level commit descriptor; consumers that need richer
   * shapes layer their own decoding on top.
   *
   * Cancellation: when `opts.signal` aborts, the iterator ends
   * cleanly (no throw from the consumer's `for await`). The
   * substrate releases the watcher slot on the same abort tick.
   *
   * Replay vs live:
   *   - `from: { seq: number }` enumerates every prior commit on the
   *     ref whose computed `seq` is >= the supplied number, then
   *     transitions to live mode and continues with new commits.
   *   - `from: "head"` records HEAD-of-ref at subscribe time and
   *     emits only commits that land strictly after.
   *
   * Backpressure: events are buffered in userspace bounded by
   * `bufferLimit` (default 1024). On overrun the iterator throws a
   * loud error; silent drop would corrupt audit. Consumers that
   * cannot keep up are expected to abort.
   *
   * The substrate's vocabulary is the ref-update envelope. Consumers
   * that need to filter on a richer event kind (e.g. a workflow-event
   * `type` discriminator committed at the new ref) layer a decoder on
   * top — see `subscribeKind` for the typed entrypoint that loads the
   * committed payload, narrows it with an arktype validator, and
   * applies a per-call kind filter.
   *
   * Delivery count: a store in a workflow child process feeds the runs
   * that the child's quiet check watches. Such a store holds one count
   * per subscriber with the workflow runtime's `beginDelivery` while any
   * commit is buffered for that subscriber or handed out and the consumer
   * has not come back for the next entry. It fans out before the write
   * returns, so that the writer's own count hands over with no gap. It
   * counts for every subscriber: counting too much only delays quiet,
   * while counting too little lets the child stop while a run is about to
   * act. A store that serves no quiet check does not count.
   */
  subscribe(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    opts: {
      signal: AbortSignal;
      from: "head" | { seq: number };
      bufferLimit?: number;
    },
  ): AsyncIterableIterator<{ seq: number; event: unknown }>;
}

/**
 * Substrate-level event shape emitted by `RepoStore.subscribe`.
 * Each successful commit on a watched ref produces one event with
 * this shape. The substrate is schema-agnostic; higher layers that
 * want to surface richer event vocabularies build their own decoders
 * on top (see `subscribeKind` for the workflow-event entrypoint).
 */
export type RepoStoreSubscribeEvent = {
  readonly type: "ref.updated";
  readonly ref: string;
  readonly oldSha: string | null;
  readonly newSha: string;
};

/**
 * The outcome of a prepared receive's `commit()` that the compare-and-set
 * passed. The ref is at the pack's tip.
 */
export type PackCommitResult = {
  readonly kind: "applied";
  /**
   * True when the ref may now also reach commits the store already
   * held that this receive did not validate, such as commits of
   * another ref: the findings and the prepared dispatch evidence leave
   * those out.
   */
  readonly findingsPartial: boolean;
} & Readonly<Omit<PushFindings, "dispatchEvidence">>;

/**
 * A pack that `prepareReceivePack` staged, validated and wrote into the
 * repo, where no ref names its objects yet. `commit()` moves the ref;
 * `discard()` leaves the ref and the objects as they are.
 */
export type PreparedReceivePack = {
  /** What every commit of the pack records about dispatches. */
  readonly dispatchEvidence: WorkflowDispatchEvidence;
  commit(): Promise<PackCommitResult>;
  discard(): Promise<void>;
};

/**
 * A write whose ref names its commit but could not be synced. It carries
 * what the write would have returned, so the caller can finish the work the
 * commit implies before it fails.
 */
export class WriteNotDurableError extends RefNotDurableError {
  readonly result: WriteResult;

  constructor(notDurable: RefNotDurableError, result: WriteResult) {
    super(notDurable.ref, notDurable.oid, notDurable.cause);
    this.name = "WriteNotDurableError";
    this.result = result;
  }
}

/** A `validatePush` read found no blob at its path in the prospective tree. */
export class NoBlobAtPathError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "NoBlobAtPathError";
  }
}

/**
 * A receive's compare-and-set found the ref at a different value than
 * the caller expected, so the ref does not move. `expected` is null when
 * the caller required the ref not to exist; `observed` is null when the
 * ref does not exist.
 */
export class IncorrectOldValueError extends Error {
  readonly ref: string;
  readonly expected: string | null;
  readonly observed: string | null;

  constructor(
    ref: string,
    expected: string | null,
    observed: string | null,
    options?: ErrorOptions,
  ) {
    super(
      `incorrect_old_value: ref ${ref} expected ${String(expected)} but found ${String(observed)}`,
      options,
    );
    this.name = "IncorrectOldValueError";
    this.ref = ref;
    this.expected = expected;
    this.observed = observed;
  }
}

/**
 * A workflow-run receive of an update to an existing branch
 * (`refs/heads/`) found that the old tip its sender named, or the new tip
 * it pushed, is not a commit the store holds, so it cannot check that the
 * push descends from the old tip, and the ref does not move. Git's
 * receive-pack answers such an update `bad ref` under
 * receive.denyNonFastForwards, and does not peel an annotated tag. The
 * ref's tip is not part of the answer: the sender learns it from a fresh
 * advertisement. `nonCommitNewSha` is the new tip when it is the one that
 * is not a commit, and null when the old tip is.
 */
export class BadRefError extends Error {
  readonly ref: string;
  readonly oldSha: string;
  readonly nonCommitNewSha: string | null;

  constructor(
    ref: string,
    oldSha: string,
    nonCommitNewSha: string | null,
    options?: ErrorOptions,
  ) {
    super(
      nonCommitNewSha === null
        ? `bad_ref: the old tip ${oldSha} named for ${ref} is not a commit the receiver holds`
        : `bad_ref: the new tip ${nonCommitNewSha} pushed to ${ref} is not a commit`,
      options,
    );
    this.name = "BadRefError";
    this.ref = ref;
    this.oldSha = oldSha;
    this.nonCommitNewSha = nonCommitNewSha;
  }
}

/**
 * A receive's ref transaction found that the new tip is not a commit, so
 * the ref does not move. Git answers `invalid new value provided` for a
 * branch (`refs/heads/`). Git lets a ref outside `refs/heads/` name any
 * object, but every Hub kind reads a tree from its ref's tip, so the Hub
 * refuses such an update the same way. An annotated tag is not peeled to
 * the commit it names, as git does not peel it.
 */
export class InvalidNewValueError extends Error {
  readonly ref: string;
  readonly newSha: string;

  constructor(ref: string, newSha: string, options?: ErrorOptions) {
    super(
      `invalid_new_value: the new tip ${newSha} pushed to ${ref} is not a commit`,
      options,
    );
    this.name = "InvalidNewValueError";
    this.ref = ref;
    this.newSha = newSha;
  }
}

/**
 * A workflow-run receive found that the commit pushed to a branch
 * (`refs/heads/`) does not descend, on first parents, from the old tip its
 * sender named, so the ref does not move. `oldSha` is that old tip, which
 * can be any commit the store holds. A push that names no old tip is a
 * create and skips this check.
 */
export class NonFastForwardError extends Error {
  readonly ref: string;
  readonly commitSha: string;
  readonly oldSha: string;

  constructor(
    ref: string,
    commitSha: string,
    oldSha: string,
    options?: ErrorOptions,
  ) {
    super(
      `non_fast_forward: commit ${commitSha} does not descend from ${oldSha}, the old tip named for ${ref}`,
      options,
    );
    this.name = "NonFastForwardError";
    this.ref = ref;
    this.commitSha = commitSha;
    this.oldSha = oldSha;
  }
}

/**
 * A prepared receive found that its repository was removed after the
 * pack was staged. The pack is not at fault, and the error lets a caller
 * tell this case apart from a fault in the pack.
 */
export class RepoRemovedDuringReceiveError extends Error {
  readonly repoId: RepoId;

  constructor(repoId: RepoId, options?: ErrorOptions) {
    super(
      `repo_removed: ${repoId.kind}/${repoId.id} was removed during a pack receive`,
      options,
    );
    this.name = "RepoRemovedDuringReceiveError";
    this.repoId = repoId;
  }
}

/**
 * A prepared receive of the tip its ref was checked at, which relied on
 * that check and walked no tree, found the ref at its old tip, not at the
 * pack tip, when it committed. The store trusts a check only while the ref
 * is at the tip checked, so the receive cannot move the ref. Neither the
 * pack nor the sender is at fault: a sender that sends again is staged
 * against the ref's live tip.
 */
export class CheckedTipMovedError extends Error {
  readonly ref: string;
  readonly commitSha: string;
  readonly liveTip: string | null;

  constructor(ref: string, commitSha: string, liveTip: string | null) {
    super(
      `checked_tip_moved: ${ref} moved from ${commitSha} to ${liveTip ?? "nothing"} after a receive that relied on its check at ${commitSha} was staged`,
    );
    this.name = "CheckedTipMovedError";
    this.ref = ref;
    this.commitSha = commitSha;
    this.liveTip = liveTip;
  }
}

/**
 * Reads of a store's repository directories. `gitFs` is an isomorphic-git
 * client that rejects every write.
 */
export type RepoDirectoryReads = {
  readonly path: StoragePath;
  readonly gitFs: FsClient;
  readFile(filepath: string): Promise<Uint8Array>;
  readTextFile(filepath: string): Promise<string>;
  readdir(filepath: string): Promise<string[]>;
  stat(filepath: string): Promise<FileSystemStat>;
  collectReachableObjects: IsogitStorage["collectReachableObjects"];
  createNegotiatedPack: IsogitStorage["createNegotiatedPack"];
};
