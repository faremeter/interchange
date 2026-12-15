import git, {
  type CommitObject,
  type FsClient,
  type TreeEntry,
} from "isomorphic-git";
import { createSSHSignature } from "@intx/crypto";
import {
  createIsogitStorage,
  flushRuntime,
  HUB_REF_NAMESPACE,
  isValidRefName,
  RefNotDurableError,
  syncPath,
  type CommitSigner,
  type InitRepoOpts as StorageInitRepoOpts,
  type NormalizedStorageRuntime,
  type StagedPack,
  type StorageRuntime,
} from "@intx/storage-isogit";
import { hasCode } from "@intx/types/has-code";
import { sha256Hex } from "@intx/types/hex";
import { getLogger } from "@intx/log";
import { createRepoDirectoryReads } from "./directory-reads";
import type {
  AuthorizeFn,
  CommittedReads,
  CommittedTreeEntry,
  InitRepoOpts,
  KindHandler,
  NewlyTerminalRun,
  PackCommitResult,
  PreparedReceivePack,
  Principal,
  PushFindings,
  RefEntry,
  RefReadOpts,
  RepoAction,
  RepoId,
  RepoKind,
  RepoStore,
  RepoStoreSubscribeEvent,
  TreeContent,
  WriteResult,
  WriteTreeDeltaArgs,
  WriteTreePreservingPrefixArgs,
} from "./types";
import {
  BadRefError,
  IncorrectOldValueError,
  InvalidNewValueError,
  isPlainPathSegment,
  NoBlobAtPathError,
  NonFastForwardError,
  RepoRemovedDuringReceiveError,
  SAFE_REPO_ID,
  UnreadPackTipMovedError,
  WriteNotDurableError,
} from "./types";
import {
  NO_DISPATCH_EVIDENCE,
  type WorkflowDispatchEvidence,
} from "../workflow-dispatch-evidence";
import {
  WORKFLOW_RUN_RUNS_PREFIX,
  WORKFLOW_RUN_STEPS_DIR,
} from "../workflow-run-layout";

const DEFAULT_SUBSCRIBE_BUFFER_LIMIT = 1024;
const DEFINITION_REF_NAMESPACE = `${HUB_REF_NAMESPACE}/workflow-definitions`;

type SubscribeEntry = { seq: number; event: unknown };

type SubscriberState = {
  bufferLimit: number;
  buffer: SubscribeEntry[];
  closed: boolean;
  error: Error | null;
  waiter: ((value: IteratorResult<SubscribeEntry>) => void) | null;
};

const AUTHOR = {
  name: "interchange-hub",
  email: "hub@interchange.local",
};

const logger = getLogger(["hub", "repo-store"]);

type SigningKey = { privateKey: Uint8Array; publicKey: Uint8Array };

/**
 * In-process push-serialization lock. Keyed by `${kind}/${id}`. Each
 * entry holds the tail of the chain of in-flight critical sections for
 * that repo; the next acquirer awaits the current tail and replaces it
 * with its own pending completion. On release the tail-check
 * (`if (locks.get(key) === myTail) locks.delete(key)`) prevents the map
 * from leaking entries once the chain drains.
 *
 * Single-process assumption: this protects against concurrent operations
 * inside a single hub instance. Cross-process serialization (e.g. a
 * second hub replica or an external git client touching the same
 * on-disk repo) would need a filesystem-backed lock; the migration path
 * is to swap the body of `withRepoLock` for an FS-lock acquire/release
 * around the same critical section.
 */
const locks = new Map<string, Promise<void>>();

async function withRepoLock<T>(
  repoId: RepoId,
  fn: () => Promise<T>,
): Promise<T> {
  const key = `${repoId.kind}/${repoId.id}`;
  const previous = locks.get(key) ?? Promise.resolve();
  let releaseFn: () => void = () => undefined;
  const tail = new Promise<void>((resolve) => {
    releaseFn = resolve;
  });
  locks.set(key, tail);
  try {
    await previous;
    return await fn();
  } finally {
    if (locks.get(key) === tail) {
      locks.delete(key);
    }
    releaseFn();
  }
}

/**
 * Repo dirs whose leftover staged packs and write temporaries this process
 * has removed, and whose damaged packs it has repaired or set aside, by the
 * runtime that holds them. Each leftover lives only as long as the receive
 * or write that made it, so one this process did not make was left by a
 * crash, and nothing can name it again; this process syncs every index
 * before it renames it, so only a crash before it started can have damaged
 * one. Process-wide like `locks`, because two stores over one runtime share
 * its repos, and keyed by runtime, because stores over separate runtimes
 * can name different repos by the same path.
 */
const cleanedStagingDirs = new WeakMap<NormalizedStorageRuntime, Set<string>>();

function cleanedStagingDirsOf(runtime: NormalizedStorageRuntime): Set<string> {
  let dirs = cleanedStagingDirs.get(runtime);
  if (dirs === undefined) {
    dirs = new Set();
    cleanedStagingDirs.set(runtime, dirs);
  }
  return dirs;
}

// A write names each path as plain relative segments. A prefix keeps its
// trailing slash.
function isPlainRelativePath(p: string, isPrefix: boolean): boolean {
  const body = isPrefix && p.endsWith("/") ? p.slice(0, -1) : p;
  return body.split("/").every(isPlainPathSegment);
}

// Without the trailing slash a prefix also matches its siblings by
// string prefix: `run` covers every path under `runs/`.
function isPlainDirPrefix(p: string): boolean {
  return p.endsWith("/") && isPlainRelativePath(p, true);
}

function isAbsentPathError(cause: unknown): boolean {
  return (
    hasCode(cause) && (cause.code === "ENOENT" || cause.code === "ENOTDIR")
  );
}

export type CreateRepoStoreConfig = {
  /**
   * Filesystem the store keeps its repositories in. Node hosts pass
   * `createNodeStorageRuntime()` from `@intx/storage-isogit/node`.
   *
   * Stores over the same backing storage in one process must share one
   * `StorageRuntime` instance so sync records and leftover-cleanup state stay
   * aligned across them.
   */
  runtime: StorageRuntime;
  /** Root directory of the repositories, as a path in `runtime`. */
  dataDir: string;
  signingKey: SigningKey;
  /**
   * Handler map keyed by repo kind. The substrate throws at request
   * time when a kind has no registered handler, so callers may omit
   * kinds they do not service (e.g. a per-asset-kind store that only
   * registers `skill`).
   */
  handlers: Partial<Record<RepoKind, KindHandler>>;
  authorize: AuthorizeFn;
  /**
   * Optional per-repo signing callback. When supplied and the callback
   * returns a `CommitSigner` for the given `repoId`, the substrate
   * passes that signer to `initRepo` so the genesis commit is authored
   * as `interchange-hub` and signed. When the callback returns
   * `undefined`, or the field is omitted entirely, the substrate falls
   * back to the unsigned harness-authored genesis. A workflow-run repo
   * starts with no commit, so the substrate does not call it for one.
   */
  signingCallback?: (repoId: RepoId) => CommitSigner | undefined;
};

/**
 * A `RepoStore` that owns its repositories in its storage runtime and can
 * remove one.
 */
export type LocalRepoStore = RepoStore & {
  /**
   * The runtime the repositories live in. The sidecar's deploy router
   * reaches it through the pack-pushing wrapper, for the run records and
   * child state kept beside its repositories. Consumers that only read a
   * `RepoStore` get `directoryReads`.
   */
  readonly normalizedRuntime: NormalizedStorageRuntime;
  /**
   * Delete a repository and forget everything the store keeps in memory about
   * it, under its lock, so a repository created again at the same id starts
   * from nothing. A missing repository is not an error. `last` names an entry
   * of the repository's directory removed only after every other one, so a
   * crash partway through leaves it in place. Removal is durable before
   * returning; sync failures propagate.
   */
  removeRepo(repoId: RepoId, opts?: { readonly last?: string }): Promise<void>;
  /**
   * Receive a pack in two steps, so the slow validation holds no lock.
   * Under the repo lock, stage the pack where no reader finds it and find
   * its new commits; then validate each commit with no lock held, and,
   * under the repo lock again, publish a pack that passes, mostly as loose
   * objects, synced, before prepare checks the ref update and returns. A
   * new commit that adds or changes an entry whose object neither the pack
   * nor the store holds fails as `missing_objects`. On a ref whose tip the
   * store has not checked (see `RefVouch`), each new commit's tree is
   * walked whole.
   *
   * Prepare writes the pack's objects even when its update check or
   * `commit()` then refuses the push, so a pack restores an object the
   * store lost. An object the store holds is kept in place without being
   * read, so one a crash left torn stays torn. A pack whose tip is the tip
   * of a checked ref is not read: the store vouches for every object that
   * tip reaches.
   *
   * On a branch (`refs/heads/`), prepare then refuses a pack that does not
   * descend from `expectedOldSha` with `NonFastForwardError`, as git does
   * under receive.denyNonFastForwards. It reads `expectedOldSha` from the
   * object store, so a commit no ref reached counts, and refuses with
   * `BadRefError` an `expectedOldSha` the store does not hold as a commit
   * object, an annotated tag included, or a `commitSha` that is not a
   * commit object. An `expectedOldSha` in the pack's own chain is not
   * refused here; `commit()` compares it with the live tip.
   *
   * The returned `commit()` takes the repo lock and moves `ref` to
   * `commitSha`, durably, only while the live tip is `expectedOldSha`. It
   * is left with the ref only, so a caller can run it under a lock of its
   * own, though its repo lock can wait for another receive into the repo
   * to publish. The ref can move while the pack validates, so a live tip
   * other than `expectedOldSha` fails with `IncorrectOldValueError`, even
   * one that holds `commitSha`. Past that check, a `commitSha` that is not
   * a commit object fails with `InvalidNewValueError`, on any ref, since
   * every kind reads a tree from its ref's tip. When `expectedOldSha` is
   * `commitSha`, the ref stays where it is and no hook runs. When
   * `expectedOldSha` is a commit of this pack, only the findings of the
   * later commits are returned.
   *
   * `discard()` takes the repo lock and ends the receive without moving
   * the ref; the published objects stay, with no ref naming them. Either
   * call ends the receive: `discard()` then does nothing, and `commit()`
   * fails. Throws `RepoRemovedDuringReceiveError`, from the validation or
   * from `commit()`, when `removeRepo` removed the repo after the pack was
   * staged.
   *
   * Only for the workflow-run kind. The validation runs with no repo
   * lock, so the kind's validatePush must hold no state for
   * onRefUpdated, and no pack may be removed during the validation.
   * Throws for any other kind.
   *
   * `expectedOldSha` is the tip of `ref` the sender last saw on this store,
   * or null when it saw none.
   */
  prepareReceivePack(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    pack: Uint8Array,
    commitSha: string,
    expectedOldSha: string | null,
  ): Promise<PreparedReceivePack>;
};

export function createRepoStore(config: CreateRepoStoreConfig): LocalRepoStore {
  const { signingKey, handlers, authorize, signingCallback } = config;
  const storage = createIsogitStorage(config.runtime);
  const {
    initRepo: storageInitRepo,
    createDeployPack,
    createDurableObjectWrites,
    createObjectPresence,
    holdSyncRecord,
    pathExists,
    removeOrphanPackIndexes,
    removeStagedPacks,
    repairDamagedPacks,
    stagePack,
    syncObjectsAndRefs,
    syncRepositoryDurably,
    writeRefDurably,
    normalizedRuntime,
  } = storage;
  const { fs: storageFs, path } = normalizedRuntime;
  const fs = storageFs.git;
  // The storage calls resolve each repo dir they are given, so the store's
  // own reads must use resolved dirs too to name the same paths.
  const dataDir = path.resolve(config.dataDir);
  const cleanedDirs = cleanedStagingDirsOf(normalizedRuntime);

  // Per-repo-directory isomorphic-git memoization cache. The store
  // threads that dir's cache through every index-touching and
  // object-reading git.* call, so isomorphic-git reuses the parsed
  // on-disk index across the repo's serialized write sequence instead
  // of re-reading and re-parsing it on every git.add / remove /
  // updateIndex / commit / listFiles, and reuses loaded packfiles across
  // object reads. The index-free tree assembly (git.writeTree /
  // git.writeBlob) uses no index and threads no cache. Every index
  // mutation runs under withRepoLock, so the parsed index in a
  // long-lived per-repo cache never races a concurrent mutator. Object
  // reads can share the cache without the lock: a prepared pack receive
  // validates unlocked, and a loaded pack is only read, never changed.
  //
  // For objects, isomorphic-git caches packfiles, not objects. Its
  // `PackfileCache` maps a pack's .idx filename to the parsed index, the
  // .pack bytes (read on first use) and the promise of the one SHA-1
  // check of those bytes. Each loaded pack also keeps some parsed objects
  // by their offset in that pack. Loose objects are not cached.
  //
  // The cache stays a pure accelerator, never a second source of truth,
  // because the on-disk repo remains authoritative on every axis:
  // isomorphic-git persists the index to disk on each dirty mutation and
  // re-reads it on a stat mismatch; every packed read lists objects/pack
  // again, so a new pack is found and a removed pack is not consulted;
  // and refs are not cached at all — resolveRef and friends take no
  // cache — so the cache can never serve a stale ref tip.
  //
  // The cache keys a pack by its filename, so it depends on pack names
  // that never repeat with different bytes. @intx/storage-isogit names a
  // received pack `pack-recv-<transferId>`, where the receive draws a
  // random transferId. Thus a pack receive needs no invalidation after it
  // writes objects and moves a ref. A receive validates a pack through a
  // view that shows the staged pack in objects/pack under a name of the
  // view's own, which sorts first. Its publish either moves the pack
  // there under its `pack-recv-` name, which the next read loads again,
  // or writes its objects as loose objects. The entry the validation
  // loaded, like one for a rejected pack, stays until the next budget
  // rebuild, but the directory listing never names that pack, so no read
  // uses it. A moved pack is cached under both names until then. These
  // properties also make it safe to drop a dir's cache at any instant: the
  // next call just re-reads from disk.
  //
  // Two bounds keep a long-lived store from retaining parsed packfiles
  // (and their pack bytes) without limit: a dir's cache is rebuilt once
  // it has served GIT_CACHE_MAX_OPS calls, and the store holds at most
  // GIT_CACHE_MAX_REPOS dir caches, evicting the least-recently-used. A
  // pack receive takes its dir's cache at most once for each of its
  // stage, validation, publish and update check, and uses it for all of
  // the reads in each, so a long validation loads and verifies each pack
  // once. Its commit only moves the ref. Each step charges its calls to the entry when it ends
  // (`chargeGitCache`), so the budget still bounds the cache between
  // receives. When a validation takes the entry over the budget, the
  // next call that takes the dir's cache rebuilds it.
  const GIT_CACHE_MAX_OPS = 8192;
  const GIT_CACHE_MAX_REPOS = 256;
  type RepoGitCache = { cache: object; ops: number };
  const gitCaches = new Map<string, RepoGitCache>();
  function cacheFor(dir: string): object {
    let entry = gitCaches.get(dir);
    if (entry === undefined) {
      entry = { cache: {}, ops: 0 };
    } else {
      // Re-insert so this dir ranks most-recently-used for the LRU
      // eviction below; rebuild once it has spent its op budget.
      gitCaches.delete(dir);
      if (entry.ops >= GIT_CACHE_MAX_OPS) entry = { cache: {}, ops: 0 };
    }
    entry.ops += 1;
    gitCaches.set(dir, entry);
    while (gitCaches.size > GIT_CACHE_MAX_REPOS) {
      const lru = gitCaches.keys().next().value;
      if (lru === undefined) break;
      gitCaches.delete(lru);
    }
    return entry.cache;
  }
  function invalidateGitCache(dir: string): void {
    gitCaches.delete(dir);
  }
  // Add a finished receive's git calls to its dir's entry. Nothing is
  // charged when the entry no longer holds that cache: an LRU eviction
  // or a budget rebuild during the receive already dropped it.
  function chargeGitCache(dir: string, cache: object, ops: number): void {
    const entry = gitCaches.get(dir);
    if (entry !== undefined && entry.cache === cache) entry.ops += ops;
  }

  // A parsed tree with its entries also keyed by name, so a path
  // segment resolves by one lookup instead of a scan of the entries. A
  // flat directory such as `runs/<runId>/events/` grows by one entry per
  // commit, and a receive resolves many paths through it.
  type ParsedTree = {
    entries: TreeEntry[];
    byName: ReadonlyMap<string, TreeEntry>;
  };

  // The object reads that the tree resolvers and closure builders below
  // go through. `cache` gives the isomorphic-git cache for one call.
  type ObjectReads = {
    cache: () => object;
    readCommit: (oid: string) => Promise<CommitObject>;
    readTree: (oid: string) => Promise<ParsedTree>;
    readBlob: (oid: string) => Promise<Uint8Array>;
  };

  // `gitFs` is the client the reads go through: the repo's own `fs`, or
  // a staged pack's view, which also finds the objects of that pack.
  function readsWith(
    dir: string,
    gitFs: FsClient,
    cache: () => object,
  ): ObjectReads {
    return {
      cache,
      readCommit: (oid) =>
        readingObject(
          oid,
          async () =>
            (await git.readCommit({ fs: gitFs, dir, cache: cache(), oid }))
              .commit,
        ),
      readTree: (oid) =>
        readingObject(oid, async () => {
          const { tree } = await git.readTree({
            fs: gitFs,
            dir,
            cache: cache(),
            oid,
          });
          return {
            entries: tree,
            byName: new Map(tree.map((e) => [e.path, e])),
          };
        }),
      readBlob: (oid) =>
        readingObject(
          oid,
          async () =>
            (await git.readBlob({ fs: gitFs, dir, cache: cache(), oid })).blob,
        ),
    };
  }

  // isomorphic-git reports an object a crash left torn without naming it,
  // so a read that fails for any reason but a missing object names it. A
  // missing one keeps its error, which callers test for.
  async function readingObject<T>(
    oid: string,
    read: () => Promise<T>,
  ): Promise<T> {
    try {
      return await read();
    } catch (cause) {
      if (hasCode(cause) && cause.code === "NotFoundError") throw cause;
      throw new Error(
        `cannot read object ${oid}: ${cause instanceof Error ? cause.message : String(cause)}`,
        { cause },
      );
    }
  }

  // Reads outside a pack receive. Each call takes the dir's cache from
  // `cacheFor`, so each call counts against the op budget.
  function dirReads(dir: string): ObjectReads {
    return readsWith(dir, fs, () => cacheFor(dir));
  }

  // Reads that keep each parsed commit and tree for the life of the
  // returned object, so path lookups that each walk from the root parse
  // every tree once. An oid's object never changes, so it cannot go stale.
  function memoizedDirReads(dir: string): ObjectReads {
    const raw = dirReads(dir);
    return {
      ...raw,
      readCommit: windowedMemo(raw.readCommit).get,
      readTree: windowedMemo(raw.readTree).get,
    };
  }

  // One isomorphic-git cache for a span of reads: a step of a pack
  // receive, or a walk that numbers a ref update or seeds a
  // subscriber. The span loads and SHA-1-verifies each pack once,
  // however many reads it makes. `fn` gets the cache as a thunk that
  // counts each call, and the count is charged to the dir's entry when
  // the span ends.
  async function withReceiveCache<T>(
    dir: string,
    fn: (cache: () => object) => Promise<T>,
  ): Promise<T> {
    const cache = cacheFor(dir);
    let ops = 0;
    try {
      return await fn(() => {
        ops += 1;
        return cache;
      });
    } finally {
      chargeGitCache(dir, cache, ops);
    }
  }

  // Reads for the validation of one pack receive. The parsed commits
  // and trees are kept, but only for a window of two commits: the commit
  // under validation and its parent, which the prior-side reads use.
  // `advance` moves the window to the next commit. A memo that kept
  // every commit would grow as the square of the history: a flat
  // `runs/<runId>/events/` directory has a new tree version in each
  // commit.
  function receiveReads(
    dir: string,
    gitFs: FsClient,
    cache: () => object,
  ): { reads: ObjectReads; advance: () => void } {
    const raw = readsWith(dir, gitFs, cache);
    const commits = windowedMemo(raw.readCommit);
    const trees = windowedMemo(raw.readTree);
    return {
      reads: { ...raw, readCommit: commits.get, readTree: trees.get },
      advance: () => {
        commits.advance();
        trees.advance();
      },
    };
  }

  // Memoize `load` for the current window and the window before it. A
  // hit in the earlier window is copied to the current one, so a value
  // that each commit reads loads once, not once per two commits. The
  // pending load is kept, so concurrent reads of one oid share it, and a
  // failed load is dropped so a long-lived memo does not keep the error.
  function windowedMemo<T>(load: (oid: string) => Promise<T>): {
    get: (oid: string) => Promise<T>;
    advance: () => void;
  } {
    let current = new Map<string, Promise<T>>();
    let previous = new Map<string, Promise<T>>();
    return {
      get: (oid) => {
        const hit = current.get(oid) ?? previous.get(oid);
        if (hit !== undefined) {
          current.set(oid, hit);
          return hit;
        }
        const loading = load(oid);
        current.set(oid, loading);
        loading.catch(() => {
          if (current.get(oid) === loading) current.delete(oid);
          if (previous.get(oid) === loading) previous.delete(oid);
        });
        return loading;
      },
      advance: () => {
        previous = current;
        current = new Map();
      },
    };
  }

  // Every write has one parent and receivePack refuses merge commits, so
  // HEAD's history is a single chain and its last entry is the root. A pack
  // that ships only its tip leaves that chain without its older commits, and
  // then there is no root to find.
  async function initialCommit(dir: string): Promise<string> {
    let history: string[];
    try {
      history = await commitChain(
        dir,
        await git.resolveRef({ fs, dir, ref: "HEAD" }),
      );
    } catch (err) {
      if (!hasCode(err) || err.code !== "NotFoundError") throw err;
      throw new Error(
        `repository ${dir} is missing commits between HEAD and its initial commit`,
        { cause: err },
      );
    }
    const root = history.at(-1);
    if (root === undefined) {
      throw new Error(`repository ${dir} has no initial commit`);
    }
    return root;
  }

  // The commits from `tip` back to the root, newest first. A missing one
  // throws NotFoundError, as `git.log` does; `git.log` names no commit it
  // cannot parse, so this walk reads each one itself.
  async function commitChain(dir: string, tip: string): Promise<string[]> {
    const cache = cacheFor(dir);
    const chain: string[] = [];
    let current: string | undefined = tip;
    while (current !== undefined) {
      const oid: string = current;
      const { commit } = await readingObject(oid, () =>
        git.readCommit({ fs, dir, cache, oid }),
      );
      chain.push(oid);
      current = commit.parent[0];
    }
    return chain;
  }

  // Per-(repoId, ref) seq cache: a commit and its seq. In a complete
  // history the seq of a commit is its depth (see `commitDepth`), which
  // no later write can change, so an entry stays true for its commit
  // after the ref moves on, and only shortens the next walk: a walk
  // that does not meet the cached commit counts to the root. In a
  // history with a missing parent the entry is the base the next seq
  // advances from, so that history's seq starts again once the entry
  // goes. An update with no subscriber computes no seq and deletes the
  // entry, and `primeReplay` seeds it again, with no lock, for the next
  // subscriber.
  // A kept entry for an older tip would make that seed skip, and the
  // next update would walk every commit since that tip under the lock.
  // An update that lands after a subscriber registers and before its
  // seed runs still walks to the root under the lock.
  type CachedSeq = { tip: string; seq: number };
  const seqCache = new Map<string, CachedSeq>();

  // Per-(repoId, ref) subscriber set. Each subscriber holds its own
  // buffer, kind filter, and waiter callback so concurrent
  // subscribers do not interfere with each other.
  const subscribers = new Map<string, Set<SubscriberState>>();

  // Repo-scoped cache key shared by the per-repoId caches below
  // (existing-commit set, and any future per-repo bookkeeping).
  function indexCacheKey(repoId: RepoId): string {
    return `${repoId.kind}/${repoId.id}`;
  }

  // Per-repoId cache of "every commit OID currently reachable from
  // any branch or tag in the repo". The substrate uses this in
  // `receivePack` to skip per-commit validation for commits the
  // receiver already had before the pack arrived. Computing the set
  // fresh on every receive scans every ref's parent chain — for a
  // long-running workflow-run repo this scales with history depth.
  // Caching it as a flat set and incrementally extending it on each
  // ref update lets receivePack pay O(new commits) instead of
  // O(history) per call. The cache is initialised lazily on first
  // receivePack to avoid the cold-start scan for repos that only
  // ever write via writeTree. A receive into a repo with no entry
  // scans the history before it takes the repo lock (see
  // `prebuildExistingCommits`), so the lock span reads only the
  // commits that writes added during the scan.
  const existingCommitsCache = new Map<string, Set<string>>();

  // Per-repoId token that a prebuilt existing-commit set carries.
  // `removeRepo` deletes the token, so a set built from a removed
  // repository never matches the repository created again at that id.
  const existingCommitsEpochs = new Map<string, object>();

  // Per-repoId scan before the lock, kept until a locked step installs
  // the repo's set, so every receive that starts before then shares one
  // scan. A scan that fails is dropped at once, so the next receive
  // scans again.
  const existingCommitsScans = new Map<
    string,
    Promise<PrebuiltExistingCommits | null>
  >();

  // Per-(repoId, ref) cache of "the commit OID the receiver has acked
  // for a workflow-run pack". After the first push lands a ref's tip on
  // the receiver, every subsequent push only needs to carry the commits
  // added since then and the objects they changed — the history up to
  // this tip, with its trees and blobs, is already on the receiver, so
  // re-shipping it wastes pack bytes and inflates `receivePack` time
  // per push. The cursor advances in
  // `commitPackedTip`, which the push pipeline calls once the receiver
  // acks the transfer — NOT when `createPack` builds the pack. Advancing
  // on build would strand the receiver whenever a transfer is cancelled
  // before its ack (a reconnect drops the in-flight push): the next
  // rebuild would walk back only to the un-acked commit and omit it, so
  // the receiver would reject the pack with a dangling parent.
  // Gating the advance on the ack keeps a cancelled transfer cleanly
  // re-shippable. The cache key is `${repoId.kind}/${repoId.id}/${ref}`
  // so writes against different refs on the same repo (events vs the
  // workflow-run ref) do not interfere. The cursor lives in memory: the
  // push pipeline also sets it to the tip the receiver reports holding when
  // a connection starts, which covers a restarted sender.
  const lastPackedTip = new Map<string, string>();
  function lastPackedTipKey(repoId: RepoId, ref: string): string {
    return `${repoId.kind}/${repoId.id}/${ref}`;
  }

  function refKey(repoId: RepoId, ref: string): string {
    return `${repoId.kind}/${repoId.id}/${ref}`;
  }

  // The seq of `sha`: the number of first-parent steps from it to its
  // root commit, so a root has seq 0. The store writes no merge
  // commits (writeTree commits one parent and a receive rejects a
  // commit with more), so this is the position `replayHistory` gives
  // the commit. The walk stops early at `known`, a commit whose seq it
  // already has. A history with a missing parent, as a pack that carries
  // only its tip leaves it, has no replay entries to match. A walk that
  // meets the missing parent counts the readable commits it walked: on
  // from `known` when there is one, so a gap between two received tips
  // still advances the seq, and from 0 at the oldest readable commit
  // when there is none. Returns null only when `sha` itself is missing.
  async function commitDepth(
    dir: string,
    cache: () => object,
    sha: string,
    known: CachedSeq | undefined,
  ): Promise<number | null> {
    let steps = 0;
    let current = sha;
    while (true) {
      if (known !== undefined && current === known.tip) {
        return known.seq + steps;
      }
      let parent: string | undefined;
      try {
        const { commit } = await readingObject(current, () =>
          git.readCommit({ fs, dir, cache: cache(), oid: current }),
        );
        parent = commit.parent[0];
      } catch (err) {
        if (!hasCode(err) || err.code !== "NotFoundError") throw err;
        if (steps === 0) return null;
        return known === undefined ? steps - 1 : known.seq + steps;
      }
      if (parent === undefined) return steps;
      steps += 1;
      current = parent;
    }
  }

  // Walk the ref's commit history oldest-first, assigning seq 0 to
  // the root commit and incrementing toward HEAD. Each entry's
  // `event` is the substrate-level commit descriptor — same shape
  // the live path emits, so replay and live are vocabulary-identical.
  // `tip` is the newest commit of the replay, null when it is empty.
  async function replayHistory(
    dir: string,
    ref: string,
  ): Promise<{ entries: SubscribeEntry[]; tip: string | null }> {
    let entries: string[];
    try {
      entries = await commitChain(dir, await git.resolveRef({ fs, dir, ref }));
    } catch (err) {
      if (hasCode(err) && err.code === "NotFoundError") {
        return { entries: [], tip: null };
      }
      throw err;
    }
    const reversed = [...entries].reverse();
    const out: SubscribeEntry[] = [];
    let prev: string | null = null;
    for (let i = 0; i < reversed.length; i++) {
      const entry = reversed[i];
      if (entry === undefined) throw new Error("unreachable");
      const event: RepoStoreSubscribeEvent = {
        type: "ref.updated",
        ref,
        oldSha: prev,
        newSha: entry,
      };
      out.push({ seq: i, event });
      prev = entry;
    }
    return { entries: out, tip: prev };
  }

  function deliverToSubscriber(sub: SubscriberState, entry: SubscribeEntry) {
    if (sub.closed) return;
    if (sub.waiter !== null) {
      const w = sub.waiter;
      sub.waiter = null;
      w({ value: entry, done: false });
      return;
    }
    if (sub.buffer.length >= sub.bufferLimit) {
      sub.error = new Error(
        `subscribe_buffer_overrun: subscriber exceeded bufferLimit=${String(sub.bufferLimit)}`,
      );
      sub.closed = true;
      return;
    }
    sub.buffer.push(entry);
  }

  // Called from inside the per-repo lock immediately after a
  // successful ref update. With no subscriber for (repoId, ref) it
  // drops the cached seq and computes nothing, so the update reads no
  // history under the lock. Otherwise it computes the new tip's seq
  // with a walk that stops at the cached commit, so an update that
  // extends the cached tip reads only the commits it adds, and fans
  // the event out to every subscriber.
  // Errors raised by individual subscriber delivery (e.g. buffer
  // overrun) are captured on the subscriber's state so the
  // ref-update path itself is never destabilised by a slow consumer.
  async function emitRefUpdate(
    repoId: RepoId,
    ref: string,
    oldSha: string | null,
    newSha: string,
  ): Promise<void> {
    const key = refKey(repoId, ref);
    const set = subscribers.get(key);
    if (set === undefined) {
      seqCache.delete(key);
      return;
    }
    const dir = repoDir(repoId);
    const seq = await withReceiveCache(dir, (cache) =>
      commitDepth(dir, cache, newSha, seqCache.get(key)),
    );
    // The ref write before this call put `newSha` in the store, so a
    // missing tip means the store lost an object it just wrote.
    if (seq === null) {
      throw new Error(
        `ref_update_tip_missing: ${newSha} on ${ref} for ${repoId.kind}/${repoId.id}`,
      );
    }
    seqCache.set(key, { tip: newSha, seq });

    const event: RepoStoreSubscribeEvent = {
      type: "ref.updated",
      ref,
      oldSha,
      newSha,
    };
    const entry: SubscribeEntry = { seq, event };
    for (const sub of set) deliverToSubscriber(sub, entry);
  }

  function handlerFor(repoId: RepoId): KindHandler {
    const handler = handlers[repoId.kind];
    if (handler === undefined) {
      throw new Error(`no handler registered for kind: ${repoId.kind}`);
    }
    return handler;
  }

  function signerFor(repoId: RepoId): CommitSigner | undefined {
    return signingCallback === undefined ? undefined : signingCallback(repoId);
  }

  // A workflow-run repo starts with no commit, so each of its refs is
  // unborn until a push creates it or a write makes its root commit.
  // Every other kind starts with a genesis commit.
  function startsUnborn(repoId: RepoId): boolean {
    return repoId.kind === "workflow-run";
  }

  function repoDir(repoId: RepoId): string {
    if (!SAFE_REPO_ID.test(repoId.id)) {
      throw new Error(`repo_id_invalid: ${repoId.id}`);
    }
    const handler = handlerFor(repoId);
    return path.join(dataDir, handler.directoryPrefix, repoId.id);
  }

  function gateAccess(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    action: RepoAction,
  ): void {
    const nonHubWrite =
      principal.kind !== "hub" &&
      (action === "writeTree" || action === "receivePack");
    // A case-insensitive filesystem also folds non-ASCII letters that
    // toLowerCase keeps (APFS stores `refſ` as `refs`), so only ASCII names
    // compare reliably against the Hub namespace below.
    if (nonHubWrite && /[\u0080-\uffff]/.test(ref)) {
      throw new Error(
        "authorize_denied: only the Hub may write non-ASCII ref names",
      );
    }
    // These refs are the Hub's, and a loose ref at a namespace root would
    // block all its children. Compare case-insensitively: on a
    // case-insensitive filesystem a differently cased ref is the same file.
    const lowerRef = ref.toLowerCase();
    if (
      nonHubWrite &&
      (lowerRef === HUB_REF_NAMESPACE ||
        lowerRef.startsWith(`${HUB_REF_NAMESPACE}/`))
    ) {
      throw new Error(
        `authorize_denied: ${HUB_REF_NAMESPACE} refs are Hub-owned`,
      );
    }
    const verdict = authorize(principal, repoId, ref, action);
    if (!verdict.allowed) {
      throw new Error(`authorize_denied: ${verdict.reason}`);
    }
  }

  function validatePreservePrefix(preservePrefix: string): void {
    if (!isPlainDirPrefix(preservePrefix)) {
      throw new Error(`preserve_prefix_invalid: ${preservePrefix}`);
    }
  }

  // A handler reads the scope as whole directories, and assertDeltaScoped
  // matches it by string prefix. A scope that is not a directory prefix
  // would cover paths the handler then leaves unvalidated.
  function validateDeltaScope(
    changedPathPrefixes: ReadonlySet<string> | undefined,
  ): void {
    if (changedPathPrefixes === undefined) return;
    for (const prefix of changedPathPrefixes) {
      if (!isPlainDirPrefix(prefix)) {
        throw new Error(`delta_scope_invalid: ${JSON.stringify(prefix)}`);
      }
    }
  }

  // Validate a delta write path. A put is always a file (no trailing
  // slash); a delete is either an exact file or a subtree prefix
  // (trailing slash allowed).
  function validateDeltaPath(p: string, isDelete: boolean): void {
    if (!isPlainRelativePath(p, isDelete)) {
      throw new Error(`delta_path_invalid: ${JSON.stringify(p)}`);
    }
  }

  // Reject an ambiguous delta rather than silently pick a winner: a path
  // that is both put and deleted, or a put that lands under a
  // subtree-prefix delete. assembleTree would let the put win in both
  // cases; making the contradiction loud keeps a caller from committing a
  // tree that does not match its stated intent.
  function assertDeltaUnambiguous(
    puts: Record<string, string | Uint8Array>,
    deletes: readonly string[],
  ): void {
    const deleteSet = new Set(deletes);
    const deletePrefixes = deletes.filter((d) => d.endsWith("/"));
    for (const p of Object.keys(puts)) {
      if (deleteSet.has(p)) {
        throw new Error(
          `delta_ambiguous: path ${JSON.stringify(p)} is in both puts and deletes`,
        );
      }
      for (const dp of deletePrefixes) {
        if (p.startsWith(dp)) {
          throw new Error(
            `delta_ambiguous: put ${JSON.stringify(p)} lands under deleted subtree ${JSON.stringify(dp)}`,
          );
        }
      }
    }
  }

  // When a delta declares a change scope, every put and delete must fall
  // under it — otherwise a handler that scopes validation to
  // `changedPathPrefixes` would skip a region the write actually mutated,
  // an exactly-once hole. An undefined scope means validate-all, so there
  // is nothing to under-cover.
  function assertDeltaScoped(
    puts: Record<string, string | Uint8Array>,
    deletes: readonly string[],
    changedPathPrefixes: ReadonlySet<string> | undefined,
  ): void {
    if (changedPathPrefixes === undefined) return;
    const covered = (p: string): boolean => {
      for (const prefix of changedPathPrefixes) {
        if (p === prefix || p.startsWith(prefix)) return true;
      }
      return false;
    };
    for (const p of Object.keys(puts)) {
      if (!covered(p)) {
        throw new Error(
          `delta_out_of_scope: put ${JSON.stringify(p)} is not under any changedPathPrefix`,
        );
      }
    }
    for (const d of deletes) {
      if (!covered(d)) {
        throw new Error(
          `delta_out_of_scope: delete ${JSON.stringify(d)} is not under any changedPathPrefix`,
        );
      }
    }
  }

  function storageOptsFor(
    repoId: RepoId,
    opts: InitRepoOpts | undefined,
  ): StorageInitRepoOpts {
    if (startsUnborn(repoId)) return { durableRoot: dataDir, unborn: true };
    const signer = signerFor(repoId);
    return {
      durableRoot: dataDir,
      ...(signer !== undefined ? { signer } : {}),
      ...(opts?.gitignore !== undefined ? { gitignore: opts.gitignore } : {}),
    };
  }

  // The init is several writes. A repo kind with a genesis commits it on
  // whatever `main` holds by then; under the lock no receive can move
  // `main` between those writes, so the genesis cannot land on top of a
  // received tip, and no other init replaces the build in progress.
  async function initRepo(repoId: RepoId, opts?: InitRepoOpts): Promise<void> {
    await withRepoLock(repoId, () =>
      storageInitRepo(repoDir(repoId), storageOptsFor(repoId, opts)),
    );
  }

  function getRepoDir(repoId: RepoId): string {
    return repoDir(repoId);
  }

  async function listRefs(
    principal: Principal,
    repoId: RepoId,
    opts?: RefReadOpts,
  ): Promise<RefEntry[]> {
    gateAccess(principal, repoId, "*", "resolveRef");
    if (opts?.durable === true) return readDurably(repoId, [], refEntries);
    const dir = repoDir(repoId);
    if (!(await repoHasGitDir(dir))) return [];
    return refEntries(dir, (ref) => resolveRefSha(dir, ref));
  }

  async function refEntries(
    dir: string,
    resolve: (ref: string) => Promise<string | null>,
  ): Promise<RefEntry[]> {
    const [branches, tags] = await Promise.all([
      git.listBranches({ fs, dir }),
      git.listTags({ fs, dir }),
    ]);

    const names: string[] = [];
    for (const b of branches) names.push(`refs/heads/${b}`);
    for (const t of tags) names.push(`refs/tags/${t}`);
    names.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));

    const entries: RefEntry[] = [];
    for (const name of names) {
      const sha = await resolve(name);
      if (sha !== null) entries.push({ name, sha });
    }
    return entries;
  }

  async function resolveHead(
    principal: Principal,
    repoId: RepoId,
    opts?: RefReadOpts,
  ): Promise<{ symbolicTarget: string; sha: string } | null> {
    gateAccess(principal, repoId, "*", "resolveRef");
    if (opts?.durable === true) return readDurably(repoId, null, headOf);
    const dir = repoDir(repoId);
    if (!(await repoHasGitDir(dir))) return null;
    return headOf(dir, (ref) => resolveRefSha(dir, ref));
  }

  async function headOf(
    dir: string,
    resolve: (ref: string) => Promise<string | null>,
  ): Promise<{ symbolicTarget: string; sha: string } | null> {
    const symbolicTarget = await git.currentBranch({ fs, dir, fullname: true });
    if (symbolicTarget === undefined) return null;

    const sha = await resolve(symbolicTarget);
    if (sha === null) return null;

    return { symbolicTarget, sha };
  }

  // isomorphic-git reads an empty or malformed ref file as a missing ref, and
  // it writes refs in place, so a crash mid-write can leave one. Its
  // NotFoundError therefore only means "absent" once the ref is confirmed
  // missing from both the loose ref file and packed-refs. A ref that is
  // recorded gets one more resolve, which covers one written between the two
  // reads; failing again, it throws rather than reading as a repo without
  // that ref.
  async function resolveRefSha(
    dir: string,
    ref: string,
  ): Promise<string | null> {
    try {
      return await git.resolveRef({ fs, dir, ref });
    } catch (err: unknown) {
      if (!hasCode(err) || err.code !== "NotFoundError") throw err;
    }
    if (!(await isRefRecorded(dir, ref))) return null;
    try {
      return await git.resolveRef({ fs, dir, ref });
    } catch (cause) {
      throw new Error(`ref ${ref} in ${dir} exists but could not be read`, {
        cause,
      });
    }
  }

  async function isRefRecorded(dir: string, ref: string): Promise<boolean> {
    const gitDir = path.join(dir, ".git");
    try {
      const loose = await storageFs.stat(path.join(gitDir, ...ref.split("/")));
      // A directory at the ref's path holds other refs (`<ref>/<name>`), so
      // it records none under this name; the ref may still be packed.
      if (!loose.isDirectory()) return true;
    } catch (cause) {
      if (!isAbsentPathError(cause)) throw cause;
    }
    let packedRefs: string;
    try {
      packedRefs = await storageFs.readTextFile(
        path.join(gitDir, "packed-refs"),
      );
    } catch (cause) {
      if (isAbsentPathError(cause)) return false;
      throw cause;
    }
    return packedRefs.split("\n").some((line) => line.endsWith(` ${ref}`));
  }

  // Whether `commitSha` is `tipSha` or one of its first-parent
  // ancestors. `existingCommits` alone cannot answer this: it also
  // holds commits no ref reaches any more.
  async function refHoldsCommit(
    dir: string,
    cache: () => object,
    tipSha: string | null,
    commitSha: string,
  ): Promise<boolean> {
    let current = tipSha;
    while (current !== null) {
      if (current === commitSha) return true;
      const oid = current;
      const { commit } = await readingObject(oid, () =>
        git.readCommit({ fs, dir, cache: cache(), oid }),
      );
      current = commit.parent[0] ?? null;
    }
    return false;
  }

  // Walk from a tree object's root to the tree-or-blob entry at
  // `relPath`. Returns `null` when any path segment is missing, or when
  // the final entry does not match `expectedType`. `relPath === ""`
  // resolves to the root tree itself, and only when a tree is expected.
  async function resolveTreeOid(
    reads: ObjectReads,
    rootTreeOid: string,
    relPath: string,
    expectedType: "blob" | "tree",
  ): Promise<string | null> {
    if (relPath === "") {
      return expectedType === "tree" ? rootTreeOid : null;
    }
    const segments = relPath.split("/").filter((s) => s !== "");
    let currentOid = rootTreeOid;
    for (let i = 0; i < segments.length; i++) {
      const segment = segments[i];
      if (segment === undefined) throw new Error("unreachable");
      const isLast = i === segments.length - 1;
      const entry = (await reads.readTree(currentOid)).byName.get(segment);
      if (entry === undefined) return null;
      if (isLast) {
        if (entry.type !== expectedType) return null;
        return entry.oid;
      }
      if (entry.type !== "tree") return null;
      currentOid = entry.oid;
    }
    return currentOid;
  }

  // Walk from a commit's root tree to the tree-or-blob entry at
  // `relPath`.
  async function resolveTreeEntry(
    reads: ObjectReads,
    commitSha: string,
    relPath: string,
    expectedType: "blob" | "tree",
  ): Promise<string | null> {
    const commit = await reads.readCommit(commitSha);
    return resolveTreeOid(reads, commit.tree, relPath, expectedType);
  }

  // Path reads against one root tree. The prospective and prior
  // closures both use them, so the two sides resolve and list a path the
  // same way. A missing blob reads as null and a missing directory lists
  // as empty; each side decides what a missing blob means.
  function treePathReads(
    reads: ObjectReads,
    rootTreeOid: () => Promise<string>,
  ): {
    blobAt: (relPath: string) => Promise<Uint8Array | null>;
    entriesAt: (relPath: string) => Promise<TreeEntry[]>;
  } {
    const blobAt = async (relPath: string): Promise<Uint8Array | null> => {
      const root = await rootTreeOid();
      const oid = await resolveTreeOid(reads, root, relPath, "blob");
      if (oid === null) return null;
      return reads.readBlob(oid);
    };
    const entriesAt = async (relPath: string): Promise<TreeEntry[]> => {
      const root = await rootTreeOid();
      const oid = await resolveTreeOid(reads, root, relPath, "tree");
      if (oid === null) return [];
      return (await reads.readTree(oid)).entries;
    };
    return { blobAt, entriesAt };
  }

  // A directory listing with each child's git object id and entry type,
  // read straight from the tree. A handler uses the oid to prove a
  // retained entry byte-unchanged without re-reading it, and the type to
  // refuse a tree where it needs a blob.
  function listingOf(tree: TreeEntry[]): CommittedTreeEntry[] {
    return tree.map((e) => ({ name: e.path, oid: e.oid, type: e.type }));
  }

  // Build the `(priorReadBlob, priorListDir)` pair fed into a kind
  // handler's validatePush. When `commitSha` is `null`, both closures
  // surface the "ref had no prior commit" state — readBlob returns
  // null, listDir returns an empty array. When non-null, they read
  // against that commit's tree, which they resolve on first use. Read
  // failures on a path that does exist (an EIO mid-walk) surface as a
  // thrown error so a handler's append-only check cannot silently
  // degrade into an accept.
  function buildPriorTreeClosures(
    reads: ObjectReads,
    commitSha: string | null,
  ): {
    priorReadBlob: (path: string) => Promise<Uint8Array | null>;
    priorListDir: (path: string) => Promise<string[]>;
    priorListDirOids: (path: string) => Promise<CommittedTreeEntry[]>;
    readBlobByOid: (oid: string) => Promise<Uint8Array>;
  } {
    // Object ids are content addresses, so a read by id is independent
    // of `commitSha` and is available even on the no-prior-commit branch
    // (where callers have no ids to read).
    const readBlobByOid = reads.readBlob;
    if (commitSha === null) {
      return {
        priorReadBlob: async () => null,
        priorListDir: async () => [],
        priorListDirOids: async () => [],
        readBlobByOid,
      };
    }
    let rootTreeOid: string | undefined;
    const paths = treePathReads(reads, async () => {
      if (rootTreeOid === undefined) {
        rootTreeOid = (await reads.readCommit(commitSha)).tree;
      }
      return rootTreeOid;
    });
    return {
      priorReadBlob: paths.blobAt,
      priorListDir: async (relPath) =>
        (await paths.entriesAt(relPath)).map((e) => e.path),
      priorListDirOids: async (relPath) =>
        listingOf(await paths.entriesAt(relPath)),
      readBlobByOid,
    };
  }

  // Read a tree's child entries as a map from name to mode and oid, so a
  // change to an entry's mode alone still counts as a change. Returns null
  // when the path is absent or is not a tree under `rootTreeOid`, so the
  // diff below treats "subtree gained/lost" uniformly with "subtree
  // changed".
  async function readTreeEntryMap(
    reads: ObjectReads,
    rootTreeOid: string,
    relPath: string,
  ): Promise<Map<string, string> | null> {
    const oid = await resolveTreeOid(reads, rootTreeOid, relPath, "tree");
    if (oid === null) return null;
    const out = new Map<string, string>();
    for (const e of (await reads.readTree(oid)).entries) {
      out.set(e.path, `${e.mode} ${e.oid}`);
    }
    return out;
  }

  // git tree-entry modes an admitted asset tree must not carry: a symlink can
  // escape its directory when the tree is checked out, and a submodule gitlink
  // is always a dangling reference (a pushed pack ships no submodule object).
  const GIT_MODE_SYMLINK = "120000";
  const GIT_MODE_SUBMODULE = "160000";

  // Walk the trees a commit changed against its parent's tree, and return
  // the first entry whose mode is disallowed (a symlink or a submodule), the
  // first name that a tree repeats, or null when the change is clean. This
  // mirrors the materialization backstop in `writeTreeToDisk`, but at the
  // PUSH boundary so a directory-escaping symlink (or a dangling gitlink) is
  // refused at admission rather than only caught later at checkout. A
  // repeated name is refused because readers resolve it to different
  // entries: a name lookup keeps one entry and a scan keeps another, so
  // validation could pass one entry while a reader serves the other. `seen`
  // deduplicates shared subtree oids across the commits of one pack so a
  // subtree is walked once.
  //
  // An entry that the parent tree holds with the same oid and mode was
  // admitted with the parent, and every commit the store moves a ref to,
  // received or written here, has its objects synced first, so the walk
  // skips it: a receive reads what it changed, not the whole history. A
  // pack may still leave out a changed entry the receiver holds under
  // another path, so the walk also returns the first changed blob `holds`
  // does not find, which proves the commit complete before the ref can
  // name it. A missing tree fails its read instead. A commit with no
  // parent tree is walked whole, and so is every commit of a pack on a ref
  // whose tip the store does not vouch for as checked (see `RefVouch`).
  async function findInadmissibleTreeEntry(
    reads: ObjectReads,
    holds: (oid: string) => Promise<boolean>,
    treeOid: string,
    parentTreeOid: string | null,
    seen: Set<string>,
    prefix = "",
  ): Promise<
    | { path: string; kind: "symlink" | "submodule" | "repeated name" }
    | { path: string; kind: "missing blob"; oid: string }
    | null
  > {
    if (treeOid === parentTreeOid || seen.has(treeOid)) return null;
    seen.add(treeOid);
    const parentEntries =
      parentTreeOid === null
        ? undefined
        : (await reads.readTree(parentTreeOid)).byName;
    const names = new Set<string>();
    for (const entry of (await reads.readTree(treeOid)).entries) {
      const entryPath = prefix === "" ? entry.path : `${prefix}/${entry.path}`;
      if (names.has(entry.path)) {
        return { path: entryPath, kind: "repeated name" };
      }
      names.add(entry.path);
      const before = parentEntries?.get(entry.path);
      if (before?.oid === entry.oid && before.mode === entry.mode) continue;
      if (entry.mode === GIT_MODE_SYMLINK) {
        return { path: entryPath, kind: "symlink" };
      }
      if (entry.type === "commit" || entry.mode === GIT_MODE_SUBMODULE) {
        return { path: entryPath, kind: "submodule" };
      }
      if (entry.type === "tree") {
        const nested = await findInadmissibleTreeEntry(
          reads,
          holds,
          entry.oid,
          before?.type === "tree" ? before.oid : null,
          seen,
          entryPath,
        );
        if (nested !== null) return nested;
      } else if (!(await holds(entry.oid))) {
        return { path: entryPath, kind: "missing blob", oid: entry.oid };
      }
    }
    return null;
  }

  // Bound the set of paths a received-pack commit may have changed
  // relative to its parent, as repo-root-relative POSIX prefixes ending
  // in `/`. Git is content-addressed: a subtree whose object id is
  // unchanged between the two commits is byte-identical, so the diff
  // only descends into entries whose mode or oid differs. Top-level
  // entries that differ are emitted as `<name>/`; the `runs/` subtree is
  // descended one level further so a per-run handler can scope to the
  // exact `runs/<runId>/` directories that changed rather than
  // re-validating every run, and further still for a run whose only
  // changed child is its `steps/` subtree (see `changedRunPrefixes`).
  // `parentTreeOid === null` (no readable parent) means the substrate
  // cannot bound the change set, so it returns `undefined` and the
  // handler validates the whole tree.
  async function computeChangedPathPrefixes(
    reads: ObjectReads,
    treeOid: string,
    parentTreeOid: string | null,
  ): Promise<Set<string> | undefined> {
    if (parentTreeOid === null) return undefined;
    const prefixes = new Set<string>();
    const newTop = (await readTreeEntryMap(reads, treeOid, "")) ?? new Map();
    const oldTop =
      (await readTreeEntryMap(reads, parentTreeOid, "")) ?? new Map();
    const topNames = new Set<string>([...newTop.keys(), ...oldTop.keys()]);
    for (const name of topNames) {
      if (newTop.get(name) === oldTop.get(name)) continue;
      if (name === WORKFLOW_RUN_RUNS_PREFIX) {
        const newRuns =
          (await readTreeEntryMap(reads, treeOid, WORKFLOW_RUN_RUNS_PREFIX)) ??
          new Map();
        const oldRuns =
          (await readTreeEntryMap(
            reads,
            parentTreeOid,
            WORKFLOW_RUN_RUNS_PREFIX,
          )) ?? new Map();
        const runNames = new Set<string>([
          ...newRuns.keys(),
          ...oldRuns.keys(),
        ]);
        for (const runId of runNames) {
          if (newRuns.get(runId) === oldRuns.get(runId)) continue;
          for (const prefix of await changedRunPrefixes(
            reads,
            treeOid,
            parentTreeOid,
            runId,
          )) {
            prefixes.add(prefix);
          }
        }
        continue;
      }
      prefixes.add(`${name}/`);
    }
    return prefixes;
  }

  // The prefixes a commit changed inside one run directory that differs
  // from its parent's. The whole run (`runs/<runId>/`) unless `steps/` is
  // its only changed child: a workflow-run's per-step state is validated
  // apart from the run's event log, so each step directory that changed
  // (`runs/<runId>/steps/<segment>/`) is emitted instead, or
  // `runs/<runId>/steps/` when that subtree was added, removed, or is not
  // a directory on one side. A directory whose object differs while its
  // listing does not is emitted whole rather than dropped.
  async function changedRunPrefixes(
    reads: ObjectReads,
    treeOid: string,
    parentTreeOid: string,
    runId: string,
  ): Promise<string[]> {
    const runPath = `${WORKFLOW_RUN_RUNS_PREFIX}/${runId}`;
    const newRun = await readTreeEntryMap(reads, treeOid, runPath);
    const oldRun = await readTreeEntryMap(reads, parentTreeOid, runPath);
    if (newRun === null || oldRun === null) return [`${runPath}/`];
    let stepsChanged = false;
    for (const child of new Set([...newRun.keys(), ...oldRun.keys()])) {
      if (newRun.get(child) === oldRun.get(child)) continue;
      if (child !== WORKFLOW_RUN_STEPS_DIR) return [`${runPath}/`];
      stepsChanged = true;
    }
    if (!stepsChanged) return [`${runPath}/`];
    const stepsPath = `${runPath}/${WORKFLOW_RUN_STEPS_DIR}`;
    const newSteps = await readTreeEntryMap(reads, treeOid, stepsPath);
    const oldSteps = await readTreeEntryMap(reads, parentTreeOid, stepsPath);
    if (newSteps === null || oldSteps === null) return [`${stepsPath}/`];
    const prefixes: string[] = [];
    for (const segment of new Set([...newSteps.keys(), ...oldSteps.keys()])) {
      if (newSteps.get(segment) !== oldSteps.get(segment)) {
        prefixes.push(`${stepsPath}/${segment}/`);
      }
    }
    return prefixes.length > 0 ? prefixes : [`${stepsPath}/`];
  }

  // Enumerate every commit OID reachable from any branch or tag in
  // the repo. The substrate uses this to define the set of "old"
  // commits — anything reachable via an existing ref existed before
  // the in-flight pack landed, so a pack-walk that reaches one of
  // these has crossed the boundary between new and prior history.
  // Returns an empty set when the repo's `.git` directory has no refs
  // yet (a freshly-initialised repo with HEAD pointing at an unborn
  // branch). Read failures bubble; a silent empty would let the walk
  // re-validate commits the kind handler already accepted.
  //
  // `seed` is a set an earlier scan of the same repository built; the
  // scan adds to it and returns it. The walk skips a commit already in
  // the set, and a scan adds every readable ancestor of each commit it
  // adds, so a rescan reads only the commits a write added since.
  async function snapshotExistingCommits(
    dir: string,
    cache: () => object,
    seed: Set<string>,
  ): Promise<Set<string>> {
    const out = seed;
    const visit = async (start: string): Promise<void> => {
      const stack: string[] = [start];
      while (stack.length > 0) {
        const oid = stack.pop();
        if (oid === undefined) break;
        if (out.has(oid)) continue;
        let parsed: Awaited<ReturnType<typeof git.readCommit>>;
        try {
          parsed = await readingObject(oid, () =>
            git.readCommit({ fs, dir, cache: cache(), oid }),
          );
        } catch (err) {
          // A previously-received single-commit pack may leave the
          // tip's `parent` field pointing at a SHA the receiver has
          // never seen (the producer ships only the tip's tree, not
          // its ancestor commits). That dangling parent is structural
          // for this repo kind, not a corruption, so the walk stops
          // at the missing node instead of erroring.
          if (hasCode(err) && err.code === "NotFoundError") continue;
          throw err;
        }
        out.add(oid);
        for (const parent of parsed.commit.parent) {
          if (!out.has(parent)) stack.push(parent);
        }
      }
    };
    const branches = await git.listBranches({ fs, dir });
    for (const b of branches) {
      const sha = await resolveRefSha(dir, `refs/heads/${b}`);
      if (sha !== null) await visit(sha);
    }
    const tags = await git.listTags({ fs, dir });
    for (const t of tags) {
      const sha = await resolveRefSha(dir, `refs/tags/${t}`);
      if (sha !== null) await visit(sha);
    }
    return out;
  }

  // Walk parent links from `tipSha` back to identify the new commits
  // a staged pack carries, returning the chain in topological order —
  // oldest new commit first, tip last. `gitFs` is the staged pack's
  // view, so the walk reads the pack's commits. A commit is considered
  // "new" when it is readable from the object store, was not present
  // before the pack arrived (not in `existingCommits`), and does not
  // match `priorTip`, the ref's tip under the lock. When the parent's
  // commit object is not in the store at all — a pack that carries only its
  // tip, with no ancestor commits — that absence is the
  // boundary: history older than the readable commit is opaque from
  // this pack's perspective, so the walker stops without pushing the
  // unreadable parent.
  //
  // The walk chases the first parent only; multi-parent merge commits
  // are not produced by any current writer of repo-store-managed
  // kinds, so a multi-parent commit in a received pack is a
  // structural defect the substrate refuses outright. Each returned
  // commit is one the substrate must validate against its predecessor
  // before the ref advances. `base` is the commit the walk stopped at
  // because the store held it, or null when it reached a root or a
  // missing parent.
  async function collectNewCommits(
    dir: string,
    gitFs: FsClient,
    cache: () => object,
    tipSha: string,
    priorTip: string | null,
    existingCommits: ReadonlySet<string>,
  ): Promise<{ chain: string[]; base: string | null }> {
    const chain: string[] = [];
    let current: string = tipSha;
    while (true) {
      if (current === priorTip || existingCommits.has(current)) {
        return { chain: chain.reverse(), base: current };
      }
      let parsed: Awaited<ReturnType<typeof git.readCommit>>;
      try {
        const oid = current;
        parsed = await readingObject(oid, () =>
          git.readCommit({ fs: gitFs, dir, cache: cache(), oid }),
        );
      } catch (err) {
        if (hasCode(err) && err.code === "NotFoundError") break;
        throw err;
      }
      chain.push(current);
      const parents = parsed.commit.parent;
      if (parents.length === 0) break;
      if (parents.length > 1) {
        throw new Error(
          `pack_walk_multi_parent: commit ${current} has ${String(parents.length)} parents; merge commits are not supported in repo-store packs`,
        );
      }
      const next = parents[0];
      if (next === undefined) throw new Error("unreachable");
      current = next;
    }
    return { chain: chain.reverse(), base: null };
  }

  // Whether `commitSha` descends from `oldSha` on first parents, as git's
  // fast-forward check asks before it moves a ref from `oldSha`. A push
  // that does not would drop whatever `oldSha` holds past the point the
  // push branched from. `chain` and `base` are the walk of
  // `collectNewCommits`. A walk with no `base` ended at a root: the
  // validation refuses a workflow-run commit whose parent is missing.
  async function descendsFrom(
    dir: string,
    cache: () => object,
    commitSha: string,
    oldSha: string,
    chain: readonly string[],
    base: string | null,
  ): Promise<boolean> {
    if (commitSha === oldSha || chain.includes(oldSha)) return true;
    if (base === null) return false;
    return refHoldsCommit(dir, cache, base, oldSha);
  }

  // Assemble a new root tree by splicing `puts` (repo-root-relative path
  // -> blob oid) and `deletes` onto the parent's root tree, reusing every
  // unchanged entry by oid. The result is committed directly via
  // `git.commit({ tree })`, so the on-disk index is never touched.
  //
  // `deletes` is a set of repo-root-relative paths, and removal must
  // match the base entry's type. A no-slash entry names an exact path
  // and clears the blob there; deleting a path that is a directory in
  // the base is rejected with `delete_type_mismatch` (there is no
  // git-rm-style recursive drop). A trailing-slash entry names a
  // subtree prefix and clears it; a
  // trailing-slash delete whose leading segment is a base blob is
  // rejected with `delete_type_mismatch`, unless a `put` drives the
  // same descent -- that is a legitimate file-to-directory replacement
  // and is accepted (the put wins). A `put` at a path overrides a
  // delete of the same path. A delete of a path absent from the parent
  // tree is an idempotent no-op (the entry is simply never emitted),
  // matching `git rm --ignore-unmatch` and the working-tree `rm` with
  // `force: true`.
  //
  // Recursion is scoped to the touched subtrees: a level is read and
  // rewritten only when a put lands under it or a delete removes within
  // it. Every entry the write does not touch — sibling subtrees AND
  // sibling blobs inside a subtree being touched — is carried forward by
  // its existing oid without a re-hash or a walk, so the per-commit cost
  // tracks the size of the change rather than the repo. Returns the new
  // tree oid, or `null` when the subtree ends up empty (the caller writes
  // an empty root tree when the whole repo empties).
  async function assembleTree(
    dir: string,
    writeFs: FsClient,
    reads: ObjectReads,
    baseTreeOid: string | null,
    prefix: string,
    puts: ReadonlyMap<string, string>,
    deletes: ReadonlySet<string>,
  ): Promise<string | null> {
    // A subtree-delete naming exactly this node drops the base wholesale;
    // only puts under it survive.
    const cleared = prefix !== "" && deletes.has(prefix);
    const baseEntries = new Map<
      string,
      { mode: string; oid: string; type: TreeEntry["type"] }
    >();
    if (baseTreeOid !== null && !cleared) {
      for (const e of (await reads.readTree(baseTreeOid)).entries) {
        baseEntries.set(e.path, { mode: e.mode, oid: e.oid, type: e.type });
      }
    }

    // Classify what changes at this level: direct blob puts, exact-file
    // deletes here, and subtrees a put or a delete descends into.
    const blobPutsHere = new Set<string>();
    const subtreeNames = new Set<string>();
    const subtreePutNames = new Set<string>();
    const fileDeletesHere = new Set<string>();
    for (const full of puts.keys()) {
      if (prefix !== "" && !full.startsWith(prefix)) continue;
      const rest = full.slice(prefix.length);
      if (rest.length === 0) continue;
      const slash = rest.indexOf("/");
      if (slash === -1) blobPutsHere.add(rest);
      else {
        const child = rest.slice(0, slash);
        subtreeNames.add(child);
        subtreePutNames.add(child);
      }
    }
    for (const del of deletes) {
      if (prefix !== "" && !del.startsWith(prefix)) continue;
      const rest = del.slice(prefix.length);
      if (rest.length === 0) continue; // del === prefix, handled by `cleared`
      const slash = rest.indexOf("/");
      if (slash === -1) fileDeletesHere.add(rest);
      else subtreeNames.add(rest.slice(0, slash));
    }

    // A name written both as a direct blob and as a directory (a put/base
    // `foo` plus a put or delete under `foo/`) is contradictory. Left
    // implicit, the blob-put branch below wins and the subtree side is
    // silently dropped; reject it loudly instead. This covers every
    // caller — writeTree's `content.files`, writeTreePreservingPrefix's
    // merge output, and writeTreeDelta's puts/deletes — since all funnel
    // into this same classification.
    for (const name of blobPutsHere) {
      if (subtreeNames.has(name)) {
        throw new Error(
          `tree_name_collision: ${JSON.stringify(
            prefix + name,
          )} is written both as a file and as a directory`,
        );
      }
    }

    const names = new Set<string>([
      ...baseEntries.keys(),
      ...blobPutsHere,
      ...subtreeNames,
    ]);
    const entries: TreeEntry[] = [];
    for (const name of names) {
      const full = prefix + name;
      const putOid = puts.get(full);
      if (putOid !== undefined) {
        // A put overrides whatever the base held and any delete of the
        // same path. Puts are always regular files (mode 100644). If a
        // put ever overwrites a base entry with a different mode (an
        // executable 100755 blob, a symlink 120000, or a submodule), this
        // downgrades it to 100644 — the store only ever writes 100644
        // content blobs today, so no caller hits it, but a future caller
        // that needs to preserve an executable bit would have to carry
        // the mode through `puts` rather than assume 100644.
        entries.push({
          mode: "100644",
          path: name,
          oid: putOid,
          type: "blob",
        });
        continue;
      }
      if (fileDeletesHere.has(name)) {
        const base = baseEntries.get(name);
        if (base !== undefined && base.type === "tree") {
          throw new Error(
            `delete_type_mismatch: ${JSON.stringify(
              prefix + name,
            )} is deleted as a file but is a directory in the base tree`,
          );
        }
        continue; // file removed
      }
      if (subtreeNames.has(name)) {
        const base = baseEntries.get(name);
        // A trailing-slash delete descending into a base blob
        // contradicts the base type -- reject it. The
        // `!subtreePutNames` carve-out lets a put-driven descent
        // through: a `put` under `name/` is a file-to-directory
        // replacement, not a delete mismatch, so it must not raise
        // delete_type_mismatch. That replacement still dead-ends at
        // working-tree materialization in writeTreeUnderLock (mkdir
        // over the base file EEXISTs) -- a separate limitation the
        // claim-check callers never reach, which must not be masked by
        // mislabeling a put as a delete mismatch.
        if (
          base !== undefined &&
          base.type === "blob" &&
          !subtreePutNames.has(name)
        ) {
          throw new Error(
            `delete_type_mismatch: ${JSON.stringify(
              prefix + name,
            )} is deleted as a subtree but is a file in the base tree`,
          );
        }
        const baseChildOid =
          base !== undefined && base.type === "tree" ? base.oid : null;
        const childOid = await assembleTree(
          dir,
          writeFs,
          reads,
          baseChildOid,
          `${full}/`,
          puts,
          deletes,
        );
        if (childOid !== null) {
          entries.push({
            mode: "040000",
            path: name,
            oid: childOid,
            type: "tree",
          });
        }
        continue;
      }
      const base = baseEntries.get(name);
      if (base === undefined) continue;
      entries.push({
        mode: base.mode,
        path: name,
        oid: base.oid,
        type: base.type,
      });
    }
    if (entries.length === 0) return null;
    return await git.writeTree({ fs: writeFs, dir, tree: entries });
  }

  // Prospective-side validatePush closures sourced from a root tree oid,
  // so a handler sees exactly the tree the commit carries. The writeTree
  // path passes the assembled tree, whose blobs and trees are
  // unreferenced objects until the commit lands, so reading them here
  // advances nothing. The pack path passes each new commit's tree.
  function buildTreeReadClosures(
    reads: ObjectReads,
    rootTreeOid: string,
  ): {
    topLevelTreePaths: () => Promise<string[]>;
    readBlob: (relPath: string) => Promise<Uint8Array>;
    listDir: (relPath: string) => Promise<string[]>;
    listDirOids: (relPath: string) => Promise<CommittedTreeEntry[]>;
  } {
    const paths = treePathReads(reads, async () => rootTreeOid);
    const topLevelTreePaths = async (): Promise<string[]> =>
      (await reads.readTree(rootTreeOid)).entries.map((e) => e.path);
    const readBlob = async (relPath: string): Promise<Uint8Array> => {
      const blob = await paths.blobAt(relPath);
      if (blob === null) {
        throw new NoBlobAtPathError(
          `readBlob: path ${relPath} not present in prospective tree`,
        );
      }
      return blob;
    };
    // An absent directory lists as empty, matching the prior-tree
    // closures, so a handler that walks an optional or absent subtree
    // (e.g. workflow-run's per-run scoped walk over a run the commit
    // dropped) hits its own empty-directory guard instead of a substrate
    // throw. A real read fault still bubbles.
    const listDir = async (relPath: string): Promise<string[]> =>
      (await paths.entriesAt(relPath)).map((e) => e.path);
    // A handler validating a large retained subtree by its per-commit
    // delta (workflow-run's consumed dedup index) reads the prospective
    // OID straight from here instead of re-reading and hashing every
    // retained blob.
    const listDirOids = async (
      relPath: string,
    ): Promise<CommittedTreeEntry[]> =>
      listingOf(await paths.entriesAt(relPath));
    return { topLevelTreePaths, readBlob, listDir, listDirOids };
  }

  // Unlocked body of writeTree. The caller is responsible for
  // acquiring the per-repo lock before invoking this and for not
  // releasing it until the returned promise settles. Extracted so
  // writeTreePreservingPrefix can run a read-then-merge step under the
  // same lock without holding two nested acquisitions.
  async function writeTreeUnderLock(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    // Shared by every read of this write: the caller's reads of the
    // parent, the tree splice, and both sides of validation.
    reads: ObjectReads,
    // What `openForWrite` vouched for under this lock.
    vouched: VouchedForWrite,
    w: {
      files: Record<string, string | Uint8Array>;
      deletes: ReadonlySet<string>;
      changedPathPrefixes: ReadonlySet<string> | undefined;
      message: string;
    },
    // When present, the parent tip already resolved under this lock. The
    // delta path pins it once and hands the SAME oid to both computeDelta
    // (its dedup reads) and this assembly, so the dedup snapshot, the
    // committed tree, and validation are provably one pre-image. Absent,
    // the write resolves its own (the writeTree / preserving-prefix path,
    // which has no prior read to keep consistent with). `{ sha }` wraps
    // the value so a genuinely-null pin is distinct from "not provided".
    pinnedParent?: { sha: string | null },
  ): Promise<WriteResult> {
    const dir = repoDir(repoId);
    const handler = handlerFor(repoId);

    // Assemble the commit's tree directly and commit that tree oid,
    // never staging into the on-disk index. The index is a single
    // repo-global structure shared across refs; routing writes through
    // it forced a full index rebuild on every events<->workflow-run ref
    // flip and re-serialized the whole index once per staged blob.
    // Splicing the tree from the parent's root tree — applying `w.files`
    // as puts and `w.deletes` as removals, reusing every untouched entry
    // by oid — keeps the per-commit cost tracking the change rather than
    // the accumulated history.

    // Pin the parent under the lock: the new commit's parent is the
    // ref's tip, and the splice runs against THAT commit's root tree,
    // read under the same lock, so the pre-image is race-free. A ref
    // that does not yet exist has no base tree (the splice starts from
    // empty).
    const parentCommitSha =
      pinnedParent !== undefined
        ? pinnedParent.sha
        : await resolveRefSha(dir, ref);
    // A never-written ref of a repo that starts unborn commits a root, with
    // no parent. Of any other repo, it parents on the initial commit, not
    // HEAD's tip: its tree starts from empty, so parenting it on a HEAD that
    // has moved past the initial commit would read as deleting everything
    // HEAD holds. The parent is resolved before anything is written, so a
    // history it cannot walk fails the write without touching the working
    // tree.
    const commitParents =
      parentCommitSha !== null
        ? [parentCommitSha]
        : startsUnborn(repoId)
          ? []
          : [await initialCommit(dir)];
    let baseRootTreeOid: string | null = null;
    if (parentCommitSha !== null) {
      baseRootTreeOid = (await reads.readCommit(parentCommitSha)).tree;
    }

    // Write the put blobs, then splice them and `w.deletes` onto the
    // parent root tree. writeBlob and writeTree emit unreferenced
    // objects; nothing the ref can reach moves until the commit lands.
    // They go through `durable`, which syncs each one, so the ref never
    // names an object a crash could lose: a receive that builds on this
    // commit checks only what it changes. An object in place is synced too,
    // unless it is the tip `openForWrite` vouched for, which the commit
    // names as its parent, or this store synced the whole git dir.
    const durable = createDurableObjectWrites(
      dir,
      (oid) => wholeSyncedDirs.has(dir) || oid === vouched.tip,
    );
    const puts = new Map<string, string>();
    for (const [relPath, contents] of Object.entries(w.files)) {
      const bytes =
        typeof contents === "string"
          ? new TextEncoder().encode(contents)
          : contents;
      const oid = await git.writeBlob({ fs: durable.fs, dir, blob: bytes });
      puts.set(relPath, oid);
    }
    const assembled = await assembleTree(
      dir,
      durable.fs,
      reads,
      baseRootTreeOid,
      "",
      puts,
      w.deletes,
    );
    const newRootTreeOid =
      assembled ?? (await git.writeTree({ fs: durable.fs, dir, tree: [] }));

    // validatePush sees the full prospective tree via closures over the
    // assembled tree oid; the prior-side closures read the parent commit
    // (`parentCommitSha`) exactly as before. `w.changedPathPrefixes` is
    // the handler's scoping hint — the prefixes this write may have
    // touched — and stays undefined for an unbounded (validate-all) write.
    const { priorReadBlob, priorListDir, priorListDirOids } =
      buildPriorTreeClosures(reads, parentCommitSha);
    const prospective = buildTreeReadClosures(reads, newRootTreeOid);
    const changedPathPrefixes = w.changedPathPrefixes;
    // No disallowed-mode (symlink/submodule) gate here on purpose: the
    // substrate mode gate lives on the pack-receive path. This write path
    // cannot introduce a `120000`/`160000` entry -- `assembleTree` writes puts
    // as `100644` and passes base-tree entries through unchanged, and no
    // ingress ever admits such a mode into a base tree (the pack path is now
    // gated; this path only writes `100644`). Adding a walk here would gate a
    // tree that cannot carry those modes.
    const validation = await handler.validatePush({
      repoId,
      ref,
      principal,
      topLevelTreePaths: await prospective.topLevelTreePaths(),
      readBlob: prospective.readBlob,
      listDir: prospective.listDir,
      listDirOids: prospective.listDirOids,
      priorReadBlob,
      priorListDir,
      priorListDirOids,
      changedPathPrefixes,
      // A write validates one commit, so its parse cache lasts one call.
      validationScope: {},
    });
    if (!validation.ok) {
      // Nothing was staged and no ref advanced: the assembly wrote only
      // unreferenced blob and tree objects. There is no half-applied index or working-tree state to roll
      // back, so the refusal just surfaces.
      throw new Error(`path_violation: ${validation.reason}`);
    }

    // Materialize the working tree for the paths this write touched:
    // remove each deleted path, then write each put file. The store's own
    // reads resolve through the object store, but some consumers (the
    // workflow-run claim-check processing scan) read these files from the
    // working tree through `directoryReads`, so the working tree must mirror
    // the committed change.
    // Only the deleted paths and the put paths are touched, so this is
    // O(change), not O(repo). It runs only after validation passes, so a
    // rejected push leaves the working tree untouched — the failure
    // atomicity the old index rollback provided, now without any
    // rollback. `remove` with `force` no-ops a missing path and `recursive`
    // covers both a file delete and a subtree-prefix delete.
    for (const del of w.deletes) {
      await storageFs.remove(path.join(dir, del), {
        recursive: true,
        force: true,
      });
    }
    for (const [relPath, contents] of Object.entries(w.files)) {
      const fullPath = path.join(dir, relPath);
      await storageFs.mkdir(path.dirname(fullPath), { recursive: true });
      await storageFs.writeFile(fullPath, contents);
    }

    // `oldSha` is precise: null only when the ref truly does not exist.
    const oldSha = parentCommitSha;

    const commitSha = await git.commit({
      fs: durable.fs,
      dir,
      cache: cacheFor(dir),
      tree: newRootTreeOid,
      message: w.message,
      author: AUTHOR,
      parent: commitParents,
      ref,
      noUpdateBranch: true,
      signingKey: "sshsig",
      onSign: async ({ payload }) => ({
        signature: await createSSHSignature(
          payload,
          signingKey.privateKey,
          signingKey.publicKey,
        ),
      }),
    });
    await durable.finish();
    const notDurable = await moveRef(dir, ref, commitSha);
    // The new tree keeps the parent's entries and adds only objects this
    // write synced, so the store vouches for it as it did for the parent.
    if (vouched.tip === oldSha) {
      await recordRefVouch(repoId, dir, ref, {
        level: vouched.level,
        tip: commitSha,
      });
    }

    const cachedExisting = existingCommitsCache.get(indexCacheKey(repoId));
    if (cachedExisting !== undefined) cachedExisting.add(commitSha);
    await handler.onRefUpdated({ repoId, ref, oldSha, newSha: commitSha });
    await emitRefUpdate(repoId, ref, oldSha, commitSha);
    const result = {
      commitSha,
      newlyTerminalRuns: validation.newlyTerminalRuns ?? [],
    };
    if (notDurable !== null) throw new WriteNotDurableError(notDurable, result);
    return result;
  }

  // What the store vouches for at a ref's tip once `openForWrite` returns.
  // A ref with no tip reaches nothing, and the whole git dir was synced.
  type VouchedForWrite = {
    readonly level: RefVouch["level"];
    readonly tip: string | null;
  };

  // The first receive, write or durable read of a repository in a process,
  // under the repo lock and before it reads the repository, removes what
  // crashed receives and writes left in its git dir, since a repository may
  // take only one kind, and repairs the packs whose index a crash damaged.
  // A read that takes no repo lock, or reads the directory `getRepoDir`
  // names, can still fail at a damaged index before then.
  async function removeLeftoversOnce(
    repoId: RepoId,
    dir: string,
  ): Promise<void> {
    if (cleanedDirs.has(dir)) return;
    await removeStagedPacks(dir);
    const { recovered, setAside, lostIndexes } = await repairDamagedPacks(dir);
    for (const index of lostIndexes) {
      logger.error`Removed the damaged ${index} from ${repoId.kind}/${repoId.id}: its pack is gone, and with it every object the index named`;
    }
    for (const pack of recovered) {
      logger.warn`Received ${pack} into ${repoId.kind}/${repoId.id} again from its own bytes: a crash damaged its index`;
    }
    for (const { path: setAsidePath, reason, earlier } of setAside) {
      if (earlier) {
        logger.warn`${setAsidePath} in ${repoId.kind}/${repoId.id} stays set aside from an earlier process: ${reason}`;
      } else {
        logger.error`Set aside ${setAsidePath} in ${repoId.kind}/${repoId.id}, whose index is damaged: ${reason}. Every object only that pack held counts as missing until a sender resends it`;
      }
    }
    if (setAside.some(({ earlier }) => !earlier)) {
      // A scan before the lock can have read a commit from a pack this run
      // set aside.
      existingCommitsEpochs.delete(indexCacheKey(repoId));
      existingCommitsScans.delete(indexCacheKey(repoId));
    }
    cleanedDirs.add(dir);
  }

  // Under the repo lock, before a write reads the ref it answers from: a
  // failed write or a stopped process can have left that ref unsynced, and
  // a tip the store does not vouch for needs the whole sync (`RefVouch`).
  async function openForWrite(
    repoId: RepoId,
    ref: string,
  ): Promise<{ dir: string; vouched: VouchedForWrite }> {
    const dir = repoDir(repoId);
    await storageInitRepo(dir, storageOptsFor(repoId, undefined));
    await removeLeftoversOnce(repoId, dir);
    const tip = await resolveRefSha(dir, ref);
    const vouch = await syncUnlessVouched(repoId, dir, ref, tip);
    await syncObjectsAndRefs(dir);
    return { dir, vouched: { level: vouch?.level ?? "synced", tip } };
  }

  async function writeTree(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    content: TreeContent,
  ): Promise<WriteResult> {
    gateAccess(principal, repoId, ref, "writeTree");
    for (const filepath of Object.keys(content.files)) {
      if (!isPlainRelativePath(filepath, false)) {
        throw new Error(`tree_path_invalid: ${JSON.stringify(filepath)}`);
      }
    }

    // The lock spans the entire substrate body of writeTree: tree
    // assembly, validatePush, commit, and the onRefUpdated hook. Holding
    // the lock through onRefUpdated keeps post-update consumers
    // serialized against the same ref's next writer.
    return withRepoLock(repoId, async () => {
      const { dir, vouched } = await openForWrite(repoId, ref);
      return writeTreeUnderLock(
        principal,
        repoId,
        ref,
        memoizedDirReads(dir),
        vouched,
        {
          files: content.files,
          deletes: new Set<string>(),
          changedPathPrefixes: undefined,
          message: content.message,
        },
      );
    });
  }

  // Enumerate every blob directly under `prefix` in the tree at
  // `ref`, returning a map from repo-root-relative path (including the
  // prefix) to bytes. The empty map covers the ref-missing /
  // prefix-missing cases — both legitimate first-write states for the
  // prefix-preserving primitive.
  async function readPrefixBlobs(
    repoId: RepoId,
    reads: ObjectReads,
    ref: string,
    prefix: string,
  ): Promise<Map<string, Uint8Array>> {
    const dir = repoDir(repoId);
    const out = new Map<string, Uint8Array>();
    if (!(await repoHasGitDir(dir))) return out;
    const commitSha = await resolveRefSha(dir, ref);
    if (commitSha === null) return out;
    const treeOid = await resolveTreeEntry(
      reads,
      commitSha,
      prefix.replace(/\/$/, ""),
      "tree",
    );
    if (treeOid === null) return out;
    // One tree read plus one blob read per blob entry, each blob read by
    // its oid from the listing.
    for (const entry of (await reads.readTree(treeOid)).entries) {
      if (entry.type !== "blob") continue;
      const blob = await reads.readBlob(entry.oid);
      out.set(`${prefix}${entry.path}`, blob);
    }
    return out;
  }

  async function writeTreePreservingPrefix(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    args: WriteTreePreservingPrefixArgs,
  ): Promise<WriteResult> {
    gateAccess(principal, repoId, ref, "writeTree");
    validatePreservePrefix(args.preservePrefix);
    return withRepoLock(repoId, async () => {
      // Reading and merging both happen inside the lock so two
      // concurrent callers targeting the same prefix observe each
      // other's commits in serial order — no lost-update window
      // between the read and the writeTree.
      const { dir, vouched } = await openForWrite(repoId, ref);
      const reads = memoizedDirReads(dir);
      const existing = await readPrefixBlobs(
        repoId,
        reads,
        ref,
        args.preservePrefix,
      );
      const files = await args.merge(existing);
      const outside = Object.keys(files).find(
        (filepath) =>
          !filepath.startsWith(args.preservePrefix) ||
          !isPlainRelativePath(filepath, false),
      );
      if (outside !== undefined) {
        throw new Error(
          `preserve_prefix_out_of_scope: merge returned ${JSON.stringify(outside)}, which is not a file path under ${JSON.stringify(args.preservePrefix)}`,
        );
      }
      return writeTreeUnderLock(principal, repoId, ref, reads, vouched, {
        files,
        deletes: new Set([args.preservePrefix]),
        changedPathPrefixes: new Set([args.preservePrefix]),
        message: args.message,
      });
    });
  }

  // Commit a targeted delta: `computeDelta` runs under the per-repo lock
  // against the pinned parent tip and returns the exact files to put and
  // paths to delete; everything else is carried forward by oid. Unlike
  // writeTreePreservingPrefix — which clears and rebuilds a whole prefix
  // from a full merge output — a delta touches only the entries it names,
  // so a caller that mutates one file in a large directory (a claim-check
  // move that adds one entry and deletes another) does not re-hash or
  // re-materialize the untouched siblings. `changedPathPrefixes` is the
  // handler's scoping hint for the touched region; the caller supplies it
  // because the delta has no single prefix to derive it from.
  async function writeTreeDelta(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    args: WriteTreeDeltaArgs,
  ): Promise<WriteResult> {
    gateAccess(principal, repoId, ref, "writeTree");
    validateDeltaScope(args.changedPathPrefixes);
    return withRepoLock(repoId, async () => {
      const { dir, vouched } = await openForWrite(repoId, ref);
      // Pin the parent tip ONCE under the lock and hand the same oid to
      // computeDelta's dedup reads and to the assembly below, so the
      // pre-image the delta is computed against is exactly the pre-image
      // it is committed against — no lost-update window, no second
      // resolve that could (in principle) observe a different tip.
      const parentCommitSha = await resolveRefSha(dir, ref);
      const reads = memoizedDirReads(dir);
      const { priorListDirOids, readBlobByOid } = buildPriorTreeClosures(
        reads,
        parentCommitSha,
      );
      const delta = await args.computeDelta(parentCommitSha, {
        readBlobByOid,
        listDirOids: priorListDirOids,
      });
      for (const p of Object.keys(delta.puts)) validateDeltaPath(p, false);
      for (const d of delta.deletes) validateDeltaPath(d, true);
      assertDeltaUnambiguous(delta.puts, delta.deletes);
      assertDeltaScoped(delta.puts, delta.deletes, args.changedPathPrefixes);
      // An empty delta changes nothing, so an existing ref keeps its tip.
      // A missing ref still gets a commit, which creates it.
      if (
        parentCommitSha !== null &&
        delta.deletes.length === 0 &&
        Object.keys(delta.puts).length === 0
      ) {
        return { commitSha: parentCommitSha, newlyTerminalRuns: [] };
      }
      return writeTreeUnderLock(
        principal,
        repoId,
        ref,
        reads,
        vouched,
        {
          files: delta.puts,
          deletes: new Set(delta.deletes),
          changedPathPrefixes: args.changedPathPrefixes,
          message: args.message,
        },
        { sha: parentCommitSha },
      );
    });
  }

  // How a receive decides whether the ref may move. Both modes move the
  // ref only from `expectedOldSha`, by a compare-and-set against the live
  // tip in the commit step. A one-call receive holds the repo lock from
  // stage to ref write. A prepared receive validates with no lock held, so
  // the ref can move before its commit.
  type ReceiveMode =
    | { readonly kind: "expected"; readonly expectedOldSha: string | null }
    | { readonly kind: "prepared"; readonly expectedOldSha: string | null };

  // A pack staged and walked under the repo lock, ready to validate.
  type StagedReceive = {
    readonly principal: Principal;
    readonly repoId: RepoId;
    readonly ref: string;
    readonly commitSha: string;
    readonly dir: string;
    readonly handler: KindHandler;
    // `NOTHING_STAGED` when `tipVouched`.
    readonly staged: StagedPack;
    // Whether the ref was checked at `commitSha` when the receive was
    // staged, so the receive read no pack and walked nothing. Such a
    // receive validated nothing, so it can only leave the ref where it is
    // or be refused.
    readonly tipVouched: boolean;
    // Whether `commitSha` names a commit object. An annotated tag is not
    // peeled, as git does not peel a ref update's new value. A receive of
    // another object type walks and validates nothing, since the ref does
    // not move to it.
    readonly tipIsCommit: boolean;
    // The repo's `existingCommitsCache` entry when the pack was staged.
    // `removeRepo` deletes that entry, so a different entry, or none,
    // means the repo this pack was staged in is gone.
    readonly incarnation: Set<string>;
    // The ref's tip when the pack was staged.
    readonly priorTip: string | null;
    // The pack's new commits, oldest first. Empty when the store already
    // held `commitSha`, or when `commitSha` is not a commit.
    readonly chain: readonly string[];
    // The commit the walk for `chain` stopped at because the store held
    // it: the oldest new commit's parent, or `commitSha` when the pack
    // brings none. Null when the walk reached a root or a missing parent.
    readonly base: string | null;
    // Whether a prepared receive that moves the ref stopped at a `base`:
    // what commits up to `base` recorded, which a ref that moves here from
    // a tip other than `base` comes to reach.
    readonly baseHoldsHistory: boolean;
    // Whether an expected-mode receive found the ref at `commitSha`, the
    // tip the caller expected. Always false in the prepared mode.
    readonly held: boolean;
    // Whether the validation walks each commit's whole tree: on a ref
    // whose tip the store does not vouch for as checked.
    readonly checkWhole: boolean;
    // Releases the hold on the repository's sync record, taken when the
    // pack was staged.
    readonly releaseSyncRecord: () => void;
  };

  // What the store vouches for at a ref's tip: every object the tip
  // reaches is durable ("synced"), and also every object the tip's tree
  // reaches is in place ("checked"), so a receive on the ref reads only
  // what a commit changed. An older commit's tree is not vouched for as
  // in place. Each ref move the store makes carries its record to the new
  // tip. A tip the record does not name was written by something else,
  // such as an older Hub that did not sync, and can rely on objects the
  // disk does not hold yet or a crash lost. A walk, a durable read or a
  // write at such a tip syncs the git dir whole, once per process, and a
  // receive on it walks each new commit whole. A copy restored from a
  // backup carries its records, which the store trusts, so whoever
  // restores it syncs it before the store starts. The record is a file
  // under `.git/objects-checked/` named by a hash of the ref, so a ref of
  // any length fits.
  type RefVouch = {
    readonly level: "synced" | "checked";
    readonly tip: string;
  };

  const REF_VOUCH = /^(synced|checked) ([0-9a-f]{40})\n$/;

  async function refVouchPath(dir: string, ref: string): Promise<string> {
    return path.join(
      dir,
      ".git",
      "objects-checked",
      await sha256Hex(new TextEncoder().encode(ref)),
    );
  }

  // A record that is missing, torn or unreadable vouches for nothing, which
  // costs a whole sync and walk but never trusts a tip.
  async function readRefVouch(
    repoId: RepoId,
    dir: string,
    ref: string,
  ): Promise<RefVouch | null> {
    let text: string;
    try {
      text = await storageFs.readTextFile(await refVouchPath(dir, ref));
    } catch (cause) {
      if (!isAbsentPathError(cause)) {
        logger.warn`Cannot read what ${ref} of ${repoId.kind}/${repoId.id} was checked at, so it is checked whole again: ${cause instanceof Error ? cause.message : String(cause)}`;
      }
      return null;
    }
    const match = REF_VOUCH.exec(text);
    if (match === null) return null;
    const [, level, tip] = match;
    if ((level !== "synced" && level !== "checked") || tip === undefined)
      return null;
    return { level, tip };
  }

  // Written once every object `vouch.tip` reaches is synced, as soon as the
  // ref moves there, even when the ref's own sync then fails. A crash that
  // rolls the ref back, or loses the record, leaves a record that names
  // another tip than the ref, and so vouches for nothing. Not synced:
  // losing it only costs a whole walk, so a write that fails is logged and
  // does not fail the caller.
  async function recordRefVouch(
    repoId: RepoId,
    dir: string,
    ref: string,
    vouch: RefVouch,
  ): Promise<void> {
    try {
      const file = await refVouchPath(dir, ref);
      await storageFs.mkdir(path.dirname(file), { recursive: true });
      await storageFs.writeFile(file, `${vouch.level} ${vouch.tip}\n`);
    } catch (cause) {
      logger.warn`Cannot record ${ref} of ${repoId.kind}/${repoId.id} as ${vouch.level} at ${vouch.tip}, so it is checked whole again: ${cause instanceof Error ? cause.message : String(cause)}`;
    }
  }

  // Repo dirs whose whole git dir this store has synced, the one used
  // least recently first. Only a writer that ran while this process did
  // not, such as an older Hub that synced nothing, can leave an object on
  // disk unsynced, so once per process is enough. Kept per store: a second
  // store over the same data dir syncs again, which costs a sync and never
  // skips one. Past the cap it drops the dir used least recently, which
  // costs that repository one more whole sync.
  const wholeSyncedDirs = new Set<string>();
  const WHOLE_SYNCED_DIRS_MAX = 65536;

  // Sync all of the git dir, unless this store already has. The caller
  // holds the repo lock, so no write of this process adds or removes a
  // file while the sync lists them.
  async function syncWholeOnce(dir: string): Promise<void> {
    if (wholeSyncedDirs.delete(dir)) {
      wholeSyncedDirs.add(dir);
      return;
    }
    await syncRepositoryDurably(dir);
    for (const leastRecent of wholeSyncedDirs) {
      if (wholeSyncedDirs.size < WHOLE_SYNCED_DIRS_MAX) break;
      wholeSyncedDirs.delete(leastRecent);
    }
    wholeSyncedDirs.add(dir);
  }

  // Sync the git dir whole for a tip the store does not vouch for, once
  // per process, and record the ref as synced at that tip. A ref with no
  // tip reaches nothing, but a write that creates it can keep an object an
  // older store wrote, so it needs that sync too. Answers what the store
  // vouches for at `tip` once it returns.
  async function syncUnlessVouched(
    repoId: RepoId,
    dir: string,
    ref: string,
    tip: string | null,
  ): Promise<RefVouch | null> {
    const vouch = await readRefVouch(repoId, dir, ref);
    if (tip !== null && vouch?.tip === tip) return vouch;
    await syncWholeOnce(dir);
    if (tip === null) return null;
    const synced = { level: "synced", tip } as const;
    await recordRefVouch(repoId, dir, ref, synced);
    return synced;
  }

  // Move `ref` to `commitSha`, and answer a `RefNotDurableError` instead
  // of throwing it, so the caller runs the move's hooks before it fails.
  async function moveRef(
    dir: string,
    ref: string,
    commitSha: string,
  ): Promise<RefNotDurableError | null> {
    try {
      await writeRefDurably(dir, ref, commitSha);
      return null;
    } catch (cause) {
      if (cause instanceof RefNotDurableError) return cause;
      throw cause;
    }
  }

  function repoStillHolds(s: StagedReceive): boolean {
    return existingCommitsCache.get(indexCacheKey(s.repoId)) === s.incarnation;
  }

  // What a receive stages in place of a pack it needs nothing of: no
  // objects, with reads that see only the repository.
  const NOTHING_STAGED: StagedPack = {
    oids: [],
    fs,
    publish: () => Promise.resolve(),
    discard: () => Promise.resolve(),
  };

  async function discardStaged(s: StagedReceive): Promise<void> {
    s.releaseSyncRecord();
    await s.staged.discard().catch((cause: unknown) => {
      // The pack is not in objects/pack, so no reader finds it. The
      // first receive for this dir in the next process removes it.
      logger.warn`Cannot remove staged pack for ${s.repoId.kind}/${s.repoId.id}: ${cause instanceof Error ? cause.message : String(cause)}`;
    });
  }

  // An existing-commit set built with no repo lock, the repo's token
  // when the build started, and the git cache the build read through
  // with its uncharged calls (see `chargePrebuiltScan`).
  type PrebuiltExistingCommits = {
    commits: Set<string>;
    epoch: object;
    cache: object;
    ops: number;
    charged: boolean;
  };

  // Scan a repo's history before a receive takes the repo lock, when
  // the repo has no existing-commit set yet. Answers null when the set
  // exists, when the repo does not exist yet, and when the scan fails: the scan races ref writes and
  // `removeRepo`, so a failure is not a fault of the receive, and the
  // locked scan in `stageReceive` reports a real one. A receive that
  // starts while a scan of the repo runs waits for that scan.
  function prebuildExistingCommits(
    repoId: RepoId,
  ): Promise<PrebuiltExistingCommits | null> {
    const key = indexCacheKey(repoId);
    if (existingCommitsCache.has(key)) {
      return Promise.resolve(null);
    }
    const running = existingCommitsScans.get(key);
    if (running !== undefined) return running;
    let epoch = existingCommitsEpochs.get(key);
    if (epoch === undefined) {
      epoch = {};
      existingCommitsEpochs.set(key, epoch);
    }
    const scan = scanExistingCommits(repoId, epoch).then((prebuilt) => {
      if (prebuilt === null && existingCommitsScans.get(key) === scan) {
        existingCommitsScans.delete(key);
      }
      return prebuilt;
    });
    existingCommitsScans.set(key, scan);
    return scan;
  }

  async function scanExistingCommits(
    repoId: RepoId,
    epoch: object,
  ): Promise<PrebuiltExistingCommits | null> {
    const dir = repoDir(repoId);
    try {
      if (!(await repoHasGitDir(dir))) return null;
      const cache = cacheFor(dir);
      let ops = 0;
      const commits = await snapshotExistingCommits(
        dir,
        () => {
          ops += 1;
          return cache;
        },
        new Set(),
      );
      return { commits, epoch, cache, ops, charged: false };
    } catch (cause) {
      logger.debug`Scan of ${repoId.kind}/${repoId.id} before the repo lock failed; the receive scans under the lock: ${cause instanceof Error ? cause.message : String(cause)}`;
      return null;
    }
  }

  // Charge a prebuilt scan's git calls to its dir's cache entry once,
  // inside the locked span that follows it. A charge before the lock
  // could take the entry over its budget, and the locked span would
  // then start from an empty cache and load every pack index again
  // while it holds the lock.
  function chargePrebuiltScan(
    dir: string,
    prebuilt: PrebuiltExistingCommits | null,
  ): void {
    if (prebuilt === null || prebuilt.charged) return;
    prebuilt.charged = true;
    chargeGitCache(dir, prebuilt.cache, prebuilt.ops);
  }

  // The locked first step of every receive: resolve the tip, stage the
  // pack, and find its new commits. The caller holds the repo lock.
  // `prebuilt` is the caller's scan from before it took the lock, used
  // when the repo still has no set and was not removed since. Answers
  // null, and stages nothing, only in the expected mode, when a checked
  // ref is already at the `commitSha` the caller expected. Any other
  // receive onto a checked ref at `commitSha`, prepared or expected, whose
  // old tip is null or an object the store holds stages no pack either.
  async function stageReceive(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    pack: Uint8Array,
    commitSha: string,
    mode: ReceiveMode,
    prebuilt: PrebuiltExistingCommits | null,
  ): Promise<StagedReceive | null> {
    const dir = repoDir(repoId);
    await storageInitRepo(dir, storageOptsFor(repoId, undefined));
    const handler = handlerFor(repoId);
    // Held from before the sync below until the staged receive is
    // discarded, so no other repository's sync evicts what it recorded.
    const releaseSyncRecord = holdSyncRecord(dir);
    const received = await withReceiveCache(
      dir,
      async (cache): Promise<StagedReceive | null> => {
        chargePrebuiltScan(dir, prebuilt);
        await removeLeftoversOnce(repoId, dir);
        // A receive syncs a pack's rename before it renames the index, so an
        // index without its pack comes from damage outside the store, or
        // from a store that did not sync that rename first. Its objects are
        // gone, and an index naming them fails every read of them, the
        // history scan below included, as an internal error instead of a
        // missing object.
        for (const removed of await removeOrphanPackIndexes(dir)) {
          logger.error`Removed ${removed} from ${repoId.kind}/${repoId.id}: its pack is gone, and with it every object the index named`;
        }
        const existingKey = indexCacheKey(repoId);
        let existingCommits = existingCommitsCache.get(existingKey);
        if (existingCommits === undefined) {
          // Receives that shared one scan each seed with a copy, so a
          // scan below that fails partway leaves the shared set whole for
          // the next receive.
          const seed =
            prebuilt !== null &&
            existingCommitsEpochs.get(existingKey) === prebuilt.epoch
              ? new Set(prebuilt.commits)
              : new Set<string>();
          existingCommits = await snapshotExistingCommits(dir, cache, seed);
          existingCommitsCache.set(existingKey, existingCommits);
          existingCommitsScans.delete(existingKey);
        }
        // Here, not in the commit step, which can run while its caller holds
        // a database lock: the first sync of a repository in a process
        // covers every object directory and ref. It runs before the receive
        // answers, so no answer comes from a ref that a failed write here,
        // or a process that stopped, left unsynced.
        await syncObjectsAndRefs(dir);
        // The tip is read under the lock, not taken from the caller, which
        // read it outside the lock. A receive checks what it adds and makes
        // it durable before it moves the ref, so on a checked ref a held tip
        // needs nothing of the pack.
        const priorTip = await resolveRefSha(dir, ref);
        // A caller that expects the ref at the pack tip already, such as a
        // restore retried after a ref that landed but was not synced, holds
        // it. A prepared receive holds nothing: as in git, a sender whose
        // old tip is stale is refused, whatever the ref holds.
        const held =
          mode.kind === "expected" &&
          mode.expectedOldSha === commitSha &&
          priorTip === commitSha;
        const vouch = await readRefVouch(repoId, dir, ref);
        const refChecked =
          priorTip !== null &&
          vouch?.level === "checked" &&
          vouch.tip === priorTip;
        const checkWhole = !refChecked;
        // The store vouches for every object a checked tip reaches, so a
        // pack whose tip it is brings nothing the receive needs. Such a
        // receive reads no pack, so it can only be a no-op or a refusal. An
        // old tip the store does not hold takes the full stage, so the pack,
        // not the store's record, decides the answer.
        const tipVouched =
          refChecked &&
          priorTip === commitSha &&
          (mode.expectedOldSha === null ||
            (await createObjectPresence(dir)(mode.expectedOldSha)));
        if (held && tipVouched) return null;
        // Also here, not in the commit step, for the same reason as the
        // sync above.
        if (checkWhole) await syncUnlessVouched(repoId, dir, ref, priorTip);

        const staged = tipVouched
          ? NOTHING_STAGED
          : await stagePack(dir, pack, crypto.randomUUID().replace(/-/g, ""));
        try {
          // Git's connectivity check, before any check of the ref: a
          // pushed tip must be in the pack or in the store, whatever its
          // type. One the store holds, even with no ref naming it, needs
          // nothing of the pack.
          if (
            !tipVouched &&
            !staged.oids.includes(commitSha) &&
            !(await createObjectPresence(dir)(commitSha))
          ) {
            throw new Error(
              `missing_objects: commit ${commitSha} is neither in the receiver's store nor in the pack`,
            );
          }
          // A checked ref's tip is a commit. Any other tip is read without
          // peeling, and one that is no commit is refused by the update
          // checks once the pack lands, so nothing of it is walked.
          const tipIsCommit =
            tipVouched ||
            (await objectTypeIn(staged.fs, dir, cache, commitSha)) === "commit";
          if (!tipIsCommit) {
            return {
              principal,
              repoId,
              ref,
              commitSha,
              dir,
              handler,
              staged,
              tipVouched,
              tipIsCommit,
              incarnation: existingCommits,
              priorTip,
              chain: [],
              base: null,
              baseHoldsHistory: false,
              held,
              checkWhole,
              releaseSyncRecord,
            };
          }
          // A pack may carry more than one new commit (e.g. supervisor
          // bootstrap that batches enqueue + dequeue before the hub has
          // the workflow-run repo bootstrapped). The kind handler's
          // prior-tree closures must point at THAT commit's parent -- not
          // the ref's tip before the pack arrived -- so an intra-pack
          // transition (inbox in commit N, processing in commit N+1) is
          // validated against the right pre-image. We walk the parent
          // chain from tip back to the first commit already present in
          // the pre-pack history, then call validatePush once per new
          // commit in topological (oldest-first) order. A single-commit
          // pack collapses to the same behaviour as the tip-only path.
          //
          // The walk reads `existingCommits`, which a commit changes in
          // place, so it runs under the lock.
          const { chain, base } = await collectNewCommits(
            dir,
            staged.fs,
            cache,
            commitSha,
            priorTip,
            existingCommits,
          );
          // A receive that moves the ref onto history other than its tip,
          // such as another ref's commits or a new root on a ref that has a
          // tip, has that history walked whole, which proves its objects
          // present but not durable, so the git dir is synced whole too. A
          // workflow-run sender leaves out only what its ref's own history
          // holds, but another, such as a git client, leaves out what any
          // ref holds, so its pack can rely on another ref's objects too.
          // A new commit the store held before the pack can rely on
          // objects the disk does not hold yet, which the publish of this
          // pack does not sync. A refused push synced the objects it
          // published, but an older Hub that synced nothing can have left
          // such a commit.
          const inPack = new Set(staged.oids);
          if (
            !held &&
            (base !== priorTip ||
              repoId.kind !== "workflow-run" ||
              chain.some((oid) => !inPack.has(oid)))
          ) {
            await syncWholeOnce(dir);
          }
          // Only a prepared receive reports partial findings.
          const baseHoldsHistory = mode.kind === "prepared" && base !== null;
          return {
            principal,
            repoId,
            ref,
            commitSha,
            dir,
            handler,
            staged,
            tipVouched,
            tipIsCommit,
            incarnation: existingCommits,
            priorTip,
            chain,
            base,
            baseHoldsHistory,
            held,
            checkWhole,
            releaseSyncRecord,
          };
        } catch (err) {
          await staged.discard().catch(() => undefined);
          throw err;
        }
      },
    ).catch((err: unknown) => {
      releaseSyncRecord();
      throw err;
    });
    if (received === null) releaseSyncRecord();
    return received;
  }

  // Whether the store holds a blob, told without reading it, once per oid.
  // Like a loose writer's `keep`, it trusts an object in place, loose or
  // named by a pack index, to be whole: a torn one fails the read that
  // needs it.
  function storeHoldsBlob(dir: string): (oid: string) => Promise<boolean> {
    const present = createObjectPresence(dir);
    const answers = new Map<string, Promise<boolean>>();
    return (oid) => {
      let held = answers.get(oid);
      if (held === undefined) {
        held = present(oid);
        answers.set(oid, held);
      }
      return held;
    };
  }

  // What `validateStaged` found: each commit's findings, in chain order,
  // and every object it checked, which with the commits is all the new
  // tip relies on beyond the tip it builds on.
  type ValidatedPack = {
    readonly findings: readonly PushFindings[];
    readonly checked: ReadonlySet<string>;
  };

  // Validate each new commit of a staged pack against its own
  // first-parent tree, through the staged view. It needs no lock: each
  // result depends only on the commit and its parent, which no write
  // changes.
  async function validateStaged(s: StagedReceive): Promise<ValidatedPack> {
    const { principal, repoId, ref, dir, handler } = s;
    if (!s.tipIsCommit) return { findings: [], checked: new Set() };
    return withReceiveCache(dir, async (cache) => {
      const receive = receiveReads(dir, s.staged.fs, cache);
      const { reads } = receive;
      // Shared across the pack's commits so a subtree common to several is
      // walked once by the admission gate below.
      const seenTreeOids = new Set<string>();
      const checked = new Set<string>([...s.chain, s.commitSha]);
      const inPack = new Set(s.staged.oids);
      const storeHolds = storeHoldsBlob(dir);
      const holds = async (oid: string) => {
        checked.add(oid);
        return inPack.has(oid) || (await storeHolds(oid));
      };
      // One scope for every commit of the pack, so a handler parses
      // a blob that many commits carry once per receive.
      const validationScope = {};
      // Admission gate for EVERY kind, before the per-kind validatePush:
      // an asset tree carrying a symlink (which can escape its directory
      // at checkout) or a submodule (a dangling gitlink the pack cannot
      // reproduce) is refused here, so the ref never advances. No kind
      // legitimately pushes either; `writeTreeToDisk` rejects both at
      // materialization as the defense-in-depth backstop. Per-commit, so
      // an intermediate commit that adds a symlink a later commit deletes
      // is still caught.
      const admit = async (
        commitSha: string,
        treeOid: string,
        parentTreeOid: string | null,
      ) => {
        const inadmissible = await findInadmissibleTreeEntry(
          reads,
          holds,
          treeOid,
          parentTreeOid,
          seenTreeOids,
        );
        if (inadmissible?.kind === "missing blob") {
          throw new Error(
            `missing_objects: commit ${commitSha} names blob ${inadmissible.oid} at ${inadmissible.path}, which is neither in the receiver's store nor in the pack`,
          );
        }
        if (inadmissible !== null) {
          // The substrate owns the `path_violation:` prefix on the thrown
          // message, so the reason omits it (matching every handler reason).
          const reason = `${inadmissible.kind} at ${inadmissible.path} is not allowed in a pushed asset tree (commit ${commitSha})`;
          logger.debug`validatePush rejected ${repoId.kind}/${repoId.id} on ${ref} at commit ${commitSha}: ${reason}`;
          throw new Error(`path_violation: ${reason}`);
        }
      };
      // Every object read here is one a commit or its parent holds, so a
      // read that finds none means the pack assumed the receiver holds an
      // object it does not, not that the pack is malformed.
      const readingObjectsOf = async <T>(
        commitSha: string,
        check: () => Promise<T>,
      ): Promise<T> => {
        try {
          return await check();
        } catch (err) {
          if (!hasCode(err) || err.code !== "NotFoundError") throw err;
          throw new Error(
            `missing_objects: commit ${commitSha} needs an object that is neither in the receiver's store nor in the pack`,
            { cause: err },
          );
        }
      };
      // A parent whose tree a receive into this ref checked: the ref's tip
      // at prepare on a checked ref, or a commit of this pack checked just
      // before. Any other parent, such as a commit of another ref, is not
      // vouched for, so a commit on it is walked whole.
      const checkedParents = new Set<string>(
        s.checkWhole || s.priorTip === null ? [] : [s.priorTip],
      );
      const validateCommit = async (
        newCommit: string,
      ): Promise<PushFindings> => {
        const parsed = await reads.readCommit(newCommit);
        const parents = parsed.parent;
        const declaredParent =
          parents.length === 0 ? null : (parents[0] ?? null);
        // When the commit declares a parent the receiver does not
        // have in its object store, the substrate cannot
        // reconstruct the prior tree the kind handler would
        // validate against. For kinds whose handler reads prior
        // bytes to enforce append-only invariants (workflow-run),
        // silently degrading to "empty prior" lets a path in the
        // new commit that overwrites an immutable prior-tree
        // entry slip through unchecked — append-only enforcement
        // accepts a brand-new path, not a path that contradicts
        // an entry the handler cannot read. The workflow-run
        // `createPack` above starts each pack at the last commit the
        // receiver acked, so this fires only when the receiver no
        // longer holds a commit it acked; the pack is rejected as
        // missing objects.
        //
        // Other kinds ship deploy-shape packs (tip commit + tree
        // only) as their normal flow and their handlers do not
        // read prior bytes, so a dangling parent there is
        // structurally normal and the substrate continues to
        // collapse to the no-prior path.
        let parentSha: string | null = null;
        let parentTreeOid: string | null = null;
        if (declaredParent !== null) {
          try {
            parentTreeOid = (await reads.readCommit(declaredParent)).tree;
            parentSha = declaredParent;
          } catch (err) {
            if (!hasCode(err) || err.code !== "NotFoundError") throw err;
            if (repoId.kind === "workflow-run") {
              throw new Error(
                `missing_objects: commit ${newCommit} declares parent ${declaredParent} which is neither in the receiver's store nor in the pack`,
              );
            }
          }
        }
        const { priorReadBlob, priorListDir, priorListDirOids } =
          buildPriorTreeClosures(reads, parentSha);
        const prospective = buildTreeReadClosures(reads, parsed.tree);
        const changedPathPrefixes = await computeChangedPathPrefixes(
          reads,
          parsed.tree,
          parentTreeOid,
        );
        await admit(
          newCommit,
          parsed.tree,
          s.checkWhole || parentSha === null || !checkedParents.has(parentSha)
            ? null
            : parentTreeOid,
        );
        checkedParents.add(newCommit);
        const result = await handler.validatePush({
          repoId,
          ref,
          principal,
          topLevelTreePaths: await prospective.topLevelTreePaths(),
          readBlob: prospective.readBlob,
          listDir: prospective.listDir,
          listDirOids: prospective.listDirOids,
          priorReadBlob,
          priorListDir,
          priorListDirOids,
          changedPathPrefixes,
          validationScope,
        });
        if (!result.ok) {
          logger.debug`validatePush rejected ${repoId.kind}/${repoId.id} on ${ref} at commit ${newCommit}: ${result.reason}`;
          throw new Error(`path_violation: ${result.reason}`);
        }
        return {
          newlyTerminalRuns: result.newlyTerminalRuns ?? [],
          approvalWaitChanges: result.approvalWaitChanges ?? [],
          dispatchEvidence: result.dispatchEvidence ?? NO_DISPATCH_EVIDENCE,
        };
      };
      // A pack that brings no commit names a tip the store holds already,
      // from this ref or another. A commit step whose compare-and-set
      // passes records that tip's tree as checked, so the tree is checked
      // unless the ref was checked at that tip. A lost object then fails
      // as missing_objects, and the sender's full resend restores it.
      //
      // A ref that moves to that tip runs the kind's validation on it, as
      // for a new commit, against its own first parent: the change it
      // carried when it landed. Its findings were reported then, so they
      // are dropped. The validation is not only a check: the skill kind
      // stages in validatePush what its onRefUpdated installs.
      if (s.chain.length === 0 && s.priorTip !== s.commitSha) {
        receive.advance();
        await readingObjectsOf(s.commitSha, () => validateCommit(s.commitSha));
      } else if (s.chain.length === 0 && s.checkWhole) {
        await readingObjectsOf(s.commitSha, async () =>
          admit(s.commitSha, (await reads.readCommit(s.commitSha)).tree, null),
        );
      }
      const findings: PushFindings[] = [];
      for (const newCommit of s.chain) {
        // The memo window now holds this commit and its parent.
        receive.advance();
        findings.push(
          await readingObjectsOf(newCommit, () => validateCommit(newCommit)),
        );
      }
      for (const tree of seenTreeOids) checked.add(tree);
      return { findings, checked };
    });
  }

  // Whether an object the pack brings, that the repository holds already,
  // is on disk without a sync. Only one the validation checked can need
  // one: the tip the receive builds on is vouched for, which this store
  // does only for a tip whose objects are durable, and nothing else the
  // pack brings is relied on. After this store synced the whole git dir,
  // none does.
  function heldOnDisk(
    s: StagedReceive,
    validated: ValidatedPack,
  ): (oid: string) => boolean {
    return (oid) => wholeSyncedDirs.has(s.dir) || !validated.checked.has(oid);
  }

  // Write the staged pack's objects into the repository, synced, once the
  // validation passed and before any check of the ref update, as git's
  // receive-pack migrates its quarantine before it runs them. A refused
  // update therefore keeps the objects, with no ref naming them, which
  // restores any the store is missing. One the store holds loose, or
  // packed when this pack is large, is kept unread, so a torn one stays
  // torn. A second publish does nothing. The caller holds the repo lock.
  async function publishStaged(
    s: StagedReceive,
    validated: ValidatedPack,
  ): Promise<void> {
    await withReceiveCache(s.dir, (cache) =>
      s.staged.publish(heldOnDisk(s, validated), cache()),
    );
  }

  // The checks git's receive-pack runs on each ref update before its ref
  // transaction, with the pack's objects published. A workflow-run
  // repository refuses a non-fast-forward, as git does under
  // receive.denyNonFastForwards, which checks only branches. Git reads the
  // old tip from its object store, so an old tip no ref reached, such as a
  // commit a refused push left, is checked like any other, and one it does
  // not hold as a commit is a bad ref, as is a new tip that is not a commit.
  // A held tip leaves the ref in place, and a create has no old tip to drop
  // history from, so neither is checked. It takes no lock: it reads only
  // published objects, which only `removeRepo` removes. A one-call receive
  // holds the repo lock, and a prepared receive's catch answers a read that
  // a removal failed with `RepoRemovedDuringReceiveError`.
  async function checkUpdate(
    s: StagedReceive,
    oldSha: string | null,
  ): Promise<void> {
    const { repoId, ref, commitSha, dir } = s;
    if (
      repoId.kind !== "workflow-run" ||
      !ref.startsWith("refs/heads/") ||
      oldSha === null ||
      s.held
    ) {
      return;
    }
    await withReceiveCache(dir, async (cache) => {
      if (!(await isCommitObject(dir, oldSha))) {
        throw new BadRefError(ref, oldSha, null);
      }
      if (!s.tipIsCommit) throw new BadRefError(ref, oldSha, commitSha);
      if (
        !(await descendsFrom(dir, cache, commitSha, oldSha, s.chain, s.base))
      ) {
        throw new NonFastForwardError(ref, commitSha, oldSha);
      }
    });
  }

  // Leave a ref that is at the pack tip already where it is, and record
  // its tip as checked. Unless the ref was checked at that tip when the
  // pack was staged, the validation checked the tip's tree, and the
  // pack's objects landed to restore any the store is missing. The caller
  // holds the repo lock.
  async function keepHeldTip(s: StagedReceive): Promise<void> {
    const { repoId, ref, commitSha, dir } = s;
    // Does nothing unless a write here failed since the stage.
    await syncObjectsAndRefs(dir);
    await recordRefVouch(repoId, dir, ref, {
      level: "checked",
      tip: commitSha,
    });
  }

  // The locked last step of every receive: git's ref transaction. The
  // caller published the staged pack's objects, ran `checkUpdate`, and
  // holds the repo lock. `validated` is the result of `validateStaged`.
  async function commitStaged(
    s: StagedReceive,
    validated: ValidatedPack,
    mode: ReceiveMode,
  ): Promise<PackCommitResult> {
    const { repoId, ref, commitSha, dir, handler } = s;
    if (!repoStillHolds(s)) throw new RepoRemovedDuringReceiveError(repoId);
    const liveTip = await resolveRefSha(dir, ref);
    // The compare-and-set of git's ref transaction: the ref moves only
    // while it is still at the sender's old tip. Another receive can move
    // the ref while a prepared receive validates, even to a tip that holds
    // this pack's tip, and the sender learns that tip from the refusal.
    if (liveTip !== mode.expectedOldSha) {
      throw new IncorrectOldValueError(ref, mode.expectedOldSha, liveTip);
    }
    // After the old value, as in git's ref transaction. Git refuses a
    // non-commit only on a branch, but every kind reads a tree from its
    // ref's tip, so the Hub refuses it on any ref.
    if (!s.tipIsCommit) throw new InvalidNewValueError(ref, commitSha);
    // As in git, an update whose old and new ids match passes and changes
    // nothing: the ref stays, and no hook runs.
    if (liveTip === commitSha) {
      await keepHeldTip(s);
      return {
        kind: "applied",
        findingsPartial: false,
        newlyTerminalRuns: [],
        approvalWaitChanges: [],
      };
    }
    // A receive that read no pack checked nothing that moves the ref. The
    // ref left `commitSha` for the sender's old tip after the stage, so a
    // send staged against the live tip reads the pack.
    if (s.tipVouched) {
      throw new UnreadPackTipMovedError(ref, commitSha, liveTip);
    }
    // An old tip inside this pack's chain already applied the commits up
    // to it, so only the later commits' findings are new.
    const firstNew =
      mode.expectedOldSha === null
        ? 0
        : s.chain.indexOf(mode.expectedOldSha) + 1;

    // The publish synced the objects before the ref names them, and a ref
    // that cannot be synced is thrown after the hooks, so the caller never
    // acks a ref a crash could roll back.
    const notDurable = await moveRef(dir, ref, commitSha);
    // The validation checked the new tip's tree, whole or against a parent
    // it found checked, or the ref was checked at that tip when the pack
    // was staged and no write removes an object. So the record follows the
    // ref whatever the live tip was.
    await recordRefVouch(repoId, dir, ref, {
      level: "checked",
      tip: commitSha,
    });

    for (const sha of s.chain) s.incarnation.add(sha);
    await handler.onRefUpdated({
      repoId,
      ref,
      oldSha: liveTip,
      newSha: commitSha,
    });
    await emitRefUpdate(repoId, ref, liveTip, commitSha);
    if (notDurable !== null) throw notDurable;
    const applied = validated.findings.slice(firstNew);
    return {
      kind: "applied",
      // What `base` holds was already reachable when it is the old tip.
      // Otherwise the ref may now reach what commits up to `base` recorded,
      // which no finding here covers.
      findingsPartial:
        firstNew === 0 && s.baseHoldsHistory && s.base !== mode.expectedOldSha,
      newlyTerminalRuns: applied.flatMap((found) => found.newlyTerminalRuns),
      approvalWaitChanges: applied.flatMap(
        (found) => found.approvalWaitChanges,
      ),
    };
  }

  // The store reads a ref name and an object id as paths on disk, so a
  // receive takes only a ref under `refs/` that git accepts, and only full
  // object ids, as `openCommittedReadsAtCommit` does. A name such as
  // `refs/heads/../../<repo>/.git/refs/heads/main` would otherwise read
  // another repository's ref.
  function assertReceiveArgs(
    ref: string,
    commitSha: string,
    expectedOldSha: string | null,
  ): void {
    if (!ref.startsWith("refs/") || !isValidRefName(ref)) {
      throw new Error(`ref_invalid: ${JSON.stringify(ref)}`);
    }
    for (const sha of [commitSha, expectedOldSha]) {
      if (sha !== null && !/^[0-9a-f]{40}$/.test(sha)) {
        throw new Error(`commit_sha_invalid: ${sha}`);
      }
    }
  }

  async function receivePack(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    pack: Uint8Array,
    commitSha: string,
    expectedOldSha: string | null,
  ): Promise<NewlyTerminalRun[]> {
    gateAccess(principal, repoId, ref, "receivePack");
    assertReceiveArgs(ref, commitSha, expectedOldSha);
    const mode = { kind: "expected", expectedOldSha } as const;
    const prebuilt = await prebuildExistingCommits(repoId);

    // One lock span covers git's order: the stage, the validation, the
    // publish, the update checks, the compare-and-set against
    // `expectedOldSha`, the ref write, and the onRefUpdated hook. The
    // skill kind stages its index in validatePush and promotes it in
    // onRefUpdated, so no other write may run between them. `oldSha` for
    // onRefUpdated is the tip the compare-and-set observed, read once
    // under the lock.
    return withRepoLock(repoId, async () => {
      const s = await stageReceive(
        principal,
        repoId,
        ref,
        pack,
        commitSha,
        mode,
        prebuilt,
      );
      if (s === null) return [];
      try {
        const validated = await validateStaged(s);
        await publishStaged(s, validated);
        await checkUpdate(s, expectedOldSha);
        return (await commitStaged(s, validated, mode)).newlyTerminalRuns;
      } finally {
        await discardStaged(s);
      }
    });
  }

  async function prepareReceivePack(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    pack: Uint8Array,
    commitSha: string,
    expectedOldSha: string | null,
  ): Promise<PreparedReceivePack> {
    gateAccess(principal, repoId, ref, "receivePack");
    assertReceiveArgs(ref, commitSha, expectedOldSha);
    // The validation runs with no lock, and commit runs onRefUpdated
    // under a later lock. A kind whose validatePush stages state for
    // onRefUpdated (the skill kind does) needs one lock span over both,
    // so only the workflow-run kind, the one caller of this path, may
    // use it. The validation also depends on no pack being removed while
    // it reads, and nothing but `removeRepo` removes one.
    if (repoId.kind !== "workflow-run") {
      throw new Error(
        `prepareReceivePack: kind ${repoId.kind} is not workflow-run; a prepared receive validates with no repo lock, so it accepts only the workflow-run kind`,
      );
    }
    // The ref can move while this receive validates, so the
    // compare-and-set on `expectedOldSha` runs in commit.
    const mode = { kind: "prepared", expectedOldSha } as const;
    const prebuilt = await prebuildExistingCommits(repoId);
    const s = await withRepoLock(repoId, () =>
      stageReceive(principal, repoId, ref, pack, commitSha, mode, prebuilt),
    );
    if (s === null) {
      throw new Error(
        `prepareReceivePack: the stage of ${commitSha} for ${repoId.kind}/${repoId.id} answered a held tip, which only the expected mode has`,
      );
    }

    let validated: ValidatedPack;
    let dispatchEvidence: WorkflowDispatchEvidence = NO_DISPATCH_EVIDENCE;
    try {
      validated = await validateStaged(s);
      const ofPack = s.handler.dispatchEvidenceOfPack;
      if (ofPack !== undefined) {
        dispatchEvidence = ofPack(
          validated.findings.map((found) => found.dispatchEvidence),
        );
      }
      // The caller runs `commit()` under a database lock, so the pack is
      // published here and `commit()` only moves the ref. It takes the
      // repo lock to do so, so it can still wait for another receive into
      // this repo to publish its pack. When it moves none, or never runs,
      // the objects stay with no ref naming them.
      await withRepoLock(repoId, async () => {
        if (!repoStillHolds(s)) {
          throw new RepoRemovedDuringReceiveError(repoId);
        }
        await publishStaged(s, validated);
      });
      await checkUpdate(s, expectedOldSha);
    } catch (err) {
      // A repo removed during validation can fail its reads. That is not
      // a fault of the pack, so it gets its own error. `removeRepo`
      // changes the incarnation under the lock, so read it there. The
      // discard also takes the lock: a removal of the staging dir that
      // runs alongside the removal of the repo dir can leave part of the
      // repo dir behind.
      const removed = await withRepoLock(repoId, async () => {
        await discardStaged(s);
        return !repoStillHolds(s);
      });
      if (removed && !(err instanceof RepoRemovedDuringReceiveError)) {
        throw new RepoRemovedDuringReceiveError(repoId, { cause: err });
      }
      throw err;
    }

    // `commit()` claims the receive when it is called, not when it gets
    // the lock, so a `discard()` called after it does nothing while the
    // commit waits for the lock.
    let state: "open" | "committed" | "discarded" = "open";
    return {
      dispatchEvidence,
      commit: async () => {
        if (state !== "open") {
          throw new Error(
            `prepared receive of ${commitSha} for ${repoId.kind}/${repoId.id} was already ${state}`,
          );
        }
        state = "committed";
        return withRepoLock(repoId, async () => {
          try {
            return await commitStaged(s, validated, mode);
          } finally {
            await discardStaged(s);
          }
        });
      },
      // The removal takes the repo lock for the same reason as the
      // discard of a failed validation.
      discard: async () => {
        if (state !== "open") return;
        state = "discarded";
        await withRepoLock(repoId, () => discardStaged(s));
      },
    };
  }

  async function createPack(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    pinned?: { commitSha: string; retain: boolean },
  ): Promise<{ pack: Uint8Array; commitSha: string; ref: string }> {
    gateAccess(principal, repoId, ref, "createPack");
    if (pinned !== undefined && repoId.kind !== "workflow-run") {
      if (
        principal.kind !== "hub" ||
        (repoId.kind !== "workflow" && repoId.kind !== "package-registry")
      ) {
        throw new Error(
          "Pinned definition packs require Hub access to a workflow or package-registry asset",
        );
      }
      if (!/^[a-f0-9]{40}$/.test(pinned.commitSha))
        throw new Error("Invalid pinned definition commit");
      return withRepoLock(repoId, async () => {
        const dir = repoDir(repoId);
        await removeLeftoversOnce(repoId, dir);
        await readingObject(pinned.commitSha, () =>
          git.readCommit({ fs, dir, oid: pinned.commitSha }),
        );
        if (pinned.retain) {
          // Nothing prunes a Hub repo today, but this ref is all that keeps
          // approved source bytes reachable after a branch is replaced, so a
          // later prune or a manual `git gc` cannot lose them. Its name is its
          // value, so retaining it is idempotent.
          const retainedRef = `${DEFINITION_REF_NAMESPACE}/${pinned.commitSha}`;
          await writeRefDurably(dir, retainedRef, pinned.commitSha);
        }
        const packed = await createDeployPack(dir, pinned.commitSha);
        return { ...packed, ref };
      });
    }
    // `createDeployPack` packs only the tip commit + its tree, which
    // covers the deploy-pack shape every other kind ships (the
    // receiver starts from genesis and applies the tree wholesale).
    // The workflow-run kind ships incrementally and the receiver
    // (the hub) needs to validate per-commit transitions against the
    // sender's prior tree, so the pack must carry every commit since
    // the tip the receiver acked, with the objects those commits
    // changed. Walking the chain here keeps the kind-specific branching
    // at the substrate boundary so the kind handler stays receive-side
    // only.
    if (repoId.kind === "workflow-run") {
      if (pinned !== undefined) {
        if (principal.kind !== "hub" || pinned.retain) {
          throw new Error(
            "Pinned workflow-run packs require Hub access without retain",
          );
        }
        if (!/^[a-f0-9]{40}$/.test(pinned.commitSha)) {
          throw new Error("Invalid pinned workflow-run commit");
        }
      }
      const dir = repoDir(repoId);
      const commitSha =
        pinned !== undefined
          ? pinned.commitSha
          : await git.resolveRef({ fs, dir, ref });
      const stopAt = packedTip(repoId, ref);
      const oids = await collectChainObjects(dir, commitSha, stopAt);
      const result = await git.packObjects({
        fs,
        dir,
        cache: cacheFor(dir),
        oids,
        write: false,
      });
      if (result.packfile === undefined) {
        throw new Error(
          `packObjects returned no packfile for ref "${ref}" (${commitSha})`,
        );
      }
      // The cursor is NOT advanced here. Building a pack only produces
      // bytes; the shipped tip advances in `commitPackedTip` once the
      // receiver acks the transfer that carried these commits. A
      // transfer a reconnect cancels before its ack thus leaves the
      // cursor where it was, so the next `createPack` re-includes the
      // un-acked commits and the receiver still gets a self-consistent
      // chain instead of a pack whose base commit it never received.
      return { pack: result.packfile, commitSha, ref };
    }
    const { pack, commitSha } = await createDeployPack(repoDir(repoId), ref);
    return { pack, commitSha, ref };
  }

  // Advance the incremental-pack cursor for `(repoId, ref)` to
  // `commitSha`. Called by the pack-push pipeline once the receiver has
  // acked the transfer that shipped `commitSha`, or reported holding it
  // when a connection starts. Gating the advance on
  // the ack — rather than advancing inside `createPack` when the pack
  // bytes are produced — is what lets a cancelled-before-ack transfer
  // (a reconnect drops the in-flight push) be re-shipped cleanly: the
  // cursor stays put, so the next `createPack` re-includes the un-acked
  // commits and the receiver gets a self-consistent chain. Only the
  // `workflow-run` kind ships incremental packs; for every other kind
  // `createPack` produces a self-contained pack and the cursor
  // is unused, so this is a no-op there.
  function commitPackedTip(repoId: RepoId, ref: string, commitSha: string) {
    if (repoId.kind !== "workflow-run") return;
    lastPackedTip.set(lastPackedTipKey(repoId, ref), commitSha);
  }

  function forgetPackedTip(repoId: RepoId, ref: string) {
    lastPackedTip.delete(lastPackedTipKey(repoId, ref));
  }

  function packedTip(repoId: RepoId, ref: string): string | null {
    return lastPackedTip.get(lastPackedTipKey(repoId, ref)) ?? null;
  }

  // Collect the objects a workflow-run pack carries: each commit on the
  // first-parent chain from `tipSha` back to `stopAt`, the tip the
  // receiver acked, and the objects its tree holds at a path where its
  // parent's tree holds something else. The receiver holds the acked
  // tip's objects and every other parent is in the pack, so the receiver
  // can read each commit in full. The diff enters only subtrees whose oid
  // changed, so it costs the size of each change, not of the tree. Each
  // commit is diffed on its own: skipping a subtree another commit
  // already collected would lose objects, because that commit diffed it
  // against a different base. A commit with no parent, or whose parent
  // the local store does not hold, is diffed against nothing, so with no
  // `stopAt` the pack holds the full history.
  async function collectChainObjects(
    dir: string,
    tipSha: string,
    stopAt: string | null,
  ): Promise<string[]> {
    const reads = readsWith(dir, fs, () => cacheFor(dir));
    const objects = new Set<string>();
    const collectChanged = async (
      treeOid: string,
      priorOid: string | null,
    ): Promise<void> => {
      if (treeOid === priorOid) return;
      objects.add(treeOid);
      const prior = priorOid === null ? null : await reads.readTree(priorOid);
      for (const entry of (await reads.readTree(treeOid)).entries) {
        const priorEntry = prior?.byName.get(entry.path);
        if (priorEntry?.oid === entry.oid) continue;
        if (entry.type === "tree") {
          await collectChanged(
            entry.oid,
            priorEntry?.type === "tree" ? priorEntry.oid : null,
          );
        } else {
          objects.add(entry.oid);
        }
      }
    };
    const readParent = async (sha: string): Promise<CommitObject | null> => {
      try {
        return await reads.readCommit(sha);
      } catch (err) {
        if (hasCode(err) && err.code === "NotFoundError") return null;
        throw err;
      }
    };

    let sha = tipSha;
    let commit = await reads.readCommit(sha);
    while (sha !== stopAt) {
      objects.add(sha);
      const parentSha = commit.parent[0];
      const parent =
        parentSha === undefined ? null : await readParent(parentSha);
      await collectChanged(commit.tree, parent === null ? null : parent.tree);
      if (parentSha === undefined || parent === null) break;
      sha = parentSha;
      commit = parent;
    }
    return [...objects];
  }

  async function resolveRef(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    opts?: RefReadOpts,
  ): Promise<string | null> {
    gateAccess(principal, repoId, ref, "resolveRef");
    if (opts?.durable === true) return resolveDurably(repoId, ref);
    return resolveRefSha(repoDir(repoId), ref);
  }

  function resolveDurably(repoId: RepoId, ref: string): Promise<string | null> {
    return readDurably(repoId, null, (_dir, resolve) => resolve(ref));
  }

  // Under the repo lock, a write has either synced what it wrote or marked
  // it unsynced, such as a repair that failed to sync its object, and those
  // are synced and flushed before the read returns. A tip `resolve` reads
  // that the store does not vouch for gets the whole sync first, and, as a
  // write does, the directories that hold it are synced.
  function readDurably<T>(
    repoId: RepoId,
    missing: T,
    read: (
      dir: string,
      resolve: (ref: string) => Promise<string | null>,
    ) => Promise<T>,
  ): Promise<T> {
    const dir = repoDir(repoId);
    return withRepoLock(repoId, async () => {
      if (!(await repoHasGitDir(dir))) return missing;
      await storageInitRepo(dir, storageOptsFor(repoId, undefined));
      await removeLeftoversOnce(repoId, dir);
      const value = await read(dir, async (ref) => {
        const tip = await resolveRefSha(dir, ref);
        if (tip !== null) await syncUnlessVouched(repoId, dir, ref, tip);
        return tip;
      });
      await syncObjectsAndRefs(dir);
      return value;
    });
  }

  // Build the committed-read closures pinned to a commit. Shared by the
  // by-ref (`openCommittedReads`) and by-commit
  // (`openCommittedReadsAtCommit`) entrypoints, which differ only in how
  // they obtain and validate the commit SHA.
  function committedReadsAt(dir: string, commitSha: string): CommittedReads {
    const reads = memoizedDirReads(dir);
    const { readBlobByOid } = buildPriorTreeClosures(reads, commitSha);
    const treeOid = async (relPath: string): Promise<string | null> => {
      // "." and "" both name the root tree; resolveTreeEntry treats the
      // empty string as the root, so normalize "." to it.
      const normalized = relPath === "." ? "" : relPath;
      return resolveTreeEntry(reads, commitSha, normalized, "tree");
    };
    const listDir = async (relPath: string): Promise<CommittedTreeEntry[]> => {
      const oid = await treeOid(relPath);
      if (oid === null) return [];
      return listingOf((await reads.readTree(oid)).entries);
    };
    return { listDir, readBlobByOid, treeOid };
  }

  async function repoHasGitDir(dir: string): Promise<boolean> {
    return pathExists(path.join(dir, ".git"));
  }

  async function openCommittedReads(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    opts?: RefReadOpts,
  ): Promise<CommittedReads | null> {
    gateAccess(principal, repoId, ref, "resolveRef");
    const dir = repoDir(repoId);
    const commitSha =
      opts?.durable === true
        ? await resolveDurably(repoId, ref)
        : (await repoHasGitDir(dir))
          ? await resolveRefSha(dir, ref)
          : null;
    if (commitSha === null) return null;
    return committedReadsAt(dir, commitSha);
  }

  async function openCommittedReadsAtCommit(
    principal: Principal,
    repoId: RepoId,
    commitSha: string,
    opts?: RefReadOpts,
  ): Promise<CommittedReads | null> {
    // No single ref to gate on; use the same `"*"`/`resolveRef` bulk-read
    // gate that `listRefs` and `resolveHead` use.
    gateAccess(principal, repoId, "*", "resolveRef");
    if (!/^[0-9a-f]{40}$/.test(commitSha)) {
      throw new Error(`commit_sha_invalid: ${commitSha}`);
    }
    const dir = repoDir(repoId);
    const present =
      opts?.durable === true
        ? await readDurably(repoId, false, async () => {
            if (!(await isCommitObject(dir, commitSha))) return false;
            // No ref vouches for a bare commit, so an older store's
            // unsynced objects are synced as for a tip with no vouch.
            await syncWholeOnce(dir);
            return true;
          })
        : (await repoHasGitDir(dir)) && (await isCommitObject(dir, commitSha));
    if (!present) return null;
    return committedReadsAt(dir, commitSha);
  }

  // The type of the object at `oid` through `gitFs`, or null when it holds
  // none. An annotated tag reads as a tag: as git's update() does with an
  // old or new value, nothing here peels it to the commit it names.
  async function objectTypeIn(
    gitFs: FsClient,
    dir: string,
    cache: () => object,
    oid: string,
  ): Promise<string | null> {
    try {
      const { type } = await git.readObject({
        fs: gitFs,
        dir,
        cache: cache(),
        oid,
        format: "content",
      });
      return type;
    } catch (err) {
      if (hasCode(err) && err.code === "NotFoundError") return null;
      throw err;
    }
  }

  // Whether the repo holds a commit object at `oid`, so a pruned commit
  // reads as a clean `null` rather than a lazy throw on the first tree
  // walk. An object of another type, an annotated tag included, is no
  // commit.
  async function isCommitObject(dir: string, oid: string): Promise<boolean> {
    return (await objectTypeIn(fs, dir, () => cacheFor(dir), oid)) === "commit";
  }

  function subscribe(
    principal: Principal,
    repoId: RepoId,
    ref: string,
    opts: {
      signal: AbortSignal;
      from: "head" | { seq: number };
      bufferLimit?: number;
    },
  ): AsyncIterableIterator<{ seq: number; event: unknown }> {
    gateAccess(principal, repoId, ref, "resolveRef");

    const bufferLimit = opts.bufferLimit ?? DEFAULT_SUBSCRIBE_BUFFER_LIMIT;
    if (!Number.isInteger(bufferLimit) || bufferLimit <= 0) {
      throw new Error(
        `subscribe_buffer_limit_invalid: ${String(opts.bufferLimit)}`,
      );
    }

    const sub: SubscriberState = {
      bufferLimit,
      buffer: [],
      closed: false,
      error: null,
      waiter: null,
    };

    const key = refKey(repoId, ref);
    let set = subscribers.get(key);
    if (set === undefined) {
      set = new Set();
      subscribers.set(key, set);
    }
    set.add(sub);

    const removeSubscriber = () => {
      const current = subscribers.get(key);
      if (current === undefined) return;
      current.delete(sub);
      if (current.size === 0) subscribers.delete(key);
    };

    const finish = () => {
      if (sub.closed) {
        // Already closed by abort or error. Still flush any waiter
        // so the consumer's pending `next()` resolves promptly.
      }
      sub.closed = true;
      removeSubscriber();
      if (sub.waiter !== null) {
        const w = sub.waiter;
        sub.waiter = null;
        w({ value: undefined, done: true });
      }
    };

    const onAbort = () => {
      sub.closed = true;
      removeSubscriber();
      if (sub.waiter !== null) {
        const w = sub.waiter;
        sub.waiter = null;
        w({ value: undefined, done: true });
      }
    };

    if (opts.signal.aborted) {
      // Aborted before any work — return an iterator that yields
      // {done: true} immediately. The subscriber is registered then
      // removed for symmetry with the live path's cleanup.
      onAbort();
    } else {
      opts.signal.addEventListener("abort", onAbort, { once: true });
    }

    // Replay queue: events sourced from history that the iterator
    // surfaces before falling through to the live buffer. Filled
    // synchronously by the first `next()` call (replayHistory walks
    // the history), then drained one entry per next().
    let replayQueue: SubscribeEntry[] | null = null;
    let replayPrimed = false;

    // Seed an empty seq cache with the ref tip's depth, so an update
    // that lands after the seed walks under the repo lock only to that
    // tip, not the whole history. The seed runs with no repo lock, so an
    // update can cache its own entry first; the seed then leaves that
    // entry, which a history with a missing parent advances from.
    async function seedFromTip(dir: string): Promise<void> {
      if (seqCache.has(key)) return;
      const tip = await resolveRefSha(dir, ref);
      if (tip === null) return;
      const depth = await withReceiveCache(dir, (cache) =>
        commitDepth(dir, cache, tip, undefined),
      );
      if (depth !== null && !seqCache.has(key)) {
        seqCache.set(key, { tip, seq: depth });
      }
    }

    async function primeReplay(): Promise<void> {
      replayPrimed = true;
      const dir = repoDir(repoId);
      if (opts.from === "head") {
        // Subscribers that come in with `from: "head"` see only new
        // commits — there is no history to replay.
        await seedFromTip(dir);
        replayQueue = [];
        return;
      }
      const { entries: all, tip } = await replayHistory(dir, ref);
      // Seed an empty seq cache with the replay's tip. A replay with
      // entries read the whole history, so its seed holds for every
      // kind. A history that ends in a missing parent replays nothing,
      // so its seed comes from a walk of the readable history.
      const last = all.at(-1);
      if (last !== undefined && tip !== null) {
        if (!seqCache.has(key)) seqCache.set(key, { tip, seq: last.seq });
      } else {
        await seedFromTip(dir);
      }
      const fromSeq = opts.from.seq;
      replayQueue = all.filter((e) => e.seq >= fromSeq);
    }

    const iterator: AsyncIterableIterator<SubscribeEntry> = {
      [Symbol.asyncIterator]() {
        return iterator;
      },
      async next(): Promise<IteratorResult<SubscribeEntry>> {
        if (!replayPrimed) {
          try {
            await primeReplay();
          } catch (err) {
            finish();
            throw err;
          }
        }
        if (replayQueue !== null && replayQueue.length > 0) {
          const entry = replayQueue.shift();
          if (entry === undefined) throw new Error("unreachable");
          return { value: entry, done: false };
        }
        if (sub.buffer.length > 0) {
          const entry = sub.buffer.shift();
          if (entry === undefined) throw new Error("unreachable");
          return { value: entry, done: false };
        }
        if (sub.error !== null) {
          const err = sub.error;
          sub.error = null;
          finish();
          throw err;
        }
        if (sub.closed) {
          finish();
          return { value: undefined, done: true };
        }
        return new Promise<IteratorResult<SubscribeEntry>>((resolve) => {
          sub.waiter = resolve;
        });
      },
      async return(): Promise<IteratorResult<SubscribeEntry>> {
        opts.signal.removeEventListener("abort", onAbort);
        finish();
        return { value: undefined, done: true };
      },
      async throw(err: unknown): Promise<IteratorResult<SubscribeEntry>> {
        opts.signal.removeEventListener("abort", onAbort);
        finish();
        throw err;
      },
    };

    return iterator;
  }

  async function removeRepo(
    repoId: RepoId,
    { last }: { readonly last?: string } = {},
  ): Promise<void> {
    const dir = repoDir(repoId);
    await withRepoLock(repoId, async () => {
      try {
        if (last !== undefined) {
          let entries: string[];
          try {
            entries = await storageFs.readdir(dir);
          } catch (cause) {
            if (!hasCode(cause) || cause.code !== "ENOENT") throw cause;
            entries = [];
          }
          for (const entry of entries) {
            if (entry === last) continue;
            await storageFs.remove(path.join(dir, entry), {
              recursive: true,
              force: true,
            });
          }
          // Keep the recovery record until the other entries are durably gone.
          if (entries.length > 0) {
            await syncPath(normalizedRuntime, dir);
            await flushRuntime(normalizedRuntime);
          }
          await storageFs.remove(path.join(dir, last), {
            recursive: true,
            force: true,
          });
        }
        await storageFs.remove(dir, { recursive: true, force: true });
        await normalizedRuntime.syncRemovedPath(dir);
        await flushRuntime(normalizedRuntime);
      } finally {
        // Failed deletion or sync may still have changed the repository on disk.
        invalidateGitCache(dir);
        // This delete is the repo's incarnation boundary: a prepared
        // receive holds the deleted set and finds a different entry, or
        // none, when it commits, and a set prebuilt before the delete
        // no longer matches the repo's token.
        existingCommitsCache.delete(indexCacheKey(repoId));
        existingCommitsEpochs.delete(indexCacheKey(repoId));
        existingCommitsScans.delete(indexCacheKey(repoId));
        cleanedDirs.delete(dir);
        wholeSyncedDirs.delete(dir);
        const refPrefix = `${indexCacheKey(repoId)}/`;
        for (const key of [...seqCache.keys()]) {
          if (key.startsWith(refPrefix)) seqCache.delete(key);
        }
        for (const key of [...lastPackedTip.keys()]) {
          if (key.startsWith(refPrefix)) lastPackedTip.delete(key);
        }
      }
    });
  }

  return {
    normalizedRuntime,
    directoryReads: createRepoDirectoryReads(config.runtime),
    initRepo,
    writeTree,
    writeTreePreservingPrefix,
    writeTreeDelta,
    receivePack,
    prepareReceivePack,
    createPack,
    commitPackedTip,
    forgetPackedTip,
    packedTip,
    resolveRef,
    listRefs,
    resolveHead,
    getRepoDir,
    openCommittedReads,
    openCommittedReadsAtCommit,
    subscribe,
    removeRepo,
  };
}
