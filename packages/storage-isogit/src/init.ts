import git from "isomorphic-git";
import { getLogger } from "@intx/log";
import { hasCode } from "@intx/types/has-code";
import type { CommitSigner } from "./signer";
import { buildSigningArgs } from "./commit-helpers";
import {
  flushRuntime,
  pathExists,
  syncPath,
  syncPaths,
  syncTree,
  type NormalizedStorageRuntime,
} from "./runtime";
import {
  createEvictionReporter,
  evictLeastRecent,
  touchEntry,
} from "./recently-used";
import { forgetSyncRecord, SYNC_RECORDS_MAX } from "./sync-record";

const logger = getLogger(["storage-isogit", "init"]);

const AUTHOR = {
  name: "interchange-harness",
  email: "harness@interchange.local",
};

const HUB_AUTHOR = {
  name: "interchange-hub",
  email: "hub@interchange.local",
};

const DEFAULT_GITIGNORE = "keys/\n";

async function isGitRepo(
  runtime: NormalizedStorageRuntime,
  dir: string,
): Promise<boolean> {
  return pathExists(runtime, runtime.path.join(dir, ".git"));
}

// Make `dir` and the directories above it that it lacks. Returns the ones
// that must be synced before a crash cannot lose them: each it made, and
// the directory that holds the outermost.
async function makeDirs(
  runtime: NormalizedStorageRuntime,
  dir: string,
): Promise<string[]> {
  const missing: string[] = [];
  let current = runtime.path.resolve(dir);
  let holder = current;
  while (!(await pathExists(runtime, current))) {
    missing.unshift(current);
    holder = runtime.path.resolve(runtime.path.join(current, ".."));
    if (holder === current) break;
    current = holder;
  }
  await runtime.fs.mkdir(dir, { recursive: true });
  return missing.length === 0 ? [] : [holder, ...missing];
}

// `dir` and each directory above it, up to and including `root`.
function holdersUpTo(
  runtime: NormalizedStorageRuntime,
  dir: string,
  root: string,
): string[] {
  const top = runtime.path.resolve(root);
  const holders: string[] = [];
  let current = runtime.path.resolve(dir);
  while (current !== top) {
    holders.push(current);
    const parent = runtime.path.resolve(runtime.path.join(current, ".."));
    if (parent === current) throw new Error(`${dir} is not under ${root}`);
    current = parent;
  }
  return [...holders, top];
}

/**
 * Make `dir`, a `durableRoot` for later `initRepo` calls, and make it
 * durable: each directory this call makes is synced, and so is the one
 * that holds the outermost. `initRepo` syncs the directory that holds
 * `durableRoot` only when it makes `durableRoot`, since that directory can
 * belong to someone else who need not let this process read it. A caller
 * whose other writes can make `durableRoot` first calls this before them.
 * A `durableRoot` that already exists is left to whoever made it.
 */
export async function makeDurableRoot(
  runtime: NormalizedStorageRuntime,
  dir: string,
): Promise<void> {
  const made = await makeDirs(runtime, dir);
  if (made.length === 0) return;
  await syncPaths(runtime, made);
  await flushRuntime(runtime);
}

// Written into `.git-init` before anything else, so a later call can tell
// a build a crashed call left from a `.git-init` that is not its own.
const BUILD_MARK = "intx-init";
const BUILD_MARK_TEXT =
  "@intx/storage-isogit initRepo builds a repository here\n";

// Remove what a crashed call left in `building`: a directory whose mark
// holds the mark's text, or one with nothing in it but a mark a crash cut
// short. Anything else there is not this code's, so the call refuses to
// touch it.
async function removeLeftBuild(
  runtime: NormalizedStorageRuntime,
  building: string,
): Promise<void> {
  const refuse = (cause?: unknown) =>
    new Error(
      `${building} exists and is not a repository that initRepo was building`,
      { cause },
    );
  let names: string[];
  try {
    names = await runtime.fs.readdir(building);
  } catch (cause) {
    if (!hasCode(cause)) throw cause;
    if (cause.code === "ENOENT") return;
    // A file there is never a build.
    if (cause.code === "ENOTDIR") throw refuse(cause);
    throw cause;
  }
  if (names.length > 0) {
    if (!names.includes(BUILD_MARK)) throw refuse();
    const mark = await runtime.fs.readTextFile(
      runtime.path.join(building, BUILD_MARK),
    );
    const cutShort = names.length === 1 && BUILD_MARK_TEXT.startsWith(mark);
    if (mark !== BUILD_MARK_TEXT && !cutShort) throw refuse();
    // The mark goes last, once the rest is durably gone, so a crash part
    // way through leaves a build a later call still knows as its own.
    for (const name of names) {
      if (name === BUILD_MARK) continue;
      await runtime.fs.remove(runtime.path.join(building, name), {
        recursive: true,
        force: true,
      });
    }
    await syncPath(runtime, building);
    await flushRuntime(runtime);
    await runtime.fs.remove(runtime.path.join(building, BUILD_MARK));
  }
  await runtime.fs.remove(building);
}

// Per runtime and repository, the holders this process synced for it. A
// crash between the rename to `.git` and those syncs leaves a repository
// no later build would sync, so the first call in a process that finds one
// syncs them. A build drops the entry and the repository's sync record, so
// a repository built anew is not taken for the old one. It covers as many
// repositories as the sync records, and past that drops the one used least
// recently, which costs only a repeat of its syncs.
const syncedHolders = new WeakMap<
  NormalizedStorageRuntime,
  Map<string, string>
>();
const reportHolderEvictions = createEvictionReporter((dropped) => {
  logger.warn`Synced holders dropped past the cap of ${String(SYNC_RECORDS_MAX)} repositories since the last report: ${String(dropped)}; the next call for each of those repositories syncs its directories again`;
});

const holdersKey = (holding: readonly string[]) => holding.join("\0");

function recordHoldersSynced(
  runtime: NormalizedStorageRuntime,
  repo: string,
  holding: readonly string[],
): void {
  let synced = syncedHolders.get(runtime);
  if (synced === undefined) {
    synced = new Map();
    syncedHolders.set(runtime, synced);
  }
  const dropped = evictLeastRecent(synced, SYNC_RECORDS_MAX);
  if (dropped > 0) reportHolderEvictions(runtime, dropped);
  synced.set(repo, holdersKey(holding));
}

/**
 * Per-call options for `initRepo`.
 *
 *   - `signer`: enables a hub-authored signed genesis (gpgsig header
 *     populated via the callback). When omitted, the genesis is
 *     authored as the harness identity and unsigned.
 *   - `gitignore`: overrides the body written to `.gitignore` in the
 *     genesis tree. When omitted, the default `keys/\n` body is used,
 *     keeping the historical behaviour for every existing caller.
 *     The asset-route REST handler ships a richer body that includes
 *     OS/editor cruft, common build output, and `keys/`.
 *   - `durableRoot`: a directory that holds `dir`. Creating the
 *     repository then syncs every directory from `dir` up to and
 *     including `durableRoot`, not only the ones this call made, so a
 *     directory that a crashed earlier call made is synced too, and the
 *     first call in a process that finds the repository syncs them again.
 *     The directory that holds `durableRoot` is synced only when this call
 *     makes `durableRoot` (see `makeDurableRoot`).
 *   - `unborn`: makes the repository with no commit. `HEAD` names
 *     `refs/heads/main`, which does not exist until a caller writes the
 *     first commit, with no parent. No `.gitignore` is written, so the
 *     type does not accept `signer` or `gitignore` with it.
 */
export type InitRepoOpts = { durableRoot?: string } & (
  | { unborn: true; signer?: never; gitignore?: never }
  | { unborn?: false; signer?: CommitSigner; gitignore?: string }
);

/**
 * Initialize a git repository with a .gitignore and an initial commit
 * that holds it, or, with `unborn`, with no commit.
 * Idempotent: safe to call on a directory that already contains a git repo.
 * Callers serialize calls for one `dir`, since a call replaces any
 * `.git-init` it finds.
 *
 * Used by the hub for repos that don't need sidecar-specific scaffolding.
 * isomorphic-git resolves a branch only when it holds a commit. The
 * initial commit gives `refs/heads/main` a tip at once; with `unborn`, the
 * branch resolves only after the caller writes its first commit.
 *
 * The repository is built in `.git-init`, made durable whole, and renamed
 * to `.git`, so a crash never leaves a partial `.git`; the directories
 * that hold `.git` are synced after the rename (see `durableRoot`). The
 * next call replaces a `.git-init` a crash left and refuses one this code
 * did not make. The first call in a process that finds a repository syncs
 * its holders and flushes again, in case a crash or a failure came between
 * the rename and those steps.
 */
export async function initRepo(
  runtime: NormalizedStorageRuntime,
  dir: string,
  opts: InitRepoOpts = {},
): Promise<void> {
  const repo = runtime.path.resolve(dir);
  const holding =
    opts.durableRoot === undefined
      ? [repo]
      : holdersUpTo(runtime, dir, opts.durableRoot);
  const made = await makeDirs(runtime, dir);

  if (await isGitRepo(runtime, dir)) {
    const synced = syncedHolders.get(runtime);
    const recorded =
      synced === undefined ? undefined : touchEntry(synced, repo);
    if (recorded !== holdersKey(holding)) {
      await Promise.all(holding.map((d) => syncPath(runtime, d)));
      await flushRuntime(runtime);
      recordHoldersSynced(runtime, repo, holding);
    }
    return;
  }

  syncedHolders.get(runtime)?.delete(repo);
  forgetSyncRecord(runtime, repo);
  const building = runtime.path.join(dir, ".git-init");
  await removeLeftBuild(runtime, building);
  await runtime.fs.mkdir(building);
  const mark = runtime.path.join(building, BUILD_MARK);
  await runtime.fs.writeFile(mark, BUILD_MARK_TEXT);
  // Durable before any Git file, so a crash never leaves Git files under
  // a mark that is missing or cut short, which no later call would remove.
  await syncPath(runtime, mark);
  await syncPath(runtime, building);
  await flushRuntime(runtime);
  await git.init({
    fs: runtime.fs.git,
    dir,
    gitdir: building,
    defaultBranch: "main",
  });
  if (opts.unborn !== true) {
    const gitignoreBody = opts.gitignore ?? DEFAULT_GITIGNORE;
    await runtime.fs.writeFile(
      runtime.path.join(dir, ".gitignore"),
      gitignoreBody,
    );
    await git.add({
      fs: runtime.fs.git,
      dir,
      gitdir: building,
      filepath: ".gitignore",
    });

    const author = opts.signer === undefined ? AUTHOR : HUB_AUTHOR;
    await git.commit({
      fs: runtime.fs.git,
      dir,
      gitdir: building,
      message: "Initialize repository",
      author,
      ...buildSigningArgs(opts.signer),
    });
  }
  await syncTree(runtime, building);
  await flushRuntime(runtime);
  const gitdir = runtime.path.join(dir, ".git");
  await runtime.fs.rename(building, gitdir);
  const toSync = new Set([...made, ...holding]);
  await Promise.all([...toSync].map((d) => syncPath(runtime, d)));
  await flushRuntime(runtime);
  recordHoldersSynced(runtime, repo, holding);
  // The mark only told a build apart. A crash that undoes this removal
  // leaves a file in `.git` that nothing reads.
  await runtime.fs.remove(runtime.path.join(gitdir, BUILD_MARK));
}

/**
 * Initialize a sidecar-side context repository. Creates a single initial
 * commit containing only `.gitignore`; subsequent reactor cycles overwrite the per-cycle files (`turns.jsonl`,
 * `metadata.json`) at the repository root and commit them, with the cycle
 * record in `cycle.json`, via `commit`.
 *
 * Idempotent: safe to call on a directory that already contains a git repo.
 */
export async function initAgentRepo(
  runtime: NormalizedStorageRuntime,
  dir: string,
): Promise<void> {
  await runtime.fs.mkdir(dir, { recursive: true });

  if (await isGitRepo(runtime, dir)) {
    await flushRuntime(runtime);
    return;
  }

  await git.init({ fs: runtime.fs.git, dir, defaultBranch: "main" });

  await runtime.fs.writeFile(runtime.path.join(dir, ".gitignore"), "keys/\n");
  await git.add({ fs: runtime.fs.git, dir, filepath: ".gitignore" });

  await git.commit({
    fs: runtime.fs.git,
    dir,
    message: "Initialize agent repository",
    author: AUTHOR,
  });
  await flushRuntime(runtime);
}

export { AUTHOR, HUB_AUTHOR };
