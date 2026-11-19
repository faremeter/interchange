import type { FsClient } from "isomorphic-git";
import { hasCode } from "@intx/types/has-code";
import { forEachConcurrently } from "./concurrently";

const textDecoder = new TextDecoder();

export function decodeUTF8(bytes: Uint8Array): string {
  return textDecoder.decode(bytes);
}

export interface StoragePath {
  /**
   * `filepath` without its last segment, keeping `..`: the runtime then finds
   * the parent the way it found `filepath`, even through a symlink. The root
   * is its own parent.
   */
  dirname(filepath: string): string;
  join(...parts: string[]): string;
  relative(from: string, to: string): string;
  resolve(filepath: string): string;
}

/**
 * Minimal host capabilities required by the storage implementation.
 *
 * Per-storage process state (sync records, leftover cleanup) is keyed by
 * runtime instance identity, so every caller accessing the same backing
 * storage in one process must share a single `StorageRuntime` instance.
 */
export interface StorageRuntime {
  readonly fs: FsClient;
  readonly path: StoragePath;
  /**
   * Atomically move one namespace entry from `oldPath` to `newPath`: a file,
   * or a directory with everything under it. Init publishes a repository by
   * renaming its whole staging gitdir. A rename that rejects moved nothing,
   * so a runtime that can lose the outcome of one, as one over a network
   * can, settles it before it rejects.
   */
  rename(oldPath: string, newPath: string): Promise<void>;
  /**
   * Remove the tree at `path` in one call, as Node's recursive `rm` does,
   * where `force` also ignores an entry already gone anywhere in it. Every
   * recursive removal comes here, so `path` can also name a plain file or a
   * symlink, which it removes without following. Optional: without it, a
   * recursive removal walks the tree an entry at a time through `fs`.
   */
  removeTree?(path: string, options: { force: boolean }): Promise<void>;
  /**
   * Hand the writes the runtime holds in its own buffers to its storage, at
   * a completed mutation boundary. A flush that fails keeps every write it
   * did not hand over, so the next flush that succeeds hands it over: the
   * store takes what it reads as held once such a flush returns. A runtime
   * whose writes reach its storage as they resolve leaves it out.
   */
  flush?(): Promise<void>;
  /**
   * Make what is at `path` durable: a file's contents, or a directory's
   * entries (files created in it, renamed into it, or removed from it).
   * When nothing is at `path`, it rejects with an error whose `code` is
   * `ENOENT`. A runtime whose writes are durable once they return, or that
   * makes them durable in `flush`, leaves it out.
   */
  sync?(path: string): Promise<void>;
  /**
   * Write `data` to the file at `path` and make its contents durable, as
   * `sync` would, before resolving. `mode` applies when this creates the
   * file. A runtime with file modes and `sync` offers it and syncs through
   * the handle that wrote the file, since a mode such as `0o000` denies
   * reopening it. Without it, the storage layer writes the file and syncs
   * its path.
   */
  writeFileDurable?(
    path: string,
    data: string | Uint8Array,
    options: { mode: number },
  ): Promise<void>;
}

export interface FileSystemStat {
  isDirectory(): boolean;
}

type WriteFileOptions = {
  mode?: number;
};

type RemoveOptions = {
  force?: boolean;
  recursive?: boolean;
};

type FsMethod =
  | "lstat"
  | "mkdir"
  | "readFile"
  | "readdir"
  | "readlink"
  | "rmdir"
  | "stat"
  | "symlink"
  | "unlink"
  | "writeFile";

type UnknownOperation = (...args: unknown[]) => unknown;

function operation(
  value: unknown,
  method: FsMethod,
): UnknownOperation | undefined {
  if (typeof value !== "object" || value === null) {
    return undefined;
  }
  const candidate: unknown = Reflect.get(value, method);
  if (typeof candidate !== "function") {
    return undefined;
  }
  return (...args) => {
    const result: unknown = Reflect.apply(candidate, value, args);
    return result;
  };
}

/**
 * Invoke either shape accepted by isomorphic-git without changing errors.
 * Promise clients expose methods under `promises`; callback clients expose
 * the same methods on the client itself.
 */
function callFs(
  fs: FsClient,
  method: FsMethod,
  args: readonly unknown[],
): Promise<unknown> {
  const promises =
    typeof fs === "object" && fs !== null && "promises" in fs
      ? Reflect.get(fs, "promises")
      : undefined;
  const promiseOperation = operation(promises, method);
  if (promiseOperation !== undefined) {
    return Promise.resolve(promiseOperation(...args));
  }

  const callbackOperation = operation(fs, method);
  if (callbackOperation === undefined) {
    return Promise.reject(
      new TypeError(`Filesystem client does not implement ${method}`),
    );
  }
  return new Promise<unknown>((resolve, reject) => {
    callbackOperation(...args, (cause: unknown, result: unknown) => {
      if (cause !== null && cause !== undefined) {
        reject(cause);
      } else {
        resolve(result);
      }
    });
  });
}

export type PromiseFsMethods = Record<
  FsMethod,
  (...args: unknown[]) => Promise<unknown>
>;

/**
 * Promise-returning forms of every method isomorphic-git calls on `fs`,
 * for a wrapper client that changes a few of them. Each call looks the
 * method up on `fs` again, so the wrapper also sees a method that is
 * replaced after the wrapper is made.
 */
export function promiseFsMethods(fs: FsClient): PromiseFsMethods {
  const call =
    (method: FsMethod) =>
    (...args: unknown[]) =>
      callFs(fs, method, args);
  return {
    lstat: call("lstat"),
    mkdir: call("mkdir"),
    readFile: call("readFile"),
    readdir: call("readdir"),
    readlink: call("readlink"),
    rmdir: call("rmdir"),
    stat: call("stat"),
    symlink: call("symlink"),
    unlink: call("unlink"),
    writeFile: call("writeFile"),
  };
}

/**
 * A view of `fs` that isomorphic-git can read through but not write
 * through: every write operation rejects with `EROFS`.
 */
export function readOnlyFsClient(fs: FsClient): FsClient {
  const methods = promiseFsMethods(fs);
  const refuse = (method: FsMethod) => () =>
    Promise.reject(
      Object.assign(new Error(`EROFS: read-only filesystem, ${method}`), {
        code: "EROFS",
      }),
    );
  return {
    promises: {
      readFile: methods.readFile,
      readdir: methods.readdir,
      stat: methods.stat,
      lstat: methods.lstat,
      readlink: methods.readlink,
      writeFile: refuse("writeFile"),
      mkdir: refuse("mkdir"),
      rmdir: refuse("rmdir"),
      unlink: refuse("unlink"),
      symlink: refuse("symlink"),
    },
  };
}

function fileStat(value: unknown, method: FsMethod): FileSystemStat {
  if (typeof value !== "object" || value === null) {
    throw new TypeError(`Filesystem ${method} returned an invalid stat`);
  }
  const isDirectory: unknown = Reflect.get(value, "isDirectory");
  if (typeof isDirectory !== "function") {
    throw new TypeError(`Filesystem ${method} returned an invalid stat`);
  }
  return {
    isDirectory: () => Boolean(Reflect.apply(isDirectory, value, [])),
  };
}

function directoryEntries(value: unknown): string[] {
  if (!Array.isArray(value)) {
    throw new TypeError("Filesystem readdir returned a non-array value");
  }
  return value.map((entry) => {
    if (typeof entry !== "string") {
      throw new TypeError("Filesystem readdir returned a non-string entry");
    }
    return entry;
  });
}

export interface StorageFileSystem {
  readonly git: FsClient;
  access(filepath: string): Promise<void>;
  readFile(filepath: string): Promise<Uint8Array>;
  readTextFile(filepath: string): Promise<string>;
  writeFile(
    filepath: string,
    data: string | Uint8Array,
    options?: WriteFileOptions,
  ): Promise<void>;
  readdir(filepath: string): Promise<string[]>;
  mkdir(filepath: string, options?: { recursive?: boolean }): Promise<void>;
  stat(filepath: string): Promise<FileSystemStat>;
  lstat(filepath: string): Promise<FileSystemStat>;
  remove(filepath: string, options?: RemoveOptions): Promise<void>;
  rename(oldPath: string, newPath: string): Promise<void>;
}

/** Normalized internal view derived from the public runtime contract. */
export interface NormalizedStorageRuntime {
  readonly fs: StorageFileSystem;
  readonly path: StoragePath;
  flush?(): Promise<void>;
  sync?(path: string): Promise<void>;
  /**
   * Write a file and make its contents durable as `sync` would. A runtime
   * that makes writes durable only in `flush` still needs one.
   */
  writeFileDurable(
    path: string,
    data: string | Uint8Array,
    options: { mode: number },
  ): Promise<void>;
  /**
   * Make the removal of `path` durable, including a prior removal whose
   * sync failed. When its parent was removed too, sync the nearest
   * surviving ancestor. Other failures propagate.
   */
  syncRemovedPath(path: string): Promise<void>;
}

function createStorageFileSystem(runtime: StorageRuntime): StorageFileSystem {
  const stat = async (filepath: string) =>
    fileStat(await callFs(runtime.fs, "stat", [filepath]), "stat");
  const lstat = async (filepath: string) =>
    fileStat(await callFs(runtime.fs, "lstat", [filepath]), "lstat");

  async function mkdir(
    filepath: string,
    options?: { recursive?: boolean },
  ): Promise<void> {
    if (options?.recursive !== true) {
      await callFs(runtime.fs, "mkdir", [filepath]);
      return;
    }

    try {
      await callFs(runtime.fs, "mkdir", [filepath]);
      return;
    } catch (cause) {
      if (hasCode(cause) && cause.code === "EEXIST") {
        if ((await stat(filepath)).isDirectory()) return;
        throw cause;
      }
      if (!hasCode(cause) || cause.code !== "ENOENT") throw cause;
    }

    const resolved = runtime.path.resolve(filepath);
    const parent = runtime.path.dirname(resolved);
    if (parent === resolved) {
      throw new Error(`Cannot create parent directory for ${filepath}`);
    }
    await mkdir(parent, { recursive: true });
    try {
      await callFs(runtime.fs, "mkdir", [filepath]);
    } catch (cause) {
      if (!hasCode(cause) || cause.code !== "EEXIST") throw cause;
      if (!(await stat(filepath)).isDirectory()) throw cause;
    }
  }

  async function remove(
    filepath: string,
    options: RemoveOptions = {},
  ): Promise<void> {
    const force = options.force === true;
    if (options.recursive === true && runtime.removeTree !== undefined) {
      await runtime.removeTree(filepath, { force });
      return;
    }
    try {
      await removeEntry(filepath, options.recursive === true, force);
    } catch (cause) {
      // A concurrent remover can take any entry between the walk's lstat
      // and its unlink or rmdir; under force that entry is still removed.
      if (force && hasCode(cause) && cause.code === "ENOENT") return;
      throw cause;
    }
  }

  async function removeEntry(
    filepath: string,
    recursive: boolean,
    force: boolean,
  ): Promise<void> {
    const entry = await lstat(filepath);
    if (!entry.isDirectory()) {
      await callFs(runtime.fs, "unlink", [filepath]);
      return;
    }
    if (recursive) {
      const entries = directoryEntries(
        await callFs(runtime.fs, "readdir", [filepath]),
      );
      for (const name of entries) {
        await remove(runtime.path.join(filepath, name), {
          recursive: true,
          force,
        });
      }
    }
    await callFs(runtime.fs, "rmdir", [filepath]);
  }

  const readFile = async (filepath: string): Promise<Uint8Array> => {
    const value = await callFs(runtime.fs, "readFile", [filepath]);
    if (value instanceof Uint8Array) {
      return value;
    }
    if (value instanceof ArrayBuffer) {
      return new Uint8Array(value);
    }
    throw new TypeError("Filesystem readFile returned a non-binary value");
  };

  return {
    git: runtime.fs,
    access: async (filepath) => {
      await lstat(filepath);
    },
    readFile,
    readTextFile: async (filepath) => decodeUTF8(await readFile(filepath)),
    writeFile: async (filepath, data, options) => {
      const args =
        options === undefined ? [filepath, data] : [filepath, data, options];
      await callFs(runtime.fs, "writeFile", args);
    },
    readdir: async (filepath) =>
      directoryEntries(await callFs(runtime.fs, "readdir", [filepath])),
    mkdir,
    stat,
    lstat,
    remove,
    rename: (oldPath, newPath) => runtime.rename(oldPath, newPath),
  };
}

// One view per host runtime: what the storage layer records per runtime,
// such as which paths it has synced, then covers every store over it.
const normalized = new WeakMap<StorageRuntime, NormalizedStorageRuntime>();

export function normalizeRuntime(
  runtime: StorageRuntime,
): NormalizedStorageRuntime {
  let view = normalized.get(runtime);
  if (view === undefined) {
    view = createNormalizedRuntime(runtime);
    normalized.set(runtime, view);
  }
  return view;
}

function createNormalizedRuntime(
  runtime: StorageRuntime,
): NormalizedStorageRuntime {
  async function syncRemovedPath(path: string): Promise<void> {
    const sync = runtime.sync?.bind(runtime);
    if (sync === undefined) return;
    let directory = runtime.path.dirname(path);
    for (;;) {
      try {
        await sync(directory);
        return;
      } catch (cause) {
        const parent = runtime.path.dirname(directory);
        if (!hasCode(cause) || cause.code !== "ENOENT" || parent === directory)
          throw cause;
        directory = parent;
      }
    }
  }

  const fs = createStorageFileSystem(runtime);
  return {
    fs,
    path: runtime.path,
    ...(runtime.flush === undefined
      ? {}
      : { flush: () => runtime.flush?.() ?? Promise.resolve() }),
    ...(runtime.sync === undefined
      ? {}
      : { sync: (path: string) => runtime.sync?.(path) ?? Promise.resolve() }),
    writeFileDurable: async (path, data, options) => {
      if (runtime.writeFileDurable !== undefined) {
        await runtime.writeFileDurable(path, data, options);
        return;
      }
      await fs.writeFile(path, data, options);
      await runtime.sync?.(path);
    },
    syncRemovedPath,
  };
}

export async function syncPath(
  runtime: NormalizedStorageRuntime,
  path: string,
): Promise<void> {
  await runtime.sync?.(path);
}

// How many paths `syncPaths` syncs at once, so a large set does not run
// out of file descriptors.
const SYNC_CONCURRENCY = 16;

/**
 * Sync each of `paths`, a bounded number at once. After a failure it
 * starts no more, and it throws the first failure only once the syncs
 * already running have settled, so a caller that cleans up on failure
 * does not race them.
 */
export async function syncPaths(
  runtime: NormalizedStorageRuntime,
  paths: readonly string[],
): Promise<void> {
  if (runtime.sync === undefined) return;
  await forEachConcurrently(paths, SYNC_CONCURRENCY, (p) =>
    syncPath(runtime, p),
  );
}

/** Sync every file and directory under `root`, and `root` itself. */
export async function syncTree(
  runtime: NormalizedStorageRuntime,
  root: string,
): Promise<void> {
  if (runtime.sync === undefined) return;
  const paths: string[] = [];
  const walk = async (dir: string): Promise<void> => {
    for (const name of await runtime.fs.readdir(dir)) {
      const entry = runtime.path.join(dir, name);
      if ((await runtime.fs.stat(entry)).isDirectory()) await walk(entry);
      else paths.push(entry);
    }
    paths.push(dir);
  };
  await walk(root);
  await syncPaths(runtime, paths);
}

export async function pathExists(
  runtime: NormalizedStorageRuntime,
  filepath: string,
): Promise<boolean> {
  try {
    await runtime.fs.access(filepath);
    return true;
  } catch (cause) {
    if (hasCode(cause) && cause.code === "ENOENT") return false;
    throw cause;
  }
}

export async function flushRuntime(
  runtime: NormalizedStorageRuntime,
): Promise<void> {
  await runtime.flush?.();
}
