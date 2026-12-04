// Atomic, durable file replacement for non-rebuildable records. A torn
// write is never visible: the contents land in a temp file that is synced
// and then renamed over the target, so a reader sees the old file or the
// new one. This is the tier for a sole restore source that must survive a
// process kill and a power loss.

import { hasCode } from "@intx/types/has-code";
import { hexEncode } from "@intx/types/hex";

import {
  flushRuntime,
  syncPath,
  type NormalizedStorageRuntime,
} from "./runtime";

export interface AtomicWriteOptions {
  /** Permission mode applied when the temp file is created. */
  mode: number;
}

/**
 * The file at `path` was replaced, and readers see the new contents, but its
 * directory could not be synced or the runtime flushed, so the replacement
 * may not survive a restart. A caller that keeps state in step with the file
 * keeps it on the new contents and reports the write as failed.
 */
export class UncertainFileReplacementError extends Error {
  readonly path: string;

  constructor(path: string, cause: unknown) {
    const detail = cause instanceof Error ? cause.message : String(cause);
    super(
      `replaced ${path}, but its directory sync or flush failed, so the replacement may not survive a restart: ${detail}`,
      { cause },
    );
    this.name = "UncertainFileReplacementError";
    this.path = path;
  }
}

/**
 * Readers no longer see the file at `path`, but its removal failed part way
 * or its directory could not be synced, so the removal may not survive a
 * restart. A caller that keeps state in step with the file drops it from
 * that state and reports the removal as failed.
 */
export class UncertainFileRemovalError extends Error {
  readonly path: string;

  constructor(path: string, cause: unknown) {
    const detail = cause instanceof Error ? cause.message : String(cause);
    super(
      `${path} is gone, but its removal may not survive a restart: ${detail}`,
      { cause },
    );
    this.name = "UncertainFileRemovalError";
    this.path = path;
  }
}

/**
 * Replace `path` with `contents` atomically and durably. The bytes land in a
 * fresh temp file that is synced and then renamed over `path`, so a reader
 * sees the prior complete file or the new one, never a torn one; the sync
 * before the rename carries that past a power loss.
 *
 * The parent directory is synced and the runtime flushed after the rename so
 * the new link is durable too, and a failed sync or flush fails the write:
 * the caller may release an obligation the previous file still records. `mode` applies when the
 * temp file is created, so it holds on every write.
 *
 * @throws UncertainFileReplacementError when the file was replaced but its
 *   directory sync or the flush failed; any other error leaves `path` as it was, since
 *   the runtime's rename moves the temp file over it in one step or not at
 *   all
 */
export async function writeFileAtomicDurable(
  runtime: NormalizedStorageRuntime,
  path: string,
  contents: string | Uint8Array,
  options: AtomicWriteOptions,
): Promise<void> {
  const tmp = `${path}.tmp.${hexEncode(crypto.getRandomValues(new Uint8Array(8)))}`;
  try {
    await runtime.writeFileDurable(tmp, contents, { mode: options.mode });
    await runtime.fs.rename(tmp, path);
  } catch (cause) {
    // A failed write leaves no orphan. The temp may never have been
    // created, and a second failure here must not mask the first.
    await runtime.fs.remove(tmp, { force: true }).catch(() => undefined);
    throw cause;
  }

  try {
    await syncPath(runtime, runtime.path.dirname(path));
    await flushRuntime(runtime);
  } catch (err) {
    throw new UncertainFileReplacementError(path, err);
  }
}

/**
 * Remove `path` durably: remove it, then sync its parent directory so the
 * removal survives a power loss; when the parent is gone too, the nearest
 * surviving ancestor is synced instead, and the runtime is flushed. A file
 * already absent is a completed removal, and the directory sync still runs,
 * committing a prior removal whose sync failed.
 *
 * @throws UncertainFileRemovalError when the file is gone from view but the
 *   removal failed part way or its directory sync or the flush failed; any
 *   other error is a removal that left `path` in view, or one whose outcome
 *   could not be read back
 */
export async function removeFileAtomicDurable(
  runtime: NormalizedStorageRuntime,
  path: string,
): Promise<void> {
  try {
    await runtime.fs.remove(path, { force: true });
  } catch (cause) {
    // A runtime can drop the entry before the step that failed, as
    // LightningFS does when deleting the file's body rejects. A readback
    // that fails too leaves the removal's own error standing.
    const gone = await runtime.fs.lstat(path).then(
      () => false,
      (readback: unknown) => hasCode(readback) && readback.code === "ENOENT",
    );
    if (!gone) throw cause;
    throw new UncertainFileRemovalError(path, cause);
  }
  try {
    await runtime.syncRemovedPath(path);
    await flushRuntime(runtime);
  } catch (err) {
    throw new UncertainFileRemovalError(path, err);
  }
}
