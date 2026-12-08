import type {
  ContextStore,
  TurnReplyTargetStore,
} from "@intx/types/context-store";
import type { AuditStore } from "@intx/types/audit";
import {
  createAndSwitchBranch,
  currentBranch,
  listBranches,
  logHistory,
  switchBranch,
} from "./history";
import { initAgentRepo, initRepo, makeDurableRoot } from "./init";
import {
  removeOrphanPackIndexes,
  removeStagedPacks,
  stagePack,
} from "./pack-receive";
import { createDeployPack, createNegotiatedPack } from "./pack-send";
import { collectReachableObjects } from "./object-walk";
import { syncRepositoryDurably, writeRefDurably } from "./commit-helpers";
import { createDurableObjectWrites } from "./loose-objects";
import { createObjectPresence } from "./pack-index";
import { repairDamagedPacks } from "./pack-repair";
import { holdSyncRecord, syncObjectsAndRefs } from "./sync-record";
import { writeTreeToDisk } from "./write-tree";
import { indexPackIntoGitDir } from "./index-pack";
import {
  IsogitStore,
  type DurableMirrorReads,
  type ParkedReplyTargetBuffer,
} from "./store";
import type { CommitSigner } from "./signer";
import {
  normalizeRuntime,
  pathExists,
  type StorageRuntime,
  type NormalizedStorageRuntime,
} from "./runtime";

export type { ContextStore, AuditStore, CommitSigner };
export type { StagedPack } from "./pack-receive";
export type { IncludeShaPredicate } from "./pack-send";
export type { DurableMirrorReads, ParkedReplyTargetBuffer };
export type { InitRepoOpts } from "./init";
export type {
  FileSystemStat,
  StoragePath,
  StorageRuntime,
  StorageFileSystem,
  NormalizedStorageRuntime,
} from "./runtime";
export {
  flushRuntime,
  normalizeRuntime,
  pathExists,
  readOnlyFsClient,
  syncPath,
} from "./runtime";
export { posixStoragePath } from "./posix-path";
export {
  removeFileAtomicDurable,
  writeFileAtomicDurable,
  UncertainFileRemovalError,
  UncertainFileReplacementError,
  type AtomicWriteOptions,
} from "./atomic-write";
export { writeTreeToDisk } from "./write-tree";
export { indexPackIntoGitDir } from "./index-pack";
export { HUB_REF_NAMESPACE } from "./hub-refs";
export { RefNotDurableError } from "./commit-helpers";
export {
  DEFAULT_PACK_MATERIALIZATION_LIMITS,
  type PackMaterializationLimits,
} from "./materialization-limits";

function bindRepoDir<TArgs extends readonly unknown[], TResult>(
  runtime: NormalizedStorageRuntime,
  operation: (
    runtime: NormalizedStorageRuntime,
    dir: string,
    ...args: TArgs
  ) => TResult,
): (dir: string, ...args: TArgs) => TResult {
  return (dir, ...args) =>
    operation(runtime, runtime.path.resolve(dir), ...args);
}

/** Bind the complete storage API to one filesystem runtime. */
export function createIsogitStorage(runtime: StorageRuntime) {
  const normalizedRuntime = normalizeRuntime(runtime);
  return {
    normalizedRuntime,
    createIsogitStore: async (
      dir: string,
      signer?: CommitSigner,
    ): Promise<
      ContextStore &
        AuditStore &
        DurableMirrorReads &
        ParkedReplyTargetBuffer &
        TurnReplyTargetStore
    > => {
      const resolvedDir = normalizedRuntime.path.resolve(dir);
      await initAgentRepo(normalizedRuntime, resolvedDir);
      return new IsogitStore(normalizedRuntime, resolvedDir, signer);
    },
    initRepo: bindRepoDir(normalizedRuntime, initRepo),
    makeDurableRoot: bindRepoDir(normalizedRuntime, makeDurableRoot),
    initAgentRepo: bindRepoDir(normalizedRuntime, initAgentRepo),
    switchBranch: bindRepoDir(normalizedRuntime, switchBranch),
    createAndSwitchBranch: bindRepoDir(
      normalizedRuntime,
      createAndSwitchBranch,
    ),
    currentBranch: bindRepoDir(normalizedRuntime, currentBranch),
    listBranches: bindRepoDir(normalizedRuntime, listBranches),
    logHistory: bindRepoDir(normalizedRuntime, logHistory),
    pathExists: bindRepoDir(normalizedRuntime, pathExists),
    createObjectPresence: bindRepoDir(normalizedRuntime, createObjectPresence),
    stagePack: bindRepoDir(normalizedRuntime, stagePack),
    writeRefDurably: bindRepoDir(normalizedRuntime, writeRefDurably),
    syncRepositoryDurably: bindRepoDir(
      normalizedRuntime,
      syncRepositoryDurably,
    ),
    createDurableObjectWrites: bindRepoDir(
      normalizedRuntime,
      createDurableObjectWrites,
    ),
    syncObjectsAndRefs: bindRepoDir(normalizedRuntime, syncObjectsAndRefs),
    holdSyncRecord: bindRepoDir(normalizedRuntime, holdSyncRecord),
    removeStagedPacks: bindRepoDir(normalizedRuntime, removeStagedPacks),
    removeOrphanPackIndexes: bindRepoDir(
      normalizedRuntime,
      removeOrphanPackIndexes,
    ),
    repairDamagedPacks: bindRepoDir(normalizedRuntime, repairDamagedPacks),
    createDeployPack: bindRepoDir(normalizedRuntime, createDeployPack),
    createNegotiatedPack: bindRepoDir(normalizedRuntime, createNegotiatedPack),
    collectReachableObjects: bindRepoDir(
      normalizedRuntime,
      collectReachableObjects,
    ),
    writeTreeToDisk: bindRepoDir(normalizedRuntime, writeTreeToDisk),
    indexPackIntoGitDir: bindRepoDir(normalizedRuntime, indexPackIntoGitDir),
  };
}

export type IsogitStorage = ReturnType<typeof createIsogitStorage>;
