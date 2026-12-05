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
  type IsogitRuntime,
  type StorageRuntime,
} from "./runtime";

export type { ContextStore, AuditStore, CommitSigner };
export type { StagedPack } from "./pack-receive";
export type { IncludeShaPredicate } from "./pack-send";
export type { DurableMirrorReads, ParkedReplyTargetBuffer };
export type { InitRepoOpts } from "./init";
export type { IsogitPath, IsogitRuntime } from "./runtime";
export { writeTreeToDisk } from "./write-tree";
export { indexPackIntoGitDir } from "./index-pack";
export { HUB_REF_NAMESPACE } from "./hub-refs";
export { RefNotDurableError } from "./commit-helpers";
export {
  DEFAULT_PACK_MATERIALIZATION_LIMITS,
  type PackMaterializationLimits,
} from "./materialization-limits";

function bindRepoDir<TArgs extends readonly unknown[], TResult>(
  runtime: StorageRuntime,
  operation: (runtime: StorageRuntime, dir: string, ...args: TArgs) => TResult,
): (dir: string, ...args: TArgs) => TResult {
  return (dir, ...args) =>
    operation(runtime, runtime.path.resolve(dir), ...args);
}

/** Bind the complete storage API to one filesystem runtime. */
export function createIsogitStorage(runtime: IsogitRuntime) {
  const storageRuntime = normalizeRuntime(runtime);
  return {
    storageRuntime,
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
      const resolvedDir = storageRuntime.path.resolve(dir);
      await initAgentRepo(storageRuntime, resolvedDir);
      return new IsogitStore(storageRuntime, resolvedDir, signer);
    },
    initRepo: bindRepoDir(storageRuntime, initRepo),
    makeDurableRoot: bindRepoDir(storageRuntime, makeDurableRoot),
    initAgentRepo: bindRepoDir(storageRuntime, initAgentRepo),
    switchBranch: bindRepoDir(storageRuntime, switchBranch),
    createAndSwitchBranch: bindRepoDir(storageRuntime, createAndSwitchBranch),
    currentBranch: bindRepoDir(storageRuntime, currentBranch),
    listBranches: bindRepoDir(storageRuntime, listBranches),
    logHistory: bindRepoDir(storageRuntime, logHistory),
    pathExists: bindRepoDir(storageRuntime, pathExists),
    createObjectPresence: bindRepoDir(storageRuntime, createObjectPresence),
    stagePack: bindRepoDir(storageRuntime, stagePack),
    writeRefDurably: bindRepoDir(storageRuntime, writeRefDurably),
    syncRepositoryDurably: bindRepoDir(storageRuntime, syncRepositoryDurably),
    createDurableObjectWrites: bindRepoDir(
      storageRuntime,
      createDurableObjectWrites,
    ),
    syncObjectsAndRefs: bindRepoDir(storageRuntime, syncObjectsAndRefs),
    holdSyncRecord: bindRepoDir(storageRuntime, holdSyncRecord),
    removeStagedPacks: bindRepoDir(storageRuntime, removeStagedPacks),
    removeOrphanPackIndexes: bindRepoDir(
      storageRuntime,
      removeOrphanPackIndexes,
    ),
    repairDamagedPacks: bindRepoDir(storageRuntime, repairDamagedPacks),
    createDeployPack: bindRepoDir(storageRuntime, createDeployPack),
    createNegotiatedPack: bindRepoDir(storageRuntime, createNegotiatedPack),
    collectReachableObjects: bindRepoDir(
      storageRuntime,
      collectReachableObjects,
    ),
    writeTreeToDisk: bindRepoDir(storageRuntime, writeTreeToDisk),
    indexPackIntoGitDir: bindRepoDir(storageRuntime, indexPackIntoGitDir),
  };
}
