import type { AuditStore } from "@intx/types/audit";
import type {
  ContextStore,
  TurnReplyTargetStore,
} from "@intx/types/context-store";

import {
  createIsogitStorage,
  type CommitSigner,
  type DurableMirrorReads,
  type ParkedReplyTargetBuffer,
} from "./index";
import { createNodeStorageRuntime } from "./node-runtime";
import { IsogitStore as RuntimeIsogitStore } from "./store";
import { assertPackInflationWithinBounds } from "./pack-inflation-guard";
import type { PackMaterializationLimits } from "./materialization-limits";
export { createNodeStorageRuntime } from "./node-runtime";
export {
  syncPathDurable,
  syncRemovedPathDurable,
  writeFileSynced,
} from "./node-durability";
export { countLooseObjects, gitBytes } from "./node-metrics";

export {
  createIsogitStorage,
  type CommitSigner,
  type DurableMirrorReads,
  type ParkedReplyTargetBuffer,
  type ContextStore,
  type AuditStore,
  type StagedPack,
  type IncludeShaPredicate,
  type InitRepoOpts,
  type StoragePath,
  posixStoragePath,
  type StorageRuntime,
  type StorageFileSystem,
  type NormalizedStorageRuntime,
  normalizeRuntime,
  removeFileAtomicDurable,
  writeFileAtomicDurable,
  UncertainFileRemovalError,
  UncertainFileReplacementError,
  type AtomicWriteOptions,
  DEFAULT_PACK_MATERIALIZATION_LIMITS,
  type PackMaterializationLimits,
  HUB_REF_NAMESPACE,
  RefNotDurableError,
} from "./index";

export const runtime = createNodeStorageRuntime();
const storage = createIsogitStorage(runtime);
const { normalizedRuntime } = storage;

export const {
  collectReachableObjects,
  createAndSwitchBranch,
  createDeployPack,
  createDurableObjectWrites,
  createNegotiatedPack,
  createObjectPresence,
  currentBranch,
  holdSyncRecord,
  initAgentRepo,
  initRepo,
  listBranches,
  logHistory,
  makeDurableRoot,
  pathExists,
  removeOrphanPackIndexes,
  removeStagedPacks,
  repairDamagedPacks,
  stagePack,
  switchBranch,
  syncObjectsAndRefs,
  syncRepositoryDurably,
  writeRefDurably,
  writeTreeToDisk,
  indexPackIntoGitDir: rawIndexPackIntoGitDir,
} = storage;

/**
 * The node build guards `indexPackIntoGitDir` with a per-object inflation scan
 * (`assertPackInflationWithinBounds`) before it indexes, so every node caller
 * that materializes an untrusted pushed pack is protected against a zip bomb
 * without having to remember a separate call. The browser build indexes only
 * its own repos and needs no such guard.
 */
export async function indexPackIntoGitDir(
  gitDir: string,
  pack: Uint8Array,
  commitSha: string,
  limits: PackMaterializationLimits,
): Promise<void> {
  await assertPackInflationWithinBounds(pack, limits);
  await rawIndexPackIntoGitDir(gitDir, pack, commitSha, limits);
}

export class IsogitStore extends RuntimeIsogitStore {
  constructor(dir: string, signer?: CommitSigner) {
    super(normalizedRuntime, normalizedRuntime.path.resolve(dir), signer);
  }
}

export async function createIsogitStore(
  dir: string,
  signer?: CommitSigner,
): Promise<
  ContextStore &
    AuditStore &
    DurableMirrorReads &
    ParkedReplyTargetBuffer &
    TurnReplyTargetStore
> {
  return storage.createIsogitStore(dir, signer);
}
