import type { WorkflowDefinitionArtifactStore } from "@intx/db";
import { getLogger } from "@intx/log";
import { computeWireDefinitionHash } from "@intx/types/wire-definition-hash";
import type { ToolPackageManifest } from "@intx/types/tool-packages";
import type { WorkflowDefinitionSource } from "@intx/types/workflow-sources";

import type { WorkflowProbeResult } from "./ws/sidecar-contracts";

// Bump when probe semantics or the stored result shape changes. Probe workers
// must use compatible evaluator code and environments within this version.
const WORKFLOW_PROBE_CACHE_VERSION = 7;

export type WorkflowProbeLeaseTiming = {
  readonly leaseMs: number;
  readonly renewMs: number;
  readonly waitMs: number;
};

export const DEFAULT_PROBE_LEASE_TIMING: WorkflowProbeLeaseTiming = {
  leaseMs: 60_000,
  renewMs: 15_000,
  waitMs: 250,
};

export type WorkflowProbeCache = {
  readonly store: WorkflowDefinitionArtifactStore;
  readonly tenantId: string;
  readonly registryKey: string;
  readonly lease: WorkflowProbeLeaseTiming;
  /** Asked after a probe passes; only true lets others reuse its result. */
  readonly shareable: () => boolean;
  /** False uses a cached result but neither waits for nor publishes one. */
  readonly claim: boolean;
};

const logger = getLogger(["hub-sessions", "workflow-probe-cache"]);

type WorkflowRevisionSelector = {
  readonly assetId: string;
  readonly assetCommitSha: string;
  readonly source: WorkflowDefinitionSource;
  readonly entry: string;
  readonly pin?: string;
};

/**
 * A database lease coordinates probes across Hub processes without holding a
 * transaction open during provisioning. Dependency ranges resolve once per
 * source revision. Until a probe passes with them, one that does not pass
 * deletes that revision so the next request resolves them again; after that
 * they stay, shared or not. Every probe holds the revision with a claim of
 * its own while it runs, so another's failure cannot replace the dependencies
 * it is checking. Only passing results that `shareable` allows are stored, and
 * `artifactId` is set only when the result came from, or was published to, the
 * cache. Without `claim`, a cached result is used but a miss probes under a
 * private claim, so a probe no one else may rely on holds up no one.
 */
export async function withCachedWorkflowProbe<T>(args: {
  cache: WorkflowProbeCache;
  revision: WorkflowRevisionSelector;
  resolveClosure(): Promise<ToolPackageManifest>;
  probe(closure: ToolPackageManifest): Promise<WorkflowProbeResult>;
  validate(
    result: WorkflowProbeResult,
    closure: ToolPackageManifest,
  ): Promise<T>;
  passed(value: T): boolean;
}): Promise<{ value: T; artifactId?: string }> {
  const { store, lease, tenantId, registryKey } = args.cache;
  const { revision } = args;
  // Bump schemaVersion when the revision inputs change shape, so old rows are
  // never read under the new meaning.
  const revisionId = await computeWireDefinitionHash({
    schemaVersion: 1,
    tenantId,
    assetId: revision.assetId,
    assetCommitSha: revision.assetCommitSha,
    source: revision.source,
    entry: revision.entry,
    pin: revision.pin,
    registryKey,
  });
  const id = await computeWireDefinitionHash({
    schemaVersion: WORKFLOW_PROBE_CACHE_VERSION,
    revisionId,
  });

  function revisionRow(closure: ToolPackageManifest) {
    return {
      id: revisionId,
      tenantId,
      assetId: revision.assetId,
      assetCommitSha: revision.assetCommitSha,
      source: revision.source,
      entry: revision.entry,
      closure,
    };
  }

  async function ensureRevision() {
    if (await store.hasRevision(revisionId)) return;
    await store.createRevision(revisionRow(await args.resolveClosure()));
  }

  // A deleted revision can be created again under the same id with another
  // closure. An artifact row keeps its revision, so read the closure only
  // while one is held.
  async function pinnedClosure() {
    const stored = await store.getRevision(revisionId);
    if (stored === null) {
      throw new Error(
        `Workflow definition revision ${revisionId} is missing while an artifact references it`,
      );
    }
    return stored.closure;
  }

  // Freezing exists to keep a validated closure stable. The store deletes only
  // a closure that never passed and that no cache row holds, so a fixed
  // dependency release can be picked up.
  async function dropRevision() {
    try {
      await store.deleteRevision(revisionId);
    } catch (error) {
      logger.warn`Workflow definition revision ${revisionId} was kept after a failed probe: ${String(error)}`;
    }
  }

  await ensureRevision();
  const owner = crypto.randomUUID();
  const privateId = `${id}:${owner}`;
  let claimId = id;
  const claimRevision = () =>
    store.claim({ id: claimId, revisionId, owner, leaseMs: lease.leaseMs });
  let awaitedOwner: string | null = null;
  let closure: ToolPackageManifest;
  for (;;) {
    const artifact = await store.get(id);
    if (artifact?.result != null) {
      return {
        value: await args.validate(artifact.result, await pinnedClosure()),
        artifactId: id,
      };
    }
    // The owner we waited on deleted its claim after a failed probe, or lost
    // it after a crash. Either way it will not publish.
    const awaitedGone =
      awaitedOwner !== null && artifact?.leaseOwner !== awaitedOwner;
    claimId = id;
    let claim = args.cache.claim ? await claimRevision() : "held";
    // If another request already took over the retry, probe here instead of
    // queueing behind an attempt that may fail the same way.
    if (claim === "held" && (!args.cache.claim || awaitedGone)) {
      claimId = privateId;
      claim = await claimRevision();
    }
    if (claim === "claimed") {
      closure = await pinnedClosure();
      break;
    }
    if (claim === "revision_missing") {
      await ensureRevision();
      continue;
    }
    awaitedOwner = artifact?.leaseOwner ?? null;
    await new Promise<void>((resolve) => setTimeout(resolve, lease.waitMs));
  }

  let stopped = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let renewal = Promise.resolve();
  let lostLease = false;
  function scheduleRenewal() {
    timer = setTimeout(() => {
      renewal = store
        .renew(claimId, owner, lease.leaseMs)
        .then(
          (owned) => {
            lostLease = !owned;
          },
          (error: unknown) => {
            // Retry on the next tick. A lease that expires meanwhile is
            // reported by that renewal, not guessed from this error.
            logger.warn`Workflow probe artifact ${claimId} lease renewal failed: ${String(error)}`;
          },
        )
        .then(() => {
          if (!stopped && !lostLease) scheduleRenewal();
        });
    }, lease.renewMs);
  }
  async function stopRenewal() {
    stopped = true;
    clearTimeout(timer);
    await renewal;
  }
  async function abandon() {
    try {
      await store.abandon(claimId, owner);
    } catch {
      // An unavailable database leaves a claim that another request can
      // recover when its lease expires.
    }
  }
  async function abandonRevision() {
    await abandon();
    await dropRevision();
  }

  scheduleRenewal();
  try {
    const result = await args.probe(closure);
    const value = await args.validate(result, closure);
    await stopRenewal();
    if (!args.passed(value)) {
      await abandonRevision();
      return { value };
    }
    // A deploy of this source would install the stored dependencies, not the
    // ones that passed.
    if (!(await store.keepRevision(revisionRow(closure)))) {
      throw new Error(
        "The workflow's dependencies were resolved again while its probe ran; probe it again",
      );
    }
    if (claimId !== id || !args.cache.shareable()) {
      await abandon();
      return { value };
    }
    // Publication is an optimization. A validated result still deploys when
    // the cache cannot record it.
    let reason = "lease lost before publication";
    if (!lostLease) {
      try {
        if (await store.complete(id, owner, result)) {
          return { value, artifactId: id };
        }
      } catch (error) {
        reason = String(error);
      }
    }
    logger.warn`Workflow probe artifact ${id} was not published: ${reason}`;
    await abandon();
    return { value };
  } catch (error) {
    await abandonRevision();
    throw error;
  } finally {
    await stopRenewal();
  }
}
