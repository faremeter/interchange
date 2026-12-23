// Lookups that the sidecar wire layer issues against host state. These
// are queries (one answer per question) rather than events (broadcast
// notifications), so they live separately from the event emitter.
//
// Each lookup is a stateless DB or repo call. They are gathered into a
// single struct that the hub app passes to `createSidecarRouter` as
// `lookups`.

import { eq, and, asc, inArray, isNotNull, isNull, ne } from "drizzle-orm";
import type { DB, DBExecutor } from "@intx/db";
import {
  closeWorkflowHistory,
  createApprovalStore,
  runPrincipalActiveKeySql,
  createSignalCorrelationStore,
  createWorkflowPendingProjectionStore,
  createWorkflowRunDispatchStore,
  createWorkflowRunStore,
  expireApprovals,
  isWorkflowHistoryDraining,
  listUndecidedCorrelations,
  workflowHistoryDrain,
  reopenApprovals,
  type UndecidedCorrelation,
} from "@intx/db";
import {
  agentSession,
  liveWorkflowRunStatuses,
  isLiveWorkflowRunStatus,
  sessionMail,
  sidecar,
  sidecarAllocation,
  workflowRun,
} from "@intx/db/schema";
import { getLogger } from "@intx/log";
import { PackReadFaultError } from "@intx/storage-isogit";
import type { PackRejectReason } from "@intx/types/sidecar";
import { signalName } from "@intx/types/signals";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";

import type { AgentRepoStore } from "./agent-repo";
import { generateId } from "@intx/hub-common";
import {
  IncorrectOldValueError,
  BadRefError,
  InvalidNewValueError,
  NonFastForwardError,
  RepoRemovedDuringReceiveError,
  CheckedTipMovedError,
  type ApprovalWaitChange,
} from "./repo-store";
import type {
  SidecarLookups,
  WorkflowRunHistoryClose,
  WorkflowRunPackSource,
} from "./ws/sidecar-events";
import {
  applyWorkflowDispatchEvidence,
  closeSignalsToEndedRuns,
} from "./workflow-dispatch-projection";
import type { WorkflowHistoryReceiveTracker } from "./workflow-history-receives";
import {
  WORKFLOW_RUN_CLAIM_CHECK_REF,
  WORKFLOW_RUN_REF,
} from "./workflow-run-layout";
import {
  describeUnreceivedWorkflowHistory,
  readWorkflowRunRefTips,
} from "./workflow-run-restore";
import { projectTerminalRun } from "./workflow-run-terminal-projection";

const logger = getLogger(["hub", "lookups"]);

/**
 * Bring a deployment's approvals in line with the wait changes a pack
 * carries, in the caller's transaction. Replays the changes in the order
 * given over the correlations they can move, read once, and writes only the
 * net result, so the statements do not grow with the pack.
 */
export async function applyApprovalWaitChanges(
  tx: DBExecutor,
  anchorRunId: string,
  changes: readonly ApprovalWaitChange[],
  now: Date,
): Promise<void> {
  if (changes.length === 0) return;
  const correlations = await listUndecidedCorrelations(
    tx,
    anchorRunId,
    [...new Set(changes.map((change) => change.runId))],
    // Only a change that waits can open a correlation an expiry closed.
    changes.flatMap((change) => (change.waiting ? [change.correlationId] : [])),
  );
  if (correlations.length === 0) return;

  const byRun = new Map<string, UndecidedCorrelation[]>();
  for (const correlation of correlations) {
    const ofRun = byRun.get(correlation.runId);
    if (ofRun === undefined) byRun.set(correlation.runId, [correlation]);
    else ofRun.push(correlation);
  }
  const open = new Map(
    correlations.map((correlation) => [
      correlation.correlationId,
      correlation.open,
    ]),
  );
  for (const change of changes) {
    for (const correlation of byRun.get(change.runId) ?? []) {
      if (correlation.correlationId === change.correlationId)
        open.set(correlation.correlationId, change.waiting);
    }
  }

  const moved = (to: boolean): string[] =>
    correlations
      .filter(
        (correlation) =>
          correlation.open !== to && open.get(correlation.correlationId) === to,
      )
      .map((correlation) => correlation.correlationId);
  await expireApprovals(tx, moved(false), now);
  await reopenApprovals(tx, anchorRunId, moved(true), now);
}

// The one definition of a source that owns the deployment's allocation. The
// unlocked pre-check and the locked recheck of a workflow-run receive both
// use it, so the two cannot disagree.
function sourceOwnsAllocation(
  allocation: typeof sidecarAllocation.$inferSelect | undefined,
  source: WorkflowRunPackSource,
  anchorRunId: string,
): boolean {
  return (
    allocation !== undefined &&
    allocation.id === source.allocationId &&
    allocation.anchorRunId === source.anchorRunId &&
    source.anchorRunId === anchorRunId &&
    allocation.status === "allocated" &&
    allocation.generation === source.generation &&
    allocation.ensureAcceptedGeneration === source.generation
  );
}

// Whether a receive may take history from the owner of `allocation`: while
// the anchor run is live, or while the history drains after an end the Hub
// accepted from it. The unlocked pre-check and the locked recheck both use
// it, as they do `sourceOwnsAllocation`.
function admitsHistory(
  anchorStatus: string,
  allocation: typeof sidecarAllocation.$inferSelect | undefined,
  now: Date,
): boolean {
  return (
    isLiveWorkflowRunStatus(anchorStatus) ||
    (allocation !== undefined && isWorkflowHistoryDraining(allocation, now))
  );
}

// Maps a failure from either step of a workflow-run receive, prepare or the
// locked commit, to the reason the sidecar gets, and logs it. A failed
// compare-and-set on the sender's old tip also carries the ref's tip, so the
// sender can name it as the old tip of its next push.
function packFailureReason(
  workflowRunRepoId: string,
  err: unknown,
): { reason: PackRejectReason; refTip?: string | null } {
  if (err instanceof RepoRemovedDuringReceiveError) {
    // The repository was removed during the receive, so the pack is not
    // at fault.
    logger.warn`Workflow-run pack rejected for ${workflowRunRepoId}: the repository was removed during the receive`;
    return { reason: "path_violation" };
  }
  if (err instanceof PackReadFaultError) {
    // The Hub failed to read an object it holds while it indexed the
    // pack, so the pack is not at fault, and the sender may retry.
    logger.error`Workflow-run pack receive failed for ${workflowRunRepoId}: ${err.message}: ${String(err.cause)}`;
    return { reason: "unavailable" };
  }
  if (err instanceof CheckedTipMovedError) {
    // The receive relied on its ref's check at the pack tip, and the ref
    // left that tip before the commit, so the receive moved nothing, and
    // the pack is not at fault. A send staged against the ref's live tip
    // walks the tree.
    logger.warn`Workflow-run pack for ${workflowRunRepoId} not applied: ${err.message}`;
    return { reason: "unavailable" };
  }
  if (err instanceof NonFastForwardError) {
    logger.warn`Workflow-run pack rejected for ${workflowRunRepoId} as a non-fast-forward: ${err.message}`;
    return { reason: "non_fast_forward" };
  }
  // The store does not hold the sender's old tip, so the ref's tip is not
  // an answer to it; the sender learns the tip from the next welcome.
  if (err instanceof BadRefError) {
    logger.warn`Workflow-run pack rejected for ${workflowRunRepoId}: ${err.message}`;
    return { reason: "bad_ref" };
  }
  // The pushed tip is not a commit, which no retry changes.
  if (err instanceof InvalidNewValueError) {
    logger.warn`Workflow-run pack rejected for ${workflowRunRepoId}: ${err.message}`;
    return { reason: "invalid_new_value" };
  }
  if (err instanceof IncorrectOldValueError) {
    logger.warn`Workflow-run pack rejected for ${workflowRunRepoId}: the sender's old tip is not the ref's tip: ${err.message}`;
    const reason =
      err.expected === null
        ? "reference_already_exists"
        : err.observed === null
          ? "reference_does_not_exist"
          : "incorrect_old_value";
    return { reason, refTip: err.observed };
  }
  const msg = err instanceof Error ? err.message : String(err);
  if (msg.startsWith("path_violation")) {
    logger.warn`Workflow-run pack rejected for ${workflowRunRepoId}: ${msg}`;
    return { reason: "path_violation" };
  }
  // The pack is well formed but assumed the Hub holds an object it does
  // not, so the sidecar answers with the full history.
  if (msg.startsWith("missing_objects")) {
    logger.error`Workflow-run pack rejected for ${workflowRunRepoId}: ${msg}`;
    return { reason: "missing_objects" };
  }
  // Any other failure (filesystem races, a staged pack whose bytes do not
  // match its tip, kind-handler diagnostics surfaced as Error messages, etc.)
  // becomes a structured `corrupt` rejection, and the underlying error is
  // logged so the cause stays traceable on the hub side. Prepare and commit
  // also mix other Hub disk faults into this path: apart from a failed read
  // while the pack is indexed, nothing tells them apart from an unprefixed
  // error a malformed pack raises, so they stay `corrupt` rather than
  // inviting a retry that could never succeed.
  logger.error`Workflow-run pack receive failed for ${workflowRunRepoId}: ${msg}`;
  return { reason: "corrupt" };
}

// A receive step that failed on the Hub's own database or filesystem rather
// than on the pack. The sender may retry the same pack once the Hub
// recovers: a pack whose ref write landed before the failure is refused with
// the ref's tip, which the sender adopts.
function hubFaultReject(workflowRunRepoId: string, step: string, err: unknown) {
  const msg = err instanceof Error ? err.message : String(err);
  logger.error`Workflow-run pack receive failed for ${workflowRunRepoId}: ${step}: ${msg}`;
  return { accepted: false, reason: "unavailable" } as const;
}

export type HubSessionLookupsDeps = {
  db: DB["db"];
  agentRepoStore: AgentRepoStore;
  historyReceives: WorkflowHistoryReceiveTracker;
};

export function createHubSessionLookups(
  deps: HubSessionLookupsDeps,
): Required<
  Omit<
    SidecarLookups,
    | "materializeMailTriggeredRunGrants"
    | "mintCorrespondentGrant"
    | "authorizeMailSend"
    | "resyncCredentials"
    | "loadRunCredentials"
    | "loadRunGrants"
    | "resolveSenderKey"
    | "resolveSenderKeyStrict"
    | "resolveSenderPrincipal"
  >
> {
  const { db, agentRepoStore, historyReceives } = deps;

  const signalCorrelationStore = createSignalCorrelationStore(db);
  const approvalStore = createApprovalStore(db);
  const workflowRunStore = createWorkflowRunStore(db);
  const pendingProjections = createWorkflowPendingProjectionStore(db);
  const dispatchStore = createWorkflowRunDispatchStore(db);

  return {
    async recordSidecarAdapterManifest(sidecarId, adapterManifestDigest) {
      await db
        .update(sidecar)
        .set({ adapterManifestDigest, updatedAt: new Date() })
        .where(
          and(
            eq(sidecar.id, sidecarId),
            ne(sidecar.adapterManifestDigest, adapterManifestDigest),
          ),
        );
    },

    readWorkflowRunRefTips(agentAddress, opts) {
      return readWorkflowRunRefTips(
        agentRepoStore.repoStore,
        agentAddress,
        opts,
      );
    },

    async closeWorkflowRunHistory(source, workerTips) {
      return db.transaction(async (tx): Promise<WorkflowRunHistoryClose> => {
        // Match receive admission: a receive moves Git only while it holds
        // the allocation lock, so this lock waits for any receive that is
        // moving Git, and the tips read under it are the ones a closed
        // history keeps. A closed history rejects every later receive at its
        // locked recheck, including one that is still validating now.
        const [allocation] = await tx
          .select()
          .from(sidecarAllocation)
          .where(
            and(
              eq(sidecarAllocation.id, source.allocationId),
              eq(sidecarAllocation.anchorRunId, source.anchorRunId),
              eq(sidecarAllocation.status, "allocated"),
              eq(sidecarAllocation.generation, source.generation),
              eq(sidecarAllocation.ensureAcceptedGeneration, source.generation),
            ),
          )
          .for("update");
        if (allocation === undefined)
          return {
            closed: false,
            reason: "the deployment's allocation changed",
          };
        if (allocation.historyClosedGeneration === source.generation)
          return { closed: true };
        const [anchor] = await tx
          .select({ status: workflowRun.status })
          .from(workflowRun)
          .where(
            and(
              eq(workflowRun.id, source.anchorRunId),
              eq(workflowRun.anchorRunId, source.anchorRunId),
              eq(workflowRun.address, source.agentAddress),
            ),
          );
        if (anchor === undefined || isLiveWorkflowRunStatus(anchor.status))
          return {
            closed: false,
            reason: "the Hub has not recorded the end of the run",
          };
        const pending = await pendingProjections.list(source.anchorRunId, tx);
        if (pending.some(({ id }) => historyReceives.isInFlight(id)))
          return {
            closed: false,
            reason: "a receive of the deployment's history is in flight",
          };
        // An end the Hub decided closed the history when it was recorded.
        const drain = workflowHistoryDrain(allocation, new Date());
        if (drain === "none") return { closed: true };
        let unreceived: string | null;
        if (workerTips === undefined) {
          unreceived = "the worker did not report its ref tips";
        } else {
          try {
            unreceived = describeUnreceivedWorkflowHistory(
              await readWorkflowRunRefTips(
                agentRepoStore.repoStore,
                source.agentAddress,
                { durable: true },
              ),
              workerTips,
            );
          } catch (cause) {
            unreceived = `the Hub cannot read workflow history: ${cause instanceof Error ? cause.message : String(cause)}`;
          }
        }
        if (unreceived !== null) {
          if (drain === "open") return { closed: false, reason: unreceived };
          logger.error`Closing the history of ${source.anchorRunId} without the rest of its worker's history: ${unreceived}`;
        }
        await closeWorkflowHistory(tx, allocation.id, source.generation);
        return { closed: true };
      });
    },

    async persistMail({ senderAddress, recipients, raw }) {
      // The sender and recipients are run addresses, each backed by its
      // self-anchored workflow_run; resolve each through the resolver. A mail
      // record's `runId` is always null for a run -- it keys on the run's
      // session instead.
      const sender = await resolveRoutableAddress(db, senderAddress);
      if (sender === undefined) {
        throw new Error(
          `No active endpoint found for sender address "${senderAddress}"`,
        );
      }
      if (sender.sessionId === null) {
        throw new Error(
          `Endpoint ${sender.id} has no session for address "${senderAddress}"`,
        );
      }
      const createdAt = new Date();
      const senderRunId = null;

      // Outbound record on the sender's session.
      const outboundId = generateId("sessionMail");
      const outboundRecord = {
        id: outboundId,
        sessionId: sender.sessionId,
        runId: senderRunId,
        tenantId: sender.tenantId,
        direction: "outbound" as const,
        status: "delivered" as const,
        raw,
        createdAt,
      };

      // Inbound records for each recipient that is a live endpoint.
      // Recipients that are not (e.g. human user addresses) are skipped.
      const recipientResults = await Promise.all(
        recipients.map(async (addr) => {
          const endpoint = await resolveRoutableAddress(db, addr);
          if (endpoint === undefined) {
            return null;
          }
          if (endpoint.sessionId === null) {
            logger.warn`Active endpoint ${endpoint.id} for "${addr}" has no session; skipping inbound record`;
            return null;
          }
          return { addr, endpoint, sessionId: endpoint.sessionId };
        }),
      );
      const recipientEndpoints = recipientResults.filter(
        (r): r is NonNullable<typeof r> => r !== null,
      );

      const inboundEntries = recipientEndpoints.map(
        ({ addr, endpoint, sessionId }) => {
          const id = generateId("sessionMail");
          // A folded run is not an instance, so its mail records no runId.
          const runId = null;
          return {
            record: {
              id,
              sessionId,
              runId,
              tenantId: endpoint.tenantId,
              direction: "inbound" as const,
              status: "delivered" as const,
              raw,
              createdAt,
            },
            result: {
              id,
              direction: "inbound" as const,
              runId,
              address: addr,
              createdAt,
            },
          };
        },
      );

      await db
        .insert(sessionMail)
        .values([outboundRecord, ...inboundEntries.map((e) => e.record)]);

      return [
        {
          id: outboundId,
          direction: "outbound" as const,
          runId: senderRunId,
          address: sender.address,
          createdAt,
        },
        ...inboundEntries.map((e) => e.result),
      ];
    },

    async registerSignalCorrelation({
      correlationId,
      runId,
      anchorRunId,
      agentAddress,
      kind,
      approvalSnapshot,
      connectionOpen,
    }) {
      // Resolve tenancy and co-write both rows in one transaction so a resolver
      // never sees a correlation without its approval or vice versa. Both
      // inserts are idempotent on their dedup key (the signal_correlation
      // primary key and the approval's unique correlationId), so a redelivered
      // frame -- sidecar reconnect, workflow-log replay, supervisor restart
      // re-emitting -- is a no-op rather than a unique-violation. `timeoutAt` is
      // null: an agent-step suspend holds indefinitely (`parkOnSignal` is called
      // with no timeout), so no deadline reaches this co-write.
      await db.transaction(async (tx) => {
        // A pack settles approvals while it holds the deployment's allocation
        // row, so this write is ordered against every pack. The connection is
        // checked under that lock: a register still running after its
        // connection closed would otherwise write a pending approval after the
        // new connection's pack retired its wait. The lock comes before the
        // anchor's, as for every other writer.
        await tx
          .select({ id: sidecarAllocation.id })
          .from(sidecarAllocation)
          .innerJoin(
            workflowRun,
            eq(workflowRun.id, sidecarAllocation.anchorRunId),
          )
          .where(
            and(
              eq(workflowRun.address, agentAddress),
              inArray(workflowRun.status, [...liveWorkflowRunStatuses]),
            ),
          )
          .for("update", { of: sidecarAllocation });
        if (!connectionOpen()) return;

        // Resolve tenancy and the run's definition from the deployment's anchor
        // run -- the workflow_run whose id is the deployment id, which the
        // address names. The anchor is the tenancy origin every approval needs
        // (an approval has no agent_instance/agent/principal referent). The
        // lookup keys off `address` (the field the wire layer's ownership gate
        // authorized), not the frame's `anchorRunId`: that is the workflow-run
        // repo slug the supervisor derives from the address
        // (`workflowRunRepoIdForAddress`), cross-checked below against the slug
        // re-derived from `agentAddress` rather than against the row id. A
        // mismatch fails loud instead of silently writing an inconsistent pair.
        // The FK columns take the anchor run's id (= the deployment id), which
        // is what `signal_correlation.anchor_run_id` and `approval.anchor_run_id`
        // reference.
        //
        // The resolution takes a `FOR UPDATE` row lock and runs inside the
        // co-write transaction, gated on a live anchor run ("deployed" or
        // "running"), so the liveness check and the inserts are atomic against a
        // concurrent teardown that flips the anchor run terminal. The lock order
        // is workflow_run before signal_correlation and approval; a teardown
        // path must take the anchor-run lock before touching those rows to keep
        // the ordering acyclic.
        const anchor = await tx
          .select({
            id: workflowRun.id,
            tenantId: workflowRun.tenantId,
            definitionId: workflowRun.definitionId,
          })
          .from(workflowRun)
          .where(
            and(
              eq(workflowRun.address, agentAddress),
              inArray(workflowRun.status, [...liveWorkflowRunStatuses]),
            ),
          )
          .for("update")
          .limit(1)
          .then((rows) => rows[0]);
        if (anchor === undefined) {
          throw new Error(
            `No live workflow run for address "${agentAddress}"; cannot register signal correlation ${correlationId}`,
          );
        }
        const addressSlug = workflowRunRepoIdForAddress(agentAddress).id;
        if (addressSlug !== anchorRunId) {
          throw new Error(
            `Anchor run id mismatch registering signal correlation ${correlationId}: frame claims "${anchorRunId}" but address "${agentAddress}" derives the workflow-run repo slug "${addressSlug}"`,
          );
        }
        const tenantId = anchor.tenantId;
        const definitionId = anchor.definitionId;

        // Lazily anchor the run before its correlation and approval reference
        // it. A workflow-spawned internal run never crosses the external
        // trigger route that links a run principal, so its run row would
        // otherwise not exist; ensure it here so the co-written rows have a
        // referent. The principal is null: an internal run inherits its
        // deployment's grants and has no principal of its own. The insert is
        // idempotent on the run id, so a redelivered register frame -- the same
        // redelivery the co-writes below tolerate -- is a no-op.
        await workflowRunStore.createIfAbsent(
          {
            id: runId,
            anchorRunId: anchor.id,
            definitionId,
            tenantId,
            principalId: null,
            status: "running",
          },
          tx,
        );
        // A run that has ended waits on nothing, and its end has expired its
        // approvals. A registration written after it would stay pending with
        // no run left to take the decision.
        const [target] = await tx
          .select({ status: workflowRun.status })
          .from(workflowRun)
          .where(eq(workflowRun.id, runId));
        if (target === undefined || !isLiveWorkflowRunStatus(target.status))
          return;

        await signalCorrelationStore.registerIfAbsent(
          {
            correlationId,
            tenantId,
            anchorRunId: anchor.id,
            agentAddress,
            runId,
            signalName: signalName(correlationId),
            kind,
          },
          tx,
        );
        await approvalStore.createIfAbsent(
          {
            id: generateId("approval"),
            tenantId,
            anchorRunId: anchor.id,
            runId,
            agentAddress,
            correlationId,
            status: "pending",
            // The register frame guarantees the snapshot (the ask rail is its
            // only producer), so the approver-facing columns are always
            // populated -- never null on this path.
            toolDefinition: {
              name: approvalSnapshot.name,
              description: approvalSnapshot.description,
              inputSchema: approvalSnapshot.inputSchema,
            },
            toolArguments: approvalSnapshot.arguments,
            scope: null,
            timeoutAt: null,
          },
          tx,
        );
      });
    },

    async receiveWorkflowRunPack(repoId, pack, ref, commitSha, oldSha, source) {
      if (repoId.kind !== "workflow-run") {
        throw new Error(
          `hub-session lookups receiveWorkflowRunPack received unsupported repo kind ${JSON.stringify(repoId.kind)}`,
        );
      }
      const workflowRunRepoId = repoId.id;
      if (
        workflowRunRepoIdForAddress(source.agentAddress).id !==
        workflowRunRepoId
      ) {
        logger.warn`Workflow-run pack rejected for ${workflowRunRepoId}: source address does not own the repository`;
        return { accepted: false, reason: "path_violation" as const };
      }
      let anchor;
      try {
        [anchor] = await db
          .select({
            id: workflowRun.id,
            address: workflowRun.address,
            anchorRunId: workflowRun.anchorRunId,
            tenantId: workflowRun.tenantId,
            definitionId: workflowRun.definitionId,
            createdAt: workflowRun.createdAt,
            status: workflowRun.status,
          })
          .from(workflowRun)
          .where(
            and(
              eq(workflowRun.address, source.agentAddress),
              isNotNull(workflowRun.definitionId),
            ),
          )
          .limit(1);
      } catch (err) {
        return hubFaultReject(
          workflowRunRepoId,
          "cannot read deployment anchor",
          err,
        );
      }
      if (
        anchor === undefined ||
        anchor.anchorRunId !== anchor.id ||
        anchor.address === null
      ) {
        logger.warn`Workflow-run pack rejected for ${workflowRunRepoId}: source address has no deployment anchor`;
        return { accepted: false, reason: "path_violation" as const };
      }
      const anchorAddress = anchor.address;
      // An unlocked read, so a fenced or stale source is turned away
      // before it stages or validates anything. It decides nothing on its
      // own: the same check runs again under the allocation lock before
      // Git moves.
      let unlockedAllocation;
      try {
        [unlockedAllocation] = await db
          .select()
          .from(sidecarAllocation)
          .where(eq(sidecarAllocation.anchorRunId, anchor.id))
          .limit(1);
      } catch (err) {
        return hubFaultReject(workflowRunRepoId, "cannot read allocation", err);
      }
      if (!sourceOwnsAllocation(unlockedAllocation, source, anchor.id)) {
        logger.warn`Workflow-run pack rejected for ${workflowRunRepoId}: source connection does not own the deployment's current allocation`;
        return { accepted: false, reason: "path_violation" as const };
      }
      if (!admitsHistory(anchor.status, unlockedAllocation, new Date())) {
        logger.warn`Workflow-run pack rejected for ${workflowRunRepoId}: the deployment's history is closed`;
        return { accepted: false, reason: "path_violation" as const };
      }
      // The repository must exist before the row does. Recovery reads a
      // missing repository as lost history and a ref-less one as a receive
      // that never advanced Git, so a crash between the two must leave the
      // latter.
      try {
        await agentRepoStore.repoStore.initRepo(repoId);
      } catch (err) {
        return hubFaultReject(
          workflowRunRepoId,
          "cannot initialize repository",
          err,
        );
      }
      // Validation is the slow step, so it runs with no DB transaction open
      // and no allocation lock held. It cannot move Git, so a failure here
      // needs no pending row.
      let prepared;
      try {
        prepared = await agentRepoStore.prepareWorkflowRunPack(
          repoId,
          pack,
          ref,
          commitSha,
          oldSha,
        );
      } catch (err) {
        return {
          accepted: false,
          ...packFailureReason(workflowRunRepoId, err),
        };
      }
      // Recorded before Git can advance: Git acceptance and the projection
      // below are not atomic, and this row is the only durable trace of a
      // projection that fails after the ref moves. It is removed here only
      // when the receive provably left Git unchanged or every run, approval
      // and dispatch reached a final decision; otherwise lifecycle recovery
      // reconciles the deployment from Git and removes it.
      const pendingId = generateId("workflowPendingProjection");
      let newlyTerminalRuns;
      let decided = true;
      // Where the receive stood when it failed: before Git, inside the ref
      // write, or after it. Only a failure inside the ref write can be the
      // pack's fault; any other failure is the Hub's own. An object, because
      // the transaction callback moves it on.
      const progress: { phase: "before-git" | "commit" | "after-commit" } = {
        phase: "before-git",
      };
      try {
        historyReceives.begin(pendingId);
        try {
          await pendingProjections.open(pendingId, anchor.id);
        } catch (err) {
          return hubFaultReject(
            workflowRunRepoId,
            "cannot record pending projection",
            err,
          );
        }
        const received = await db.transaction(async (tx) => {
          const [allocation] = await tx
            .select()
            .from(sidecarAllocation)
            .where(eq(sidecarAllocation.anchorRunId, anchor.id))
            .limit(1)
            .for("update");
          if (!sourceOwnsAllocation(allocation, source, anchor.id)) {
            await pendingProjections.close(pendingId, tx);
            return {
              rejected:
                "source connection lost the deployment's current allocation after the unlocked check",
            } as const;
          }
          // Recheck under the lock: the lifecycle service records a run's
          // outcome while holding this row, and history accepted after that
          // would contradict the recorded outcome. A history that drains
          // after an end it recorded itself has no such outcome to contradict.
          const [current] = await tx
            .select({ status: workflowRun.status })
            .from(workflowRun)
            .where(eq(workflowRun.id, anchor.id))
            .limit(1);
          if (
            current === undefined ||
            !admitsHistory(current.status, allocation, new Date())
          ) {
            await pendingProjections.close(pendingId, tx);
            return {
              rejected: `the history of workflow run ${anchor.id} is closed`,
            } as const;
          }

          // A release advances this same row, and the lifecycle service
          // records an outcome under its lock. Keep the lock until the ref
          // decision is made, so ownership cannot change between the
          // rechecks above and the ref write.
          progress.phase = "commit";
          const committed = await prepared.commit();
          progress.phase = "after-commit";
          // Settled while this lock is still held, so two packs settle their
          // approvals in the order their commits reached Git, whichever
          // connection carried each, and a registration lands wholly before
          // or after a pack. A failed update rolls back only its savepoint:
          // failing the transaction would reject a pack Git already holds.
          let approvalsSettled = true;
          if (committed.approvalWaitChanges.length > 0) {
            const { approvalWaitChanges } = committed;
            try {
              await tx.transaction((savepoint) =>
                applyApprovalWaitChanges(
                  savepoint,
                  anchor.id,
                  approvalWaitChanges,
                  new Date(),
                ),
              );
            } catch (err) {
              approvalsSettled = false;
              const msg = err instanceof Error ? err.message : String(err);
              logger.error`Approval update failed for deployment ${anchor.id}; its projection stays pending: ${msg}`;
            }
          }
          // Settled under the same lock as approvals, so mail queued after
          // the lock is released finds the ref moved and checks Git itself.
          // A failure keeps the pending row for lifecycle recovery. Each kind
          // of evidence counts only on the ref recovery reads it from.
          let dispatchesSettled = true;
          const refConsumed =
            ref === WORKFLOW_RUN_CLAIM_CHECK_REF
              ? prepared.dispatchEvidence.consumed
              : [];
          const refAccepted =
            ref === WORKFLOW_RUN_REF ? prepared.dispatchEvidence.accepted : [];
          if (refConsumed.length > 0 || refAccepted.length > 0) {
            try {
              await tx.transaction((savepoint) =>
                applyWorkflowDispatchEvidence(
                  dispatchStore,
                  savepoint,
                  { id: anchor.id, address: anchorAddress },
                  { consumed: refConsumed, accepted: refAccepted },
                  new Date(),
                ),
              );
            } catch (err) {
              dispatchesSettled = false;
              const msg = err instanceof Error ? err.message : String(err);
              logger.error`Dispatch settlement failed for deployment ${anchor.id}; its projection stays pending: ${msg}`;
            }
          }
          return { committed, approvalsSettled, dispatchesSettled } as const;
        });
        if ("rejected" in received) {
          logger.warn`Workflow-run pack rejected for ${workflowRunRepoId}: ${received.rejected}`;
          return { accepted: false, reason: "path_violation" as const };
        }
        const { committed } = received;
        decided = received.approvalsSettled && received.dispatchesSettled;
        // The ref now reaches commits this receive did not validate, so
        // their runs, approvals and dispatches are left to lifecycle
        // recovery, which projects the deployment from the tips.
        if (committed.findingsPartial) {
          decided = false;
          logger.warn`Workflow-run pack for ${workflowRunRepoId} moved ${ref} onto commits the store held already; its projection stays pending`;
        }
        newlyTerminalRuns = committed.newlyTerminalRuns;
      } catch (err) {
        // A receive that reached Git keeps its pending row: the ref may have
        // advanced before the failure, so only a Git read can prove nothing
        // was lost. One that failed earlier provably left Git unchanged, and
        // so did a commit that found its repository removed, failed the
        // compare-and-set on the ref's old tip, found a new tip that is not
        // a commit, or relied on its ref's check and found the ref moved:
        // those checks run before the ref moves. A row kept for a removed
        // repository would make recovery report lost history on every pass.
        if (
          progress.phase === "before-git" ||
          err instanceof RepoRemovedDuringReceiveError ||
          err instanceof IncorrectOldValueError ||
          err instanceof InvalidNewValueError ||
          err instanceof CheckedTipMovedError
        )
          await pendingProjections.close(pendingId).catch((cause: unknown) => {
            logger.warn`Cannot clear pending projection for ${anchor.id}: ${cause instanceof Error ? cause.message : String(cause)}`;
          });
        if (progress.phase !== "commit")
          return hubFaultReject(
            workflowRunRepoId,
            "receive transaction failed",
            err,
          );
        return {
          accepted: false,
          ...packFailureReason(workflowRunRepoId, err),
        };
      } finally {
        historyReceives.end(pendingId);
        // The prepare published the pack, so this only ends the receive,
        // and does nothing once `commit()` ran; it must not change the
        // verdict.
        await prepared.discard().catch((cause: unknown) => {
          logger.warn`Cannot discard the staged pack for ${workflowRunRepoId}: ${cause instanceof Error ? cause.message : String(cause)}`;
        });
      }

      // By the time the substrate returns, the git ref is durably at the pack
      // tip: the commit advanced it, or the push named that tip as its old tip
      // and the ref was already there. So the pack is accepted regardless of
      // what happens below. The approval updates above, the per-run status
      // flip and the principal deactivation are a downstream side effect of
      // that durable tip, not part of accepting the pack, so the verdict stays
      // accepted and the sidecar does not wedge re-pushing a pack that already
      // landed. A redelivery of the same durable tip is refused or reports
      // nothing as new, so a failed update is not retried here; the pending
      // row stays and lifecycle recovery projects the deployment from Git.
      //
      // No signal can be queued for a run this push ended, and its log no
      // longer changes, so its signals settle from Git after the lock is
      // released. A plain read is enough: commit() returned only once its ref
      // write was durable, and every later tip holds the same ended logs.
      if (ref === WORKFLOW_RUN_REF && newlyTerminalRuns.length > 0) {
        try {
          const reads = await agentRepoStore.repoStore.openCommittedReads(
            { kind: "hub" },
            repoId,
            ref,
          );
          if (reads === null)
            throw new Error(`${ref} of ${workflowRunRepoId} is gone`);
          await closeSignalsToEndedRuns(
            dispatchStore,
            db,
            { id: anchor.id, address: anchorAddress },
            new Set(newlyTerminalRuns.map((run) => run.runId)),
            reads,
            new Date(),
          );
        } catch (err) {
          decided = false;
          const msg = err instanceof Error ? err.message : String(err);
          logger.error`Signals to runs that deployment ${anchor.id} ended failed to settle; its projection stays pending: ${msg}`;
        }
      }
      // A run's waits were settled before its end is. Its terminal event is
      // the last of its log, so every wait change the pack carries comes
      // first, and an approval the end expires is not opened again after it.
      const now = new Date();
      for (const { runId, status, terminalEventJson } of newlyTerminalRuns) {
        try {
          const outcome = await db.transaction((tx) =>
            projectTerminalRun(tx, workflowRunStore, {
              anchor,
              runId,
              status,
              terminalEvent: JSON.parse(terminalEventJson) as unknown,
              now,
            }),
          );
          if (outcome === "foreign")
            logger.error`Ignoring terminal event for run ${runId}: it does not belong to source deployment ${anchor.id}`;
        } catch (err) {
          // Per-run isolation: a failed flip for one run must not abort the
          // rest of the batch, and must not throw out of this method -- a throw
          // would leave the sidecar with neither an ack nor a reject for a pack
          // the substrate already accepted.
          decided = false;
          const msg = err instanceof Error ? err.message : String(err);
          logger.error`Terminal DB flip failed for run ${runId} (deployment ${anchor.id}, target status ${status}); its projection stays pending: ${msg}`;
        }
      }
      if (decided) {
        try {
          await pendingProjections.close(pendingId);
        } catch (err) {
          const msg = err instanceof Error ? err.message : String(err);
          logger.warn`Cannot clear pending projection for ${anchor.id}: ${msg}`;
        }
      }

      return { accepted: true };
    },
  };
}

/**
 * A live routing endpoint backing a run address. Each address names one
 * self-anchored `workflow_run`, so the endpoint is always that run.
 */
export interface RoutableEndpoint {
  readonly id: string;
  readonly tenantId: string;
  readonly address: string;
  /**
   * The endpoint's raw run status. Resolution is `endedAt`-filtered, so a
   * resolved endpoint is not necessarily live: a leaked run is deliberately
   * kept routable (terminal status, null `endedAt`) to stay reachable, and the
   * reconnect reaction reads this to keep such an endpoint routable without
   * restoring a collector.
   */
  readonly status: string;
  /**
   * The live session backing this endpoint. A folded run has no session column,
   * so this is the run's not-yet-ended `agent_session`, keyed by the run's
   * principal. Transitional -- it retires when mail record-keeping moves off
   * `agent_session`.
   */
  readonly sessionId: string | null;
}

/**
 * Resolve a run address to the `workflow_run` endpoint backing it, keyed by
 * the run's `address`. Every routable address names one self-anchored run --
 * the deployment's anchor -- so this resolves the run's own address (the
 * source `persistMail` depends on to record a triggered deployment's mail).
 */
export async function resolveRoutableAddress(
  db: DB["db"],
  address: string,
): Promise<RoutableEndpoint | undefined> {
  const runRow = await db
    .select({
      id: workflowRun.id,
      tenantId: workflowRun.tenantId,
      status: workflowRun.status,
      principalId: workflowRun.principalId,
    })
    .from(workflowRun)
    .where(and(eq(workflowRun.address, address), isNull(workflowRun.endedAt)))
    .limit(1)
    .then((rows) => rows[0]);

  if (runRow === undefined) {
    return undefined;
  }

  return {
    id: runRow.id,
    tenantId: runRow.tenantId,
    address,
    status: runRow.status,
    sessionId: await resolveRunSessionId(db, runRow.principalId),
  };
}

/**
 * A folded run has no session column; its session is the `agent_session` keyed
 * by the run's principal. By default this is the live (not-yet-ended) session,
 * matching routing semantics; `includeEnded` also resolves a stopped run's
 * ended session, which mail history needs. Returns null when the run has no
 * principal or no matching session. Transitional, alongside
 * `RoutableEndpoint.sessionId`.
 */
export async function resolveRunSessionId(
  db: DB["db"],
  principalId: string | null,
  opts: { includeEnded?: boolean } = {},
): Promise<string | null> {
  if (principalId === null) {
    return null;
  }
  // One session per run principal (invariant), so limit(1) returns the whole
  // history; order deterministically so a hypothetical second row cannot make
  // the pick flap. If a run ever grows multiple sessions per principal this
  // becomes a union and limit(1) silently truncates.
  const conditions = [eq(agentSession.principalId, principalId)];
  if (opts.includeEnded !== true) {
    conditions.push(isNull(agentSession.endedAt));
  }
  const row = await db
    .select({ id: agentSession.id })
    .from(agentSession)
    .where(and(...conditions))
    .orderBy(asc(agentSession.createdAt))
    .limit(1)
    .then((rows) => rows[0]);
  return row?.id ?? null;
}

/**
 * The folded run that owns a session, or null when the session belongs to no
 * run. This is the inverse of `resolveRunSessionId`: a mail-read path holds a
 * `sessionMail.sessionId` and no address, so it recovers the owning run by
 * joining `workflow_run` to `agent_session` on their shared principal (a folded
 * run, its session, and its launch all key on the same `instancePrincipalId`).
 * Scoped to the tenant and routed through `workflow_run` so the returned id is
 * proven to name a real run of this tenant -- callers key an authorization
 * subject on it, so a session held by a non-run principal must fail closed to
 * null rather than resolve to a fabricated subject.
 */
export async function resolveRunIdForSession(
  db: DB["db"],
  sessionId: string,
  tenantId: string,
): Promise<string | null> {
  // No `endedAt` filter: a stopped run's mail must stay fetchable, so the
  // session resolves whether or not it has ended. The run principal is created
  // per deployment and shared 1:1 by the run and its session, so at most one row
  // matches; order deterministically anyway so a hypothetical second row cannot
  // make the pick flap, mirroring `resolveRunSessionId`.
  const row = await db
    .select({ id: workflowRun.id })
    .from(workflowRun)
    .innerJoin(
      agentSession,
      eq(agentSession.principalId, workflowRun.principalId),
    )
    .where(
      and(eq(agentSession.id, sessionId), eq(workflowRun.tenantId, tenantId)),
    )
    .orderBy(asc(workflowRun.createdAt))
    .limit(1)
    .then((rows) => rows[0]);
  return row?.id ?? null;
}

/**
 * A folded run resolved BY ID for the instance read/interact surface, shaped
 * into one instance-shaped record. Unlike `resolveRoutableAddress` (keyed by
 * address, live-only), this is keyed by the path id and does NOT filter
 * terminated rows -- a stopped run's detail, mail history, and turns are still
 * served. Keep the two separate: routing must never reach a dead endpoint,
 * while the read surface must still render one.
 */
export interface RoutableRecord {
  readonly id: string;
  readonly tenantId: string;
  /** The routing address. Non-null: a run resolves here only when it owns an
   * address. */
  readonly address: string;
  readonly publicKey: string | null;
  /** Raw run status. The wire mapping onto the instance status enum is a
   * hub-api concern, done by the response shaper. */
  readonly status: string;
  readonly createdAt: Date;
  /** A run has no `updatedAt` column, so it reports `endedAt ?? createdAt`. */
  readonly updatedAt: Date;
  readonly endedAt: Date | null;
  /** The folded definition this run belongs to (`workflow_definition.id`). */
  readonly definitionId: string;
  readonly principalId: string | null;
  readonly kernelId: string | null;
  readonly sidecarId: string | null;
  /** Why the Hub failed the deployment when it lost its capacity. */
  readonly failureCode: string | null;
  readonly failureMessage: string | null;
}

/**
 * Shape a run row, its already-resolved routing address, and the active key
 * of its run principal into the run record. Callers decide whether the run
 * resolves at all -- only a top-level run (`isTopLevelRun`) does -- and pass
 * the address they have narrowed; this only maps the columns, including the
 * run's `endedAt ?? createdAt` stand-in for the absent `updatedAt`.
 */
export function runRowToRoutableRecord(
  run: {
    id: string;
    tenantId: string;
    status: string;
    createdAt: Date;
    endedAt: Date | null;
    definitionId: string;
    principalId: string | null;
    kernelId: string | null;
    sidecarId: string | null;
    failureCode: string | null;
    failureMessage: string | null;
    infrastructureFailedAt: Date | null;
  },
  address: string,
  publicKey: string | null,
): RoutableRecord {
  // A failure the Hub decided waits on history still being reconciled, and is
  // dropped if that history ends the run first, so only a failed run whose
  // failure is no longer waiting reports it.
  const reportsFailure =
    run.status === "failed" && run.infrastructureFailedAt === null;
  return {
    id: run.id,
    tenantId: run.tenantId,
    address,
    publicKey,
    status: run.status,
    createdAt: run.createdAt,
    updatedAt: run.endedAt ?? run.createdAt,
    endedAt: run.endedAt,
    definitionId: run.definitionId,
    principalId: run.principalId,
    kernelId: run.kernelId,
    sidecarId: run.sidecarId,
    failureCode: reportsFailure ? run.failureCode : null,
    failureMessage: reportsFailure ? run.failureMessage : null,
  };
}

/**
 * A run is a top-level run -- the addressable head of a deployment -- when it
 * owns a routing address AND self-anchors (`anchorRunId === id`). A lazy child
 * park row anchors on its parent (`anchorRunId !== id`) and carries no address;
 * either condition excludes it. This is the single predicate the run read
 * surface classifies on, so the resolver and the run list cannot drift.
 */
export function isTopLevelRun(row: {
  id: string;
  address: string | null;
  anchorRunId: string | null;
}): boolean {
  return row.address !== null && row.anchorRunId === row.id;
}

/**
 * Resolve a run id to its record. A run resolves only when it is a top-level
 * run (`isTopLevelRun`): it owns a routing address and self-anchors. A child
 * park row (address-null, anchored on its parent) is not served here.
 */
export async function findRoutableById(
  db: DB["db"],
  id: string,
  tenantId: string,
): Promise<RoutableRecord | undefined> {
  const runRow = await db
    .select({
      id: workflowRun.id,
      tenantId: workflowRun.tenantId,
      address: workflowRun.address,
      anchorRunId: workflowRun.anchorRunId,
      publicKey: runPrincipalActiveKeySql(workflowRun.tenantId, workflowRun.id),
      status: workflowRun.status,
      createdAt: workflowRun.createdAt,
      endedAt: workflowRun.endedAt,
      principalId: workflowRun.principalId,
      kernelId: workflowRun.kernelId,
      sidecarId: workflowRun.sidecarId,
      definitionId: workflowRun.definitionId,
      failureCode: workflowRun.failureCode,
      failureMessage: workflowRun.failureMessage,
      infrastructureFailedAt: workflowRun.infrastructureFailedAt,
    })
    .from(workflowRun)
    .where(and(eq(workflowRun.id, id), eq(workflowRun.tenantId, tenantId)))
    .limit(1)
    .then((rows) => rows[0]);

  // The `address === null` arm is redundant with `isTopLevelRun` (which already
  // requires a non-null address) but narrows `address` from `string | null` to
  // `string` for `runRowToRoutableRecord`, which `isTopLevelRun`'s boolean
  // return cannot do.
  if (
    runRow === undefined ||
    !isTopLevelRun(runRow) ||
    runRow.address === null ||
    runRow.definitionId === null
  ) {
    return undefined;
  }
  return runRowToRoutableRecord(
    { ...runRow, definitionId: runRow.definitionId },
    runRow.address,
    runRow.publicKey,
  );
}
