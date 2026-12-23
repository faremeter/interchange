import {
  and,
  asc,
  desc,
  eq,
  gt,
  inArray,
  isNotNull,
  isNull,
  lte,
  notInArray,
  or,
  sql,
  type SQL,
} from "drizzle-orm";
import type { AnyPgColumn } from "drizzle-orm/pg-core";

import {
  deactivateRunPrincipals,
  expireApprovals,
  expireDeploymentApprovals,
  createSidecarAllocationStore,
  WORKFLOW_HISTORY_WAIT_MS,
  workflowHistoryDrain,
  createWorkflowPendingProjectionStore,
  createWorkflowRunStore,
  createWorkflowRunDispatchStore,
  parseWorkflowRunLifecyclePolicy,
  parseWorkflowRunRow,
  reopenApprovals,
  runPrincipalHasActiveKey,
  workflowCapacityReleaseAt,
  SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE,
  SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
  type DB,
  type DBExecutor,
  type BeginSidecarReleaseArgs,
  type SidecarAllocation,
} from "@intx/db";
import {
  approval,
  liveWorkflowRunStatuses,
  isLiveWorkflowRunStatus,
  sidecarAllocation,
  workflowPendingProjection,
  workflowRun,
  type StoredWorkflowStandbyState,
} from "@intx/db/schema";
import { getLogger } from "@intx/log";
import {
  isSidecarAllocationDispatchable,
  lifecycleDurationMs,
} from "@intx/types";
import { classifyTerminalEvent } from "@intx/workflow/state-machine";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";

import type { WorkflowHistoryReceiveTracker } from "./workflow-history-receives";
import type { SidecarEventMap } from "./ws/sidecar-events";
import type { RepoId } from "./repo-store";
import type {
  WorkflowRunEvent,
  WorkflowRunReader,
} from "./workflow-run-reader";
import {
  WorkflowControlNotConnectedError,
  WorkflowControlNotIdleError,
  WorkflowControlHistoryPendingError,
  WorkflowControlInitializingError,
  WorkflowControlRejectedError,
  WorkflowControlTimeoutError,
  WorkflowControlUnconfirmedError,
  WorkflowControlUnreachableError,
} from "./ws/sidecar-errors";
import {
  type AllocatedSidecarTarget,
  type SidecarAllocationRouter,
} from "./ws/sidecar-contracts";
import { latestApprovalWaits } from "./workflow-run-kind";
import { WORKFLOW_RUN_REF } from "./workflow-run-layout";
import type { WorkflowDispatchProjection } from "./workflow-dispatch-projection";
import { projectTerminalRun } from "./workflow-run-terminal-projection";
import {
  createAnchorRunSweep,
  type AnchorRunSweepQueries,
} from "./anchor-run-sweep";

const logger = getLogger(["hub", "workflow-lifecycle"]);
const SWEEP_INTERVAL_MS = 1_000;
// A receive clears its own pending projection within one pack transfer. The
// sweep leaves younger rows to it so healthy deployments cost no Git reads.
const PENDING_PROJECTION_GRACE_MS = 30_000;
// A moving tip is reread a few times; after that the next pass retries, so a
// deployment that pushes constantly cannot hold a caller here.
const MAX_RECOVERY_ATTEMPTS = 3;
const RECOVERY_BACKOFF_MIN_MS = 5_000;
const RECOVERY_BACKOFF_MAX_MS = 5 * 60_000;
const CANCEL_CONTROL_TIMEOUT_MS = 5_000;
const STOP_CONTROL_TIMEOUT_MS = 10_000;
// A standby request is answered once every run waits, however long that takes,
// so this bounds a wake and the Hub's handling of an answer.
const STANDBY_CONTROL_TIMEOUT_MS = 60_000;
// A command that did not settle goes out again after this long, doubling up
// to the maximum. A retry whose request ended some other way, or the idle
// schedule of a run no longer connected here, is forgotten once it is long
// past due.
const STANDBY_RETRY_MIN_MS = 1_000;
const STANDBY_RETRY_MAX_MS = 30_000;
const STANDBY_RETRY_FORGET_MS = 60 * 60_000;
// A standby report the Hub could not record is retried for this long, holding
// back its allocation's later reports and answers, before the sidecar's next
// hello is left to correct it.
const REPORT_RETRY_MIN_MS = 5_000;
const REPORT_RETRY_MAX_MS = 60_000;
const REPORT_RETRY_GIVE_UP_MS = 5 * 60_000;
const MAX_CONCURRENT_RETAINS_PER_SIDECAR = 8;
const MAX_CONCURRENT_IDLE_STANDBYS_PER_SIDECAR = 8;
// Unexpected refusals, and idle checks that got no answer, within the expiry
// window (such as a sidecar unable to record standby on disk, or one too old
// to know the command) before automatic standby stops for that allocation
// generation.
const MAX_IDLE_STANDBY_REFUSALS = 3;
// Multiplier on `standbyAfter` after which prior refusals expire (16x, i.e.
// four times the longest 4x backoff wait).
const IDLE_STANDBY_REFUSAL_WINDOW_MULTIPLIER = 16;
const STOP_FAILED_RELEASE = {
  failureCode: "workflow_stop_failed",
  failureMessage: "Workflow stop could not be confirmed; reclaiming capacity",
};
const REPORTED_RUNNING_REASON =
  "The sidecar reported the workflow child running";
const CANCELLED_STANDBY_REASON = "The deployment is being cancelled";
const IDLE_STANDBY_REASON =
  "Every run of the deployment waited on input from outside long enough for the Hub to put it in standby";
const IDLE_STANDBY_ENTERING_REASON =
  "Every run of the deployment waited on input from outside long enough, so the Hub is putting it in standby";

type Run = ReturnType<typeof parseWorkflowRunRow>;
type Allocation = typeof sidecarAllocation.$inferSelect;
type ReleaseResult =
  | "pending"
  | "released"
  | "live"
  | "history_pending"
  | "not_found"
  | "cleanup_exhausted"
  | "cleanup_disconnected"
  | "cleanup_failed";
type ReleaseStoppedCleanupResult =
  | "released"
  | "not_found"
  | "not_stopped"
  | "generation_mismatch";
// `request` is an explicit caller waiting on the answer, so it reads Git even
// while the sweep is backing off; `stop` and `sweep` respect the backoff, and
// only `sweep` leaves young rows to the receive that wrote them.
type RecoveryTrigger = "request" | "stop" | "sweep";
type StandbyAction =
  | "standby"
  | "pause"
  | "idle-check"
  | "idle-standby"
  | "wake";

// The state each command the Hub sends carries out, and what the Hub calls it.
const STANDBY_COMMANDS = {
  standby: { pending: "entering", phrase: "put the deployment in standby" },
  pause: { pending: "pausing", phrase: "pause the deployment" },
  "idle-standby": {
    pending: "confirming",
    phrase: "put the deployment in standby for the policy's standbyAfter",
  },
  wake: { pending: "waking", phrase: "wake the deployment" },
} as const satisfies Record<
  Exclude<StandbyAction, "idle-check">,
  { pending: StoredWorkflowStandbyState; phrase: string }
>;

// The command that carries out a pending standby state.
function standbyActionFor(
  state: StoredWorkflowStandbyState | null,
): Exclude<StandbyAction, "idle-check"> | null {
  return state === "entering"
    ? "standby"
    : state === "pausing"
      ? "pause"
      : state === "waking"
        ? "wake"
        : state === "confirming"
          ? "idle-standby"
          : null;
}

// Why a paused deployment's allocation is unlinked from its sidecar, and why
// a wake places it again.
const PAUSE_UNLINK = {
  reasonCode: "workflow_paused",
  reasonMessage:
    "The deployment was paused with its capacity released, so its copy is removed until a wake places it again",
};
const WAKE_PLACEMENT = {
  reasonCode: "workflow_wake_requested",
  reasonMessage:
    "The paused deployment was woken and is being placed through its provisioner chooser",
};

export type WorkflowLifecycleServiceDeps = {
  db: DB["db"];
  retentionRouter: Pick<
    SidecarAllocationRouter,
    | "retainAllocation"
    | "stopTerminalAllocation"
    | "getAllocationRetention"
    | "getRetentionCandidates"
    | "holdsAllocatedBinding"
    | "fenceAllocation"
    | "retireAllocation"
  >;
  runReader: WorkflowRunReader;
  historyReceives: WorkflowHistoryReceiveTracker;
  /**
   * Settles a deployment's dispatches from its accepted history, and never
   * throws. A receive cut short after its ref moved keeps its pending row,
   * so recovery runs this before it claims the row.
   */
  dispatchProjection: Pick<WorkflowDispatchProjection, "recover">;
  now?: () => Date;
  cancelGraceMs?: number;
  unreachableStopGraceMs?: number;
  /**
   * How long a sidecar must be gone from this Hub before an operator cancel
   * releases its capacity without the worker's answer.
   */
  operatorCancelReconnectGraceMs?: number;
  sendControl?: SidecarAllocationRouter["sendWorkflowControl"];
  standbyRouter: Pick<
    SidecarAllocationRouter,
    | "putAllocationInStandby"
    | "putAllocationInStandbyIfIdle"
    | "checkAllocationIdle"
    | "wakeAllocation"
    | "getIdleStandbyCandidates"
    | "holdsAllocatedBinding"
  >;
  /**
   * Called after each standby, wake, idle check or automatic standby command
   * ends, answered or not.
   */
  onStandbyCommandSettled?: (runId: string) => void;
};

export function createWorkflowLifecycleService({
  db,
  retentionRouter,
  runReader,
  historyReceives,
  dispatchProjection,
  now = () => new Date(),
  cancelGraceMs = 30_000,
  unreachableStopGraceMs = 60_000,
  operatorCancelReconnectGraceMs = 15_000,
  sendControl,
  standbyRouter,
  onStandbyCommandSettled,
}: WorkflowLifecycleServiceDeps) {
  if (cancelGraceMs < 0 || !Number.isFinite(cancelGraceMs))
    throw new Error("Cancellation grace must be finite and non-negative");
  if (unreachableStopGraceMs < 0 || !Number.isFinite(unreachableStopGraceMs))
    throw new Error("Unreachable stop grace must be finite and non-negative");
  if (
    operatorCancelReconnectGraceMs < 0 ||
    !Number.isFinite(operatorCancelReconnectGraceMs)
  )
    throw new Error(
      "Operator cancel reconnect grace must be finite and non-negative",
    );
  // Connections are rebuilt after a restart, so an unreachable worker gets the
  // full grace from this service's start before its capacity is reclaimed.
  const startedAt = now().getTime();
  const allocations = createSidecarAllocationStore(db);
  const dispatches = createWorkflowRunDispatchStore(db);
  const runs = createWorkflowRunStore(db);
  const pendingProjections = createWorkflowPendingProjectionStore(db);
  const recoveryBackoff = new Map<
    string,
    { failures: number; nextAt: number; pendingIds: readonly string[] }
  >();
  const retentionBackoff = new Map<
    string,
    {
      generation: number;
      failures: number;
      nextAt: number;
    }
  >();
  const retentionsInFlight = new Set<string>();
  // By run: when the sweep next repeats a command that did not settle, and for
  // a request why it got no answer. Kept off the run's row, so it cannot
  // outlast the request.
  const standbyRetries = new Map<
    string,
    {
      action: StandbyAction;
      failures: number;
      nextAt: number;
      note: string | null;
    }
  >();
  // The command each run has outstanding, so a sweep does not repeat one the
  // sidecar is still answering.
  const standbyCommands = new Map<string, StandbyCommand>();
  // Per-run schedule and refusal tracking for automatic standby
  // (`standbyAfter`), scoped to an allocation generation on this Hub.
  type IdleStandbyState =
    | {
        readonly kind: "scheduled";
        readonly generation: number;
        readonly standbyAfterMs: number;
        readonly nextAt: number;
        readonly refusals: number;
        readonly lastRefusalAt: number | null;
        readonly missingSince: number | null;
      }
    | {
        readonly kind: "stopped";
        readonly generation: number;
        readonly missingSince: number | null;
      };
  const idleStandbyStates = new Map<string, IdleStandbyState>();
  const idleStandbysPerSidecar = new Map<string, number>();

  function hasIdleStandbyRoom(sidecarId: string): boolean {
    return (
      (idleStandbysPerSidecar.get(sidecarId) ?? 0) <
      MAX_CONCURRENT_IDLE_STANDBYS_PER_SIDECAR
    );
  }

  function reserveIdleStandbySlot(sidecarId: string): (() => void) | null {
    const current = idleStandbysPerSidecar.get(sidecarId) ?? 0;
    if (current >= MAX_CONCURRENT_IDLE_STANDBYS_PER_SIDECAR) return null;
    idleStandbysPerSidecar.set(sidecarId, current + 1);
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const count = idleStandbysPerSidecar.get(sidecarId);
      if (count === undefined || count <= 1) {
        idleStandbysPerSidecar.delete(sidecarId);
      } else {
        idleStandbysPerSidecar.set(sidecarId, count - 1);
      }
    };
  }

  function standbyAfterMsOf(rawPolicy: unknown): number | undefined {
    const policy = parseWorkflowRunLifecyclePolicy(rawPolicy);
    return policy?.standbyAfter === undefined
      ? undefined
      : lifecycleDurationMs(policy.standbyAfter);
  }

  // Drop prior refusals once 16 * `standbyAfter` has elapsed since the last
  // refusal, so unrelated transient hiccups on a long-lived deployment do not
  // accumulate and disable automatic standby, while a persistently failing
  // sidecar still trips the limit even with busy checks in between.
  function activeIdleRefusals(
    state: IdleStandbyState | undefined,
    generation: number,
    standbyAfterMs: number,
    at: number,
  ): { refusals: number; lastRefusalAt: number | null } {
    if (
      state === undefined ||
      state.generation !== generation ||
      state.kind !== "scheduled" ||
      state.refusals === 0 ||
      state.lastRefusalAt === null
    ) {
      return { refusals: 0, lastRefusalAt: null };
    }
    const windowMs = standbyAfterMs * IDLE_STANDBY_REFUSAL_WINDOW_MULTIPLIER;
    if (at - state.lastRefusalAt > windowMs) {
      return { refusals: 0, lastRefusalAt: null };
    }
    return { refusals: state.refusals, lastRefusalAt: state.lastRefusalAt };
  }

  function resetIdleStandbyWait(
    runId: string,
    generation: number,
    standbyAfterMs: number,
  ): void {
    const baseAt = now().getTime();
    const existing = idleStandbyStates.get(runId);
    const prior = existing?.generation === generation ? existing : undefined;
    if (prior?.kind === "stopped") return;
    const { refusals, lastRefusalAt } = activeIdleRefusals(
      prior,
      generation,
      standbyAfterMs,
      baseAt,
    );
    idleStandbyStates.set(runId, {
      kind: "scheduled",
      generation,
      standbyAfterMs,
      nextAt: baseAt + standbyAfterMs,
      refusals,
      lastRefusalAt,
      missingSince: null,
    });
  }

  // The last turn taken for each allocation generation's reports and answers.
  const observationTails = new Map<string, Promise<void>>();
  // The last standby drive queued for each run.
  const standbyDrives = new Map<string, Promise<void>>();
  // Standby reports whose write failed, by allocation generation. Each keeps
  // its turn until the sweep records it or gives up.
  const failedReports = new Map<
    string,
    {
      report: SidecarEventMap["deployment.standby"];
      firstFailedAt: number;
      failures: number;
      nextAt: number;
      done: () => void;
    }
  >();

  // Reports and answers from a generation's sidecar are recorded in the order
  // the Hub received them, so an earlier one never overwrites a later one. A
  // turn is taken when its report or answer arrives.
  function takeObservationTurn(target: AllocatedSidecarTarget): {
    ready: Promise<void>;
    done: () => void;
  } {
    const key = `${target.allocationId}:${String(target.generation)}`;
    const previous = observationTails.get(key) ?? Promise.resolve();
    const turn = Promise.withResolvers<undefined>();
    const tail = previous.then(() => turn.promise);
    observationTails.set(key, tail);
    return {
      ready: previous,
      done: () => {
        turn.resolve(undefined);
        void tail.then(() => {
          if (observationTails.get(key) === tail) observationTails.delete(key);
        });
      },
    };
  }
  const retentionsPerSidecar = new Map<string, number>();

  function hasRetentionRoom(sidecarId: string): boolean {
    return (
      (retentionsPerSidecar.get(sidecarId) ?? 0) <
      MAX_CONCURRENT_RETAINS_PER_SIDECAR
    );
  }

  async function withRun<T>(
    tenantId: string,
    runId: string,
    action: (
      tx: DBExecutor,
      run: Run,
      allocation: Allocation | undefined,
      release: (
        args: BeginSidecarReleaseArgs,
      ) => Promise<SidecarAllocation | null>,
    ) => Promise<T>,
  ) {
    const releases: SidecarAllocation[] = [];
    const result = await db.transaction(async (tx) => {
      // Match pack ingestion's lock order: allocation row first.
      const [allocation] = await tx
        .select()
        .from(sidecarAllocation)
        .where(
          and(
            eq(sidecarAllocation.anchorRunId, runId),
            eq(sidecarAllocation.tenantId, tenantId),
          ),
        )
        .for("update");
      const [row] = await tx
        .select()
        .from(workflowRun)
        .where(
          and(
            eq(workflowRun.id, runId),
            eq(workflowRun.tenantId, tenantId),
            eq(workflowRun.anchorRunId, runId),
          ),
        )
        .for("update");
      if (row === undefined) return null;
      return action(tx, parseWorkflowRunRow(row), allocation, async (args) => {
        const released = await allocations.beginRelease(args, tx);
        if (released !== null) releases.push(released);
        return released;
      });
    });
    for (const released of releases)
      retentionRouter.fenceAllocation(released.id, released.generation, {
        ...(released.sidecarId === undefined
          ? {}
          : { cleanup: { sidecarId: released.sidecarId } }),
      });
    return result;
  }

  // The approvals of the deployment's live runs whose row disagrees with the
  // last word accepted history has on them, each with that word. `latest`
  // holds the last event of every run not settled yet; a run that ended is
  // left to its terminal event, which expires its approvals. This reads the
  // whole log of each run it covers.
  async function readApprovalWaits(
    anchorRunId: string,
    repoId: RepoId,
    latest: ReadonlyMap<string, WorkflowRunEvent | null>,
  ): Promise<{ correlationId: string; waiting: boolean }[]> {
    const rows = await db
      .select({
        runId: approval.runId,
        correlationId: approval.correlationId,
        status: approval.status,
      })
      .from(approval)
      .where(
        and(
          eq(approval.anchorRunId, anchorRunId),
          inArray(approval.status, ["pending", "expired"]),
        ),
      );
    const waits: { correlationId: string; waiting: boolean }[] = [];
    for (const id of new Set(rows.map((row) => row.runId))) {
      const last = latest.get(id);
      if (last == null || classifyTerminalEvent(last.type).terminal) continue;
      const words = latestApprovalWaits(
        await runReader.readRunEvents(repoId, WORKFLOW_RUN_REF, id),
      );
      for (const { runId, correlationId, status } of rows) {
        const waiting = words.get(correlationId);
        if (runId !== id || waiting === undefined) continue;
        if (waiting === (status === "pending")) continue;
        waits.push({ correlationId, waiting });
      }
    }
    return waits;
  }

  // Project accepted history for the deployment and claim the pending rows
  // that history covers. Returns false when Git moved after the read, so the
  // read may have missed a receive and nothing was claimed.
  async function reconcileFromGit(
    tenantId: string,
    runId: string,
    anchor: { address: string | null; definitionId: string; createdAt: Date },
    claimable: readonly { id: string; historyRequired: boolean }[],
  ): Promise<boolean> {
    const settled = await db
      .select({ id: workflowRun.id })
      .from(workflowRun)
      .where(
        and(
          eq(workflowRun.anchorRunId, runId),
          notInArray(workflowRun.status, [...liveWorkflowRunStatuses]),
        ),
      );
    const settledIds = new Set(settled.map((row) => row.id));
    const repoId =
      anchor.address === null
        ? null
        : workflowRunRepoIdForAddress(anchor.address);
    // Settled rows are final, so only live runs and runs without a row can
    // still be missing an accepted outcome.
    const history: Awaited<
      ReturnType<WorkflowRunReader["readLatestRunEvents"]>
    > =
      repoId === null
        ? { tip: null, events: new Map() }
        : await runReader.readLatestRunEvents(
            repoId,
            WORKFLOW_RUN_REF,
            (id) => !settledIds.has(id),
          );
    // A receive writes the ref last and nothing removes refs, so a repository
    // without one never advanced, while a missing repository means accepted
    // history is unavailable, not empty.
    if (
      history.tip === null &&
      claimable.some((row) => row.historyRequired) &&
      (repoId === null || !(await runReader.hasRepository(repoId)))
    )
      throw new Error("Accepted workflow history is missing from the Hub");
    // Read at the ref, not at `history.tip`: a tip that moved in between
    // fails the recheck below, so these are used only when both reads saw
    // one tip.
    const approvalWaits =
      repoId === null
        ? []
        : await readApprovalWaits(runId, repoId, history.events);
    // Only the allocation row is locked: pack ingestion moves Git only
    // while it holds this row, so an unchanged tip under it proves the read
    // covered every claimed receive. A pack settles approvals under this row
    // and every end of a run takes it, so neither runs beside the writes
    // below.
    return db.transaction(async (tx) => {
      await tx
        .select({ id: sidecarAllocation.id })
        .from(sidecarAllocation)
        .where(eq(sidecarAllocation.anchorRunId, runId))
        .for("update");
      if (
        repoId !== null &&
        (await runReader.resolveRefTip(repoId, WORKFLOW_RUN_REF)) !==
          history.tip
      )
        return false;
      const ofWord = (waiting: boolean): string[] =>
        approvalWaits
          .filter((wait) => wait.waiting === waiting)
          .map((wait) => wait.correlationId);
      await expireApprovals(tx, ofWord(false), now());
      await reopenApprovals(tx, runId, ofWord(true), now());
      for (const [id, event] of history.events) {
        if (event === null) continue;
        const terminal = classifyTerminalEvent(event.type);
        if (!terminal.terminal) continue;
        const outcome = await projectTerminalRun(tx, runs, {
          anchor: {
            id: runId,
            tenantId,
            definitionId: anchor.definitionId,
            createdAt: anchor.createdAt,
          },
          runId: id,
          status: terminal.status,
          terminalEvent: event.body,
          now: now(),
        });
        if (outcome === "foreign")
          logger.error`Ignoring terminal event for run ${id}: it does not belong to deployment ${runId}`;
      }
      await pendingProjections.claim(
        runId,
        claimable.map((row) => row.id),
        tx,
      );
      return true;
    });
  }

  // Reconcile a deployment whose run rows may disagree with accepted Git
  // history. Failures back off per deployment; callers act on whatever the
  // database records, and a forced stop waits while rows remain.
  async function recoverHistory(
    tenantId: string,
    runId: string,
    trigger: RecoveryTrigger,
  ): Promise<void> {
    // Keyed by tenant too, so a request naming another tenant's run cannot
    // reset that run's backoff.
    const backoffKey = JSON.stringify([tenantId, runId]);
    const backoff = recoveryBackoff.get(backoffKey);
    if (
      trigger !== "request" &&
      backoff !== undefined &&
      now().getTime() < backoff.nextAt
    )
      return;
    const grace = trigger === "sweep" ? PENDING_PROJECTION_GRACE_MS : 0;
    let attempted: readonly string[] = [];
    try {
      for (let attempt = 0; attempt < MAX_RECOVERY_ATTEMPTS; attempt += 1) {
        const listed = await pendingProjections.list(runId);
        // Only receives whose Git transaction has ended can be claimed; one
        // still running may advance Git after the read.
        const claimable = listed.filter(
          (row) => !historyReceives.isInFlight(row.id),
        );
        const cutoff = now().getTime() - grace;
        if (!claimable.some((row) => row.createdAt.getTime() <= cutoff)) {
          recoveryBackoff.delete(backoffKey);
          return;
        }
        attempted = claimable.map((row) => row.id);
        const anchor = await db.query.workflowRun.findFirst({
          where: and(
            eq(workflowRun.id, runId),
            eq(workflowRun.tenantId, tenantId),
            eq(workflowRun.anchorRunId, runId),
          ),
          columns: { address: true, definitionId: true, createdAt: true },
        });
        if (anchor === undefined) {
          recoveryBackoff.delete(backoffKey);
          return;
        }
        await dispatchProjection.recover(runId);
        const claimed = await reconcileFromGit(
          tenantId,
          runId,
          anchor,
          claimable,
        );
        if (claimed) {
          if (backoff !== undefined)
            logger.info`Reconciled accepted history for ${runId}`;
          recoveryBackoff.delete(backoffKey);
          return;
        }
      }
    } catch (error) {
      // Failures are consecutive only while history that already failed is
      // still pending; once a receive settles it, the next failure starts over.
      const failures =
        backoff !== undefined &&
        (attempted.length === 0 ||
          attempted.some((id) => backoff.pendingIds.includes(id)))
          ? backoff.failures + 1
          : 1;
      const delay = Math.min(
        RECOVERY_BACKOFF_MAX_MS,
        RECOVERY_BACKOFF_MIN_MS * 2 ** (failures - 1),
      );
      recoveryBackoff.set(backoffKey, {
        failures,
        nextAt: now().getTime() + delay,
        pendingIds:
          attempted.length === 0 ? (backoff?.pendingIds ?? []) : attempted,
      });
      const message = error instanceof Error ? error.message : String(error);
      if (failures === 1)
        logger.warn`Cannot reconcile accepted history for ${runId}; its outcomes are recorded once it can: ${message}`;
      else if (
        delay === RECOVERY_BACKOFF_MAX_MS &&
        RECOVERY_BACKOFF_MIN_MS * 2 ** (failures - 2) < RECOVERY_BACKOFF_MAX_MS
      )
        logger.error`Accepted history for ${runId} is still unreconciled after ${failures} attempts; run statuses may be stale and a forced stop stays unrecorded: ${message}`;
    }
  }

  async function getStatus(tenantId: string, runId: string) {
    const row = await db.query.workflowRun.findFirst({
      where: and(
        eq(workflowRun.id, runId),
        eq(workflowRun.tenantId, tenantId),
        eq(workflowRun.anchorRunId, runId),
      ),
    });
    if (row === undefined) return null;
    const run = parseWorkflowRunRow(row);
    const allocation = await allocations.findByAnchorRunId(runId);
    return {
      runId,
      status: run.status,
      policy: run.lifecyclePolicy ?? {},
      expiresAt: run.expiresAt?.toISOString() ?? null,
      cancellationRequestedAt:
        run.cancellationRequestedAt?.toISOString() ?? null,
      cancellationDeadline: run.cancellationDeadline?.toISOString() ?? null,
      cancellationReason: run.cancellationReason ?? null,
      capacityReleaseAt: run.capacityReleaseAt?.toISOString() ?? null,
      standby: isLiveWorkflowRunStatus(run.status)
        ? {
            state:
              run.standbyState === "confirming"
                ? ("entering" as const)
                : (run.standbyState ?? ("awake" as const)),
            changedAt: run.standbyStateAt?.toISOString() ?? null,
            wakeAt:
              run.standbyState === "standby" || run.standbyState === "paused"
                ? (run.standbyWakeAt?.toISOString() ?? null)
                : null,
            // The reason the last change left is not why the deployment
            // enters standby now. It stays on the row, so a refused standby
            // leaves it as it was, on any Hub.
            reason:
              standbyRetryNote(run) ??
              (run.standbyState === "confirming"
                ? IDLE_STANDBY_ENTERING_REASON
                : run.standbyReason),
          }
        : null,
      allocation:
        allocation === null
          ? null
          : {
              id: allocation.id,
              generation: allocation.generation,
              status: allocation.status,
              failureCode: allocation.failureCode ?? null,
              failureMessage: allocation.failureMessage ?? null,
            },
    };
  }

  async function releaseCapacity(
    tenantId: string,
    runId: string,
  ): Promise<ReleaseResult> {
    await recoverHistory(tenantId, runId, "request");
    const result = await withRun(
      tenantId,
      runId,
      async (tx, run, allocation): Promise<ReleaseResult> => {
        // Report the cleanup outcome before pending history can mask it.
        // Disconnect timeouts resume on reconnect. Unregistering or revoking a
        // registered sidecar also resumes exhausted retries and preparation
        // timeouts; other failures need an operator.
        if (allocation?.status === "destroy_failed") {
          if (
            allocation.failureCode ===
            SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE
          )
            return "cleanup_disconnected";
          return allocation.failureCode ===
            SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE
            ? "cleanup_exhausted"
            : "cleanup_failed";
        }
        // A pending projection may hold the anchor's or a child's accepted
        // terminal outcome, even when the anchor row is already terminal.
        if (await pendingProjections.hasAny(runId, tx))
          return "history_pending";
        if (isLiveWorkflowRunStatus(run.status)) return "live";
        if (
          allocation === undefined ||
          allocation.status === "released" ||
          allocation.status === "failed"
        )
          return "released";
        const requestedAt = now();
        if (
          run.capacityReleaseAt === null ||
          run.capacityReleaseAt > requestedAt
        ) {
          await tx
            .update(workflowRun)
            .set({ capacityReleaseAt: requestedAt })
            .where(eq(workflowRun.id, runId));
        }
        return "pending";
      },
    );
    return result ?? "not_found";
  }

  async function releaseStoppedCleanup(
    tenantId: string,
    runId: string,
    generation: number,
    releasedBy: string,
  ): Promise<ReleaseStoppedCleanupResult> {
    const result = await allocations.releaseStoppedCleanup({
      tenantId,
      anchorRunId: runId,
      generation,
      releasedBy,
      now: now(),
    });
    if (result.kind === "released")
      retentionRouter.retireAllocation({
        allocationId: result.allocation.id,
        generation: result.allocation.generation,
      });
    return result.kind === "already_released" ? "released" : result.kind;
  }

  async function beginCancellation(
    tx: DBExecutor,
    run: Run,
    reason: string,
    origin: "operator" | "expiry",
  ): Promise<Run> {
    const at = now();
    if (run.cancellationRequestedAt !== null) {
      // The first request keeps its deadline and reason. A later operator
      // request still records that an operator asked.
      if (origin !== "operator" || run.operatorCancellationRequestedAt !== null)
        return run;
      await tx
        .update(workflowRun)
        .set({ operatorCancellationRequestedAt: at })
        .where(eq(workflowRun.id, run.id));
      return { ...run, operatorCancellationRequestedAt: at };
    }
    const deadline = new Date(at.getTime() + cancelGraceMs);
    const operatorCancellationRequestedAt = origin === "operator" ? at : null;
    // Cancelling wakes a child in standby and abandons a standby request in
    // progress, so a standby request no longer stands, nor does the reason
    // an earlier one was refused.
    const wake =
      run.standbyState === null
        ? run.standbyReason === null
          ? {}
          : { standbyReason: null }
        : {
            standbyState: null,
            standbyStateAt: at,
            standbyWakeAt: null,
            standbyReason: CANCELLED_STANDBY_REASON,
          };
    await tx
      .update(workflowRun)
      .set({
        cancellationRequestedAt: at,
        cancellationDeadline: deadline,
        cancellationReason: reason,
        operatorCancellationRequestedAt,
        ...wake,
      })
      .where(eq(workflowRun.id, run.id));
    return {
      ...run,
      cancellationRequestedAt: at,
      cancellationDeadline: deadline,
      cancellationReason: reason,
      operatorCancellationRequestedAt,
      ...wake,
    };
  }

  function getRequestedCancellation(run: Run): {
    deadline: Date;
    reason: string;
  } {
    // beginCancellation writes the first request, its deadline, and its
    // reason together.
    if (run.cancellationDeadline === null || run.cancellationReason === null)
      throw new Error(
        `Workflow run ${run.id} has an incomplete cancellation request`,
      );
    return {
      deadline: run.cancellationDeadline,
      reason: run.cancellationReason,
    };
  }

  async function requestCancellation(
    tenantId: string,
    runId: string,
    reason: string,
  ): Promise<"pending" | "terminal" | "not_found"> {
    // Not `withRun`: a pack receive holds the allocation row while it
    // writes the ref, the sweep holds it too, and a request must not wait
    // on either. The anchor lock
    // alone orders this against every `withRun` and admission, which
    // lock the anchor FOR UPDATE, and against the allocation store's
    // capacity failures, which lock it before they check for a request.
    // NO KEY UPDATE, not FOR UPDATE, so a foreign-key check from a child
    // run insert does not block it.
    // History is not recovered here either, because that also locks the
    // allocation row; the sweep recovers it before it acts on the
    // request, and never records `cancelled` over accepted history.
    return db.transaction(async (tx) => {
      const [row] = await tx
        .select()
        .from(workflowRun)
        .where(
          and(
            eq(workflowRun.id, runId),
            eq(workflowRun.tenantId, tenantId),
            eq(workflowRun.anchorRunId, runId),
          ),
        )
        .for("no key update");
      if (row === undefined) return "not_found" as const;
      const run = parseWorkflowRunRow(row);
      if (!isLiveWorkflowRunStatus(run.status)) return "terminal" as const;
      await beginCancellation(tx, run, reason, "operator");
      return "pending" as const;
    });
  }

  // The Hub records the wanted state, and the sweep asks the sidecar for it
  // until the sidecar answers.
  async function requestStandbyState(
    tenantId: string,
    runId: string,
    wanted: "standby" | "paused" | "awake",
    releaseCapacity: boolean,
  ): Promise<
    | "pending"
    | "settled"
    | "terminal"
    | "cancelling"
    | "unallocated"
    | "paused"
    | "resuming"
    | "not_found"
  > {
    // Not `withRun`, as for a cancellation: a pack receive and the sweep hold
    // the allocation row, and a request must not wait on either. The anchor
    // lock orders it against every `withRun`. History is not recovered here
    // either; the sweep recovers it before its own drive.
    const result = await db.transaction(async (tx) => {
      const [row] = await tx
        .select()
        .from(workflowRun)
        .where(
          and(
            eq(workflowRun.id, runId),
            eq(workflowRun.tenantId, tenantId),
            eq(workflowRun.anchorRunId, runId),
          ),
        )
        .for("no key update");
      if (row === undefined) return "not_found" as const;
      const run = parseWorkflowRunRow(row);
      if (!isLiveWorkflowRunStatus(run.status)) return "terminal" as const;
      if (run.cancellationRequestedAt !== null) return "cancelling" as const;
      const [allocation] = await tx
        .select({ status: sidecarAllocation.status })
        .from(sidecarAllocation)
        .where(
          and(
            eq(sidecarAllocation.anchorRunId, runId),
            eq(sidecarAllocation.tenantId, tenantId),
          ),
        );
      // No sidecar could ever carry the request out, nor holds a child in the
      // state asked for.
      if (
        allocation === undefined ||
        !isSidecarAllocationDispatchable(allocation.status)
      )
        return "unallocated" as const;
      // A deployment being placed again has no copy to stop, and a paused one
      // leaves that state only through a wake.
      if (wanted !== "awake" && run.standbyState === "resuming")
        return "resuming" as const;
      if (
        wanted === "standby" &&
        (run.standbyState === "paused" || run.standbyState === "pausing")
      )
        return "paused" as const;
      // A paused deployment whose copy is removed, or being removed, goes back
      // through the provisioner chooser, which the sweep starts. Any other
      // wake is a command to the sidecar, a paused copy's too.
      const placed =
        run.standbyState === "resuming" ||
        (run.standbyState === "paused" && allocation.status !== "allocated");
      const [settled, pending] =
        wanted === "standby"
          ? (["standby", "entering"] as const)
          : wanted === "paused"
            ? (["paused", "pausing"] as const)
            : ([null, placed ? "resuming" : "waking"] as const);
      // A pause under way keeps a release asked of it earlier. Anything else
      // starts without one.
      const release =
        wanted === "paused" &&
        (releaseCapacity ||
          (run.standbyReleaseCapacity &&
            (run.standbyState === "pausing" || run.standbyState === "paused")));
      if (run.standbyState === settled) {
        // A release asked of a paused deployment stays pending until its copy
        // is gone. One that still has it starts its unlink, which the sweep
        // carries out.
        if (!release || allocation.status === "unlinked")
          return "settled" as const;
        if (!run.standbyReleaseCapacity && allocation.status === "allocated")
          await tx
            .update(workflowRun)
            .set({ standbyReleaseCapacity: true })
            .where(eq(workflowRun.id, runId));
        return "pending" as const;
      }
      if (run.standbyState !== pending) {
        // A JS date, since an answer is matched against this value read back,
        // which drops microseconds. A wake that cannot place the deployment
        // leaves it paused, with the timer it still has.
        await tx
          .update(workflowRun)
          .set({
            standbyState: pending,
            standbyStateAt: now(),
            ...(pending === "resuming" ? {} : { standbyWakeAt: null }),
            standbyReason: null,
            standbyReleaseCapacity: release,
          })
          .where(eq(workflowRun.id, runId));
        standbyRetries.delete(runId);
      } else if (release !== run.standbyReleaseCapacity) {
        await tx
          .update(workflowRun)
          .set({ standbyReleaseCapacity: release })
          .where(eq(workflowRun.id, runId));
      }
      return "pending" as const;
    });
    // A standby request in progress answers only once every run waits, and an
    // automatic standby in flight may be stopping the child now, so a request
    // that supersedes a command in flight goes out immediately.
    const inFlightAction = standbyCommands.get(runId)?.action;
    const automatic =
      inFlightAction === "idle-check" || inFlightAction === "idle-standby";
    if (
      result === "pending" &&
      (automatic ||
        (wanted === "awake" &&
          (inFlightAction === "standby" || inFlightAction === "pause")) ||
        (wanted === "paused" && inFlightAction === "standby"))
    ) {
      void driveStandbyState(runId).catch((cause: unknown) => {
        logger.warn`Workflow ${wanted === "awake" ? "wake" : wanted === "paused" ? "pause" : "standby"} for ${runId} waits for the sweep: ${cause instanceof Error ? cause.message : String(cause)}`;
      });
    }
    return result;
  }

  type StandbyCommand =
    | {
        target: AllocatedSidecarTarget;
        runId: string;
        action: "standby" | "pause" | "wake";
        // The request being carried out; an answer applies only while it
        // stands.
        stateAt: Date;
      }
    | {
        target: AllocatedSidecarTarget;
        sidecarId: string;
        runId: string;
        action: "idle-standby";
        minQuietMs: number;
        // The `confirming` state being carried out; settlement matches it so a
        // concurrent wake or explicit standby wins.
        stateAt: Date;
        // Restored when a refusal clears `confirming` back to null, so a
        // standby that did not happen does not move `changedAt`. Kept in
        // memory only: a Hub that finds a row already `confirming` has none.
        previousStateAt?: Date | null;
      }
    | {
        target: AllocatedSidecarTarget;
        sidecarId: string;
        runId: string;
        action: "idle-check";
        minQuietMs: number;
        // When the run's standby state last changed, as read before the check;
        // `confirming` is recorded only while this still stands.
        previousStateAt: Date | null;
      };

  // A command that carries out a recorded standby state; an idle check has
  // none.
  type SentStandbyCommand = Exclude<StandbyCommand, { action: "idle-check" }>;

  // The anchor run an allocation generation serves.
  function anchorOf(target: AllocatedSidecarTarget) {
    return db
      .select({ id: sidecarAllocation.anchorRunId })
      .from(sidecarAllocation)
      .where(
        and(
          eq(sidecarAllocation.id, target.allocationId),
          eq(sidecarAllocation.generation, target.generation),
        ),
      );
  }

  // Records what a generation's sidecar did with that allocation row locked
  // first, as pack ingestion does, so a replacement cannot commit in between;
  // skipped once the generation moved on (or immediately when `skipLocked` is
  // set and another transaction holds the allocation lock).
  async function withReportingGeneration(
    target: AllocatedSidecarTarget,
    write: (tx: DBExecutor, runId: string) => Promise<unknown>,
    opts?: { skipLocked?: boolean },
  ): Promise<void> {
    await db.transaction(async (tx) => {
      const query = tx
        .select({ runId: sidecarAllocation.anchorRunId })
        .from(sidecarAllocation)
        .where(
          and(
            eq(sidecarAllocation.id, target.allocationId),
            eq(sidecarAllocation.generation, target.generation),
          ),
        );
      const [allocation] = await (opts?.skipLocked === true
        ? query.for("update", { skipLocked: true })
        : query.for("update"));
      if (allocation !== undefined) await write(tx, allocation.runId);
    });
  }

  // Unlinks a paused deployment from its sidecar when its pause asked for its
  // capacity to be released, and places it again once a wake asks for that.
  // Pausing left every run at a durable park with its history on the Hub, so
  // the copy holds nothing a restore needs: the reconciler removes it and
  // releases its provider hold, and a wake has the provisioner chooser place
  // the deployment, on the same sidecar or another, where its runs are
  // restored. The first deploy there ends `resuming`.
  async function unlinkOrPlacePausedDeployment(
    tenantId: string,
    runId: string,
  ): Promise<void> {
    // Read before the locks, which a pack receive can hold: every sweep pass
    // comes here, and only a release or a wake needs them.
    const [read] = await db
      .select({
        standbyState: workflowRun.standbyState,
        standbyReleaseCapacity: workflowRun.standbyReleaseCapacity,
      })
      .from(workflowRun)
      .where(
        and(eq(workflowRun.id, runId), eq(workflowRun.tenantId, tenantId)),
      );
    if (
      read === undefined ||
      !(
        (read.standbyState === "paused" && read.standbyReleaseCapacity) ||
        read.standbyState === "resuming"
      )
    )
      return;
    const moved = await withRun(
      tenantId,
      runId,
      async (tx, run, allocation) => {
        if (
          (run.standbyState !== "paused" && run.standbyState !== "resuming") ||
          !isLiveWorkflowRunStatus(run.status) ||
          run.cancellationRequestedAt !== null ||
          allocation === undefined
        )
          return null;
        if (allocation.status === "allocated")
          return allocations.beginUnlink(
            {
              allocationId: allocation.id,
              expectedGeneration: allocation.generation,
              ...PAUSE_UNLINK,
              now: now(),
            },
            tx,
          );
        if (allocation.status === "unlinked" && run.standbyState === "resuming")
          return allocations.beginResume(
            {
              allocationId: allocation.id,
              expectedGeneration: allocation.generation,
              ...WAKE_PLACEMENT,
              now: now(),
            },
            tx,
          );
        return null;
      },
    );
    if (moved === null || moved === undefined) return;
    retentionRouter.fenceAllocation(moved.id, moved.generation, {
      ...(moved.sidecarId === undefined
        ? {}
        : { cleanup: { sidecarId: moved.sidecarId } }),
    });
    logger.info`Paused deployment ${runId}: allocation ${moved.id} ${moved.sidecarId === undefined ? "is placed again for its wake" : "removes its copy"}`;
  }

  // A run's drives decide one at a time, each from a read taken after the one
  // before it sent its command, so a command chosen from an older read never
  // reaches the sidecar after one chosen from a newer read. Answers are
  // awaited outside the queue.
  function driveStandbyState(
    runId: string,
    opts?: { respectRetry?: boolean },
  ): Promise<void> {
    const previous = standbyDrives.get(runId) ?? Promise.resolve();
    const drive = previous.then(() => sendPendingStandbyCommand(runId, opts));
    const tail = drive.catch(() => undefined);
    standbyDrives.set(runId, tail);
    void tail.then(() => {
      if (standbyDrives.get(runId) === tail) standbyDrives.delete(runId);
    });
    return drive;
  }

  function startIdleStandbyCommand(
    command: Extract<StandbyCommand, { action: "idle-standby" }>,
    releaseSlot: () => void,
  ): void {
    const { runId } = command;
    standbyCommands.set(runId, command);
    void sendStandbyCommand(command)
      .finally(releaseSlot)
      .then(() => {
        if (standbyCommands.get(runId) === command)
          standbyCommands.delete(runId);
        onStandbyCommandSettled?.(runId);
      });
  }

  // Sends the command the row asks for: a pending standby or wake request, the
  // `standby-if-idle` of a row in `confirming`, or an idle check when
  // `standbyAfter` is due. It goes out once the Hub can deliver it: the copy
  // is deployed and its sidecar connected. A command waits for its answer or
  // its connection; the sweep sends again after either.
  async function sendPendingStandbyCommand(
    runId: string,
    opts?: { respectRetry?: boolean },
  ) {
    const [row] = await db
      .select({
        run: workflowRun,
        allocationId: sidecarAllocation.id,
        allocationStatus: sidecarAllocation.status,
        generation: sidecarAllocation.generation,
        ensureAcceptedGeneration: sidecarAllocation.ensureAcceptedGeneration,
        initializationLeaseId: sidecarAllocation.initializationLeaseId,
        sidecarId: sidecarAllocation.sidecarId,
      })
      .from(workflowRun)
      .innerJoin(
        sidecarAllocation,
        eq(sidecarAllocation.anchorRunId, workflowRun.id),
      )
      .where(
        and(
          eq(workflowRun.id, runId),
          eq(workflowRun.anchorRunId, runId),
          runPrincipalHasActiveKey(workflowRun.tenantId, workflowRun.id),
        ),
      );
    if (row === undefined) return;
    const run = parseWorkflowRunRow(row.run);
    if (
      !isLiveWorkflowRunStatus(run.status) ||
      run.cancellationRequestedAt !== null ||
      row.allocationStatus !== "allocated" ||
      row.sidecarId === null
    )
      return;
    const target = {
      allocationId: row.allocationId,
      generation: row.generation,
    };
    if (!standbyRouter.holdsAllocatedBinding(target)) return;
    const inFlight = standbyCommands.get(runId);
    // A retry left by another action does not hold back what the row asks for
    // now, such as a wake another Hub recorded over this Hub's automatic
    // standby.
    const wanted: StandbyAction =
      standbyActionFor(run.standbyState) ?? "idle-check";
    if (opts?.respectRetry === true && standbyRetryWaits(runId, wanted)) return;

    if (wanted === "standby" || wanted === "pause" || wanted === "wake") {
      if (run.standbyStateAt === null) return;
      if (
        inFlight?.action === wanted &&
        inFlight.target.generation === row.generation
      )
        return;
      const command: StandbyCommand = {
        target,
        runId,
        action: wanted,
        stateAt: run.standbyStateAt,
      };
      standbyCommands.set(runId, command);
      void sendStandbyCommand(command).then(() => {
        if (standbyCommands.get(runId) === command)
          standbyCommands.delete(runId);
        onStandbyCommandSettled?.(runId);
      });
      return;
    }

    if (run.standbyState === "confirming") {
      if (
        run.standbyStateAt === null ||
        run.lifecyclePolicy?.standbyAfter === undefined
      )
        return;
      if (
        inFlight?.action === "idle-standby" &&
        inFlight.target.generation === row.generation
      )
        return;
      const releaseSlot = reserveIdleStandbySlot(row.sidecarId);
      if (releaseSlot === null) return;
      startIdleStandbyCommand(
        {
          target,
          sidecarId: row.sidecarId,
          runId,
          action: "idle-standby",
          minQuietMs: lifecycleDurationMs(run.lifecyclePolicy.standbyAfter),
          stateAt: run.standbyStateAt,
        },
        releaseSlot,
      );
      return;
    }

    if (
      run.standbyState !== null ||
      run.lifecyclePolicy?.standbyAfter === undefined ||
      row.ensureAcceptedGeneration !== row.generation ||
      row.initializationLeaseId !== null
    )
      return;
    if (inFlight !== undefined) return;
    const standbyAfterMs = lifecycleDurationMs(
      run.lifecyclePolicy.standbyAfter,
    );
    const at = now().getTime();
    const existing = idleStandbyStates.get(runId);
    const state =
      existing !== undefined && existing.generation === row.generation
        ? existing
        : undefined;
    if (state?.kind === "stopped") return;
    if (state === undefined) {
      const floorMs = Math.max(
        run.createdAt.getTime(),
        run.standbyStateAt?.getTime() ?? 0,
      );
      const earliestPossible = floorMs + standbyAfterMs;
      if (earliestPossible > at) {
        idleStandbyStates.set(runId, {
          kind: "scheduled",
          generation: row.generation,
          standbyAfterMs,
          nextAt: earliestPossible,
          refusals: 0,
          lastRefusalAt: null,
          missingSince: null,
        });
        return;
      }
    } else if (at < state.nextAt) {
      return;
    }
    const releaseSlot = reserveIdleStandbySlot(row.sidecarId);
    if (releaseSlot === null) return;
    startIdleCheck(
      {
        target,
        sidecarId: row.sidecarId,
        runId,
        action: "idle-check",
        minQuietMs: standbyAfterMs,
        previousStateAt: run.standbyStateAt,
      },
      releaseSlot,
    );
  }

  // Asks the sidecar whether the deployment is idle before anything is
  // recorded, so a busy deployment's row and public status never change.
  function startIdleCheck(
    command: Extract<StandbyCommand, { action: "idle-check" }>,
    releaseSlot: () => void,
  ): void {
    const { runId } = command;
    standbyCommands.set(runId, command);
    void checkIdleThenStandby(command, releaseSlot)
      .catch((cause: unknown) => {
        logger.error`Automatic standby check for ${runId} failed; the sweep checks again: ${cause instanceof Error ? cause.message : String(cause)}`;
        return false;
      })
      .then((handedOver) => {
        if (!handedOver) {
          releaseSlot();
          if (standbyCommands.get(runId) === command)
            standbyCommands.delete(runId);
        }
        onStandbyCommandSettled?.(runId);
      });
  }

  // Whether the automatic standby an idle answer led to took over the check's
  // slot.
  async function checkIdleThenStandby(
    command: Extract<StandbyCommand, { action: "idle-check" }>,
    releaseSlot: () => void,
  ): Promise<boolean> {
    try {
      await standbyRouter.checkAllocationIdle(
        command.target,
        command.minQuietMs,
        STANDBY_CONTROL_TIMEOUT_MS,
      );
    } catch (error) {
      await handleIdleStandbyError(
        command,
        error,
        error instanceof Error ? error.message : String(error),
      );
      return false;
    }
    // A newer explicit standby or wake already replaced this check.
    if (standbyCommands.get(command.runId) !== command) return false;
    // Persist `confirming` before sending `standby-if-idle` so every Hub,
    // reconnect `hello`, and wake request sees the automatic standby in flight.
    // A locked allocation row is usually a history receive or the sweep, so
    // this skips it instead of waiting.
    const confirmingAt = now();
    const { previousStateAt } = command;
    let recorded = false;
    await withReportingGeneration(
      command.target,
      async (tx, anchorId) => {
        const updated = await tx
          .update(workflowRun)
          .set({
            standbyState: "confirming",
            standbyStateAt: confirmingAt,
            standbyWakeAt: null,
          })
          .where(
            and(
              eq(workflowRun.id, anchorId),
              isNull(workflowRun.standbyState),
              previousStateAt === null
                ? isNull(workflowRun.standbyStateAt)
                : eq(workflowRun.standbyStateAt, previousStateAt),
              inArray(workflowRun.status, [...liveWorkflowRunStatuses]),
              isNull(workflowRun.cancellationRequestedAt),
            ),
          )
          .returning({ id: workflowRun.id });
        recorded = updated.length > 0;
      },
      { skipLocked: true },
    );
    if (standbyCommands.get(command.runId) !== command) return false;
    if (!recorded) {
      // Retried after a growing wait, not on every pass.
      const message =
        "its allocation row is locked, or the deployment changed since the check began";
      logger.info`Automatic standby for ${command.runId} deferred: ${message}`;
      deferStandbyCommand(command, new Error(message), message);
      return false;
    }
    clearStandbyRetry(command);
    startIdleStandbyCommand(
      {
        target: command.target,
        sidecarId: command.sidecarId,
        runId: command.runId,
        action: "idle-standby",
        minQuietMs: command.minQuietMs,
        stateAt: confirmingAt,
        previousStateAt,
      },
      releaseSlot,
    );
    return true;
  }

  async function sendStandbyCommand(
    command: SentStandbyCommand,
  ): Promise<void> {
    let turn: ReturnType<typeof takeObservationTurn> | undefined;
    const onAnswered = (): void => {
      turn ??= takeObservationTurn(command.target);
    };
    try {
      let change: Parameters<typeof settleStandbyCommand>[1];
      try {
        if (command.action === "standby" || command.action === "pause") {
          const { wakeAt } = await standbyRouter.putAllocationInStandby(
            command.target,
            command.action,
            STANDBY_CONTROL_TIMEOUT_MS,
            onAnswered,
          );
          change = {
            standbyState: command.action === "pause" ? "paused" : "standby",
            standbyWakeAt: wakeAt === undefined ? null : new Date(wakeAt),
            // It went as requested, so no earlier reason stands.
            standbyReason: null,
          };
        } else if (command.action === "idle-standby") {
          const { wakeAt } = await standbyRouter.putAllocationInStandbyIfIdle(
            command.target,
            command.minQuietMs,
            STANDBY_CONTROL_TIMEOUT_MS,
            onAnswered,
          );
          change = {
            standbyState: "standby",
            standbyWakeAt: wakeAt === undefined ? null : new Date(wakeAt),
            standbyReason: IDLE_STANDBY_REASON,
          };
        } else {
          await standbyRouter.wakeAllocation(
            command.target,
            STANDBY_CONTROL_TIMEOUT_MS,
            onAnswered,
          );
          change = { standbyState: null };
        }
      } catch (error) {
        await turn?.ready;
        const message = error instanceof Error ? error.message : String(error);
        if (command.action === "idle-standby") {
          await handleIdleStandbyError(command, error, message);
          return;
        }
        // Only the sidecar's refusal ends a request; the sweep repeats one that
        // got no answer. One whose history the Hub does not hold is asked again
        // however long that takes: history that never arrives means the Hub or
        // the sidecar is broken, which giving up on the request cannot fix.
        if (!(error instanceof WorkflowControlRejectedError)) {
          logger.info`Workflow ${command.action} for ${command.runId} deferred: ${message}`;
          deferStandbyCommand(command, error, message);
          return;
        }
        logger.warn`Workflow ${command.action} for ${command.runId} was refused: ${message}`;
        clearStandbyRetry(command);
        await settleStandbyCommand(command, {
          standbyState: null,
          standbyReason: `The sidecar refused to ${STANDBY_COMMANDS[command.action].phrase}: ${message}`,
        }).catch((cause: unknown) => {
          logger.error`Could not record the refused ${command.action} for ${command.runId}: ${cause instanceof Error ? cause.message : String(cause)}`;
        });
        return;
      }
      await turn?.ready;
      await settleStandbyCommand(command, change)
        .then((settled) => {
          clearStandbyRetry(command);
          const at = now().getTime();
          const existing = idleStandbyStates.get(command.runId);
          if (command.action === "idle-standby") {
            // An answer a newer request replaced was not recorded, and has no
            // say in when the Hub checks next.
            if (settled === undefined) return;
            logger.info`Put ${command.runId} in standby after every run waited ${String(command.minQuietMs)} ms`;
            idleStandbyStates.set(command.runId, {
              kind: "scheduled",
              generation: command.target.generation,
              standbyAfterMs: command.minQuietMs,
              nextAt: at + command.minQuietMs,
              refusals: 0,
              lastRefusalAt: null,
              missingSince: null,
            });
          } else if (
            command.action === "standby" &&
            existing !== undefined &&
            existing.generation === command.target.generation
          ) {
            // A recorded explicit standby resets any refusal circuit-breaker.
            if (existing.kind === "stopped") {
              idleStandbyStates.delete(command.runId);
            } else {
              idleStandbyStates.set(command.runId, {
                ...existing,
                refusals: 0,
                lastRefusalAt: null,
                missingSince: null,
              });
            }
          } else if (command.action === "wake") {
            const standbyAfterMs =
              settled?.standbyAfterMs ??
              (existing?.generation === command.target.generation &&
              existing.kind === "scheduled"
                ? existing.standbyAfterMs
                : undefined);
            if (standbyAfterMs !== undefined) {
              resetIdleStandbyWait(
                command.runId,
                command.target.generation,
                standbyAfterMs,
              );
            }
          }
        })
        .catch((cause: unknown) => {
          // The request still stands, so the sweep asks again and records the
          // answer the sidecar gives then.
          logger.error`Could not record the answered ${command.action} for ${command.runId}; the sweep asks again: ${cause instanceof Error ? cause.message : String(cause)}`;
          if (command.action === "idle-standby") {
            deferStandbyCommand(
              command,
              cause,
              cause instanceof Error ? cause.message : String(cause),
            );
          }
        });
    } finally {
      turn?.done();
    }
  }

  async function handleIdleStandbyError(
    command: Extract<StandbyCommand, { action: "idle-check" | "idle-standby" }>,
    error: unknown,
    message: string,
  ): Promise<void> {
    // A newer explicit standby or wake already replaced this command.
    if (standbyCommands.get(command.runId) !== command) return;
    const at = now().getTime();
    const { refusals, lastRefusalAt } = activeIdleRefusals(
      idleStandbyStates.get(command.runId),
      command.target.generation,
      command.minQuietMs,
      at,
    );
    // Only an automatic standby recorded `confirming`; a check recorded
    // nothing.
    const clearConfirming = async (): Promise<void> => {
      if (command.action === "idle-check") return;
      await settleStandbyCommand(command, {
        standbyState: null,
        standbyStateAt:
          command.previousStateAt !== undefined
            ? command.previousStateAt
            : command.stateAt,
      });
    };
    if (error instanceof WorkflowControlNotIdleError) {
      clearStandbyRetry(command);
      try {
        await clearConfirming();
      } catch (cause) {
        const causeMessage =
          cause instanceof Error ? cause.message : String(cause);
        logger.error`Could not clear confirming standby for ${command.runId}; the sweep asks again: ${causeMessage}`;
        deferStandbyCommand(command, cause, causeMessage);
        return;
      }
      // A refusal that reports no quiet time waits the full wait again, even
      // when a moment of sidecar work or a slow answer caused it: the sidecar
      // then does not know how long the child had been quiet.
      const remaining =
        error.quietForMs < command.minQuietMs
          ? command.minQuietMs - error.quietForMs
          : command.minQuietMs;
      idleStandbyStates.set(command.runId, {
        kind: "scheduled",
        generation: command.target.generation,
        standbyAfterMs: command.minQuietMs,
        nextAt: at + remaining,
        refusals,
        lastRefusalAt,
        missingSince: null,
      });
      return;
    }
    // An idle check waits on no work, so a live connection silent on one for
    // the whole control timeout most likely holds a sidecar too old to know
    // the command. A current sidecar backed up that long takes a strike too.
    if (
      error instanceof WorkflowControlRejectedError ||
      (command.action === "idle-check" &&
        error instanceof WorkflowControlTimeoutError)
    ) {
      clearStandbyRetry(command);
      try {
        await clearConfirming();
      } catch (cause) {
        const causeMessage =
          cause instanceof Error ? cause.message : String(cause);
        logger.error`Could not clear refused confirming standby for ${command.runId}; the sweep asks again: ${causeMessage}`;
        deferStandbyCommand(command, cause, causeMessage);
        return;
      }
      const nextRefusals = refusals + 1;
      if (nextRefusals >= MAX_IDLE_STANDBY_REFUSALS) {
        idleStandbyStates.set(command.runId, {
          kind: "stopped",
          generation: command.target.generation,
          missingSince: null,
        });
        logger.error`Automatic standby for ${command.runId} failed ${String(nextRefusals)} times, stopping automatic standby for this allocation generation until a standby succeeds: ${message}`;
      } else {
        const waitMs = command.minQuietMs * 2 ** nextRefusals;
        idleStandbyStates.set(command.runId, {
          kind: "scheduled",
          generation: command.target.generation,
          standbyAfterMs: command.minQuietMs,
          nextAt: at + waitMs,
          refusals: nextRefusals,
          lastRefusalAt: at,
          missingSince: null,
        });
        logger.warn`Automatic standby for ${command.runId} failed (${String(nextRefusals)} of ${String(MAX_IDLE_STANDBY_REFUSALS)}); waiting ${String(waitMs)} ms before trying again: ${message}`;
      }
      return;
    }
    // Uncertain outcome (history pending, initializing, a standby's timeout,
    // disconnect): a `confirming` already recorded stays, so any Hub,
    // reconnect, or wake sees it.
    logger.info`Automatic standby for ${command.runId} deferred: ${message}`;
    deferStandbyCommand(command, error, message);
  }

  // The sweep leaves the command alone until its retry is due. An idle check
  // never says why in public, since the status reads awake through it. For
  // any other command, history still on its way is the one failure nobody has
  // to look at, so any other says why.
  function deferStandbyCommand(
    command: StandbyCommand,
    error: unknown,
    message: string,
  ): void {
    if (standbyCommands.get(command.runId) !== command) return;
    const retry = standbyRetries.get(command.runId);
    const previous = retry?.action === command.action ? retry : undefined;
    const failures = (previous?.failures ?? 0) + 1;
    standbyRetries.set(command.runId, {
      action: command.action,
      failures,
      nextAt:
        now().getTime() +
        Math.min(
          STANDBY_RETRY_MAX_MS,
          STANDBY_RETRY_MIN_MS * 2 ** (failures - 1),
        ),
      note:
        command.action === "idle-check" ||
        error instanceof WorkflowControlHistoryPendingError
          ? (previous?.note ?? null)
          : `The Hub could not ${STANDBY_COMMANDS[command.action].phrase} yet and keeps asking${saysWhyStandbyWaits(error) ? `: ${message}` : ""}`,
    });
  }

  // The note is public to anyone who can read the run. Any other failure, such
  // as a failed query, can hold internals, so only the log carries its text.
  function saysWhyStandbyWaits(error: unknown): boolean {
    return (
      error instanceof WorkflowControlUnreachableError ||
      error instanceof WorkflowControlInitializingError ||
      error instanceof WorkflowControlUnconfirmedError ||
      error instanceof WorkflowControlTimeoutError
    );
  }

  // A command a newer one replaced has no say in the retry of what came after.
  function clearStandbyRetry(command: StandbyCommand): void {
    if (standbyCommands.get(command.runId) === command) {
      standbyRetries.delete(command.runId);
    }
  }

  function standbyRetryWaits(runId: string, action: StandbyAction): boolean {
    const retry = standbyRetries.get(runId);
    return (
      retry !== undefined &&
      retry.action === action &&
      now().getTime() < retry.nextAt
    );
  }

  // Why the request a run has pending got no answer yet, if this Hub knows.
  function standbyRetryNote(run: Run): string | null {
    const pending = standbyActionFor(run.standbyState);
    const retry = standbyRetries.get(run.id);
    return retry !== undefined && retry.action === pending ? retry.note : null;
  }

  // Records an answer while the request it carried out still stands, and
  // resolves undefined when it no longer did.
  async function settleStandbyCommand(
    command: SentStandbyCommand,
    change: {
      standbyState: StoredWorkflowStandbyState | null;
      standbyStateAt?: Date | null;
      standbyWakeAt?: Date | null;
      standbyReason?: string | null;
    },
  ): Promise<{ standbyAfterMs: number | undefined } | undefined> {
    const expectedState = STANDBY_COMMANDS[command.action].pending;
    let settled: { standbyAfterMs: number | undefined } | undefined;
    await withReportingGeneration(command.target, async (tx, runId) => {
      const [updated] = await tx
        .update(workflowRun)
        .set({ standbyWakeAt: null, standbyStateAt: now(), ...change })
        .where(
          and(
            eq(workflowRun.id, runId),
            eq(workflowRun.standbyState, expectedState),
            eq(workflowRun.standbyStateAt, command.stateAt),
          ),
        )
        .returning({ lifecyclePolicy: workflowRun.lifecyclePolicy });
      if (updated !== undefined) {
        settled = {
          standbyAfterMs: standbyAfterMsOf(updated.lifecyclePolicy),
        };
      }
    });
    return settled;
  }

  // The sidecar's word on whether the child is in standby: each hello reports
  // it, and a child in standby that an input woke says why. It takes its turn
  // on arrival, so it is recorded after every answer received before it. The
  // sidecar sends it once, so a write that fails keeps the turn for the sweep
  // to retry.
  async function noteDeploymentInStandby(
    report: SidecarEventMap["deployment.standby"],
  ): Promise<void> {
    const turn = takeObservationTurn(report);
    try {
      await recordDeploymentInStandby(report, turn.ready);
    } catch (cause) {
      // Held first in line, so its retry never waits on another report.
      await turn.ready;
      const failedAt = now().getTime();
      failedReports.set(`${report.allocationId}:${String(report.generation)}`, {
        report,
        firstFailedAt: failedAt,
        failures: 1,
        nextAt: failedAt + REPORT_RETRY_MIN_MS,
        done: turn.done,
      });
      logger.warn`Could not record the standby report of allocation ${report.allocationId}; the sweep retries it: ${cause instanceof Error ? cause.message : String(cause)}`;
      return;
    }
    turn.done();
  }

  // Retries one failed standby report that is due. Returns whether it tried.
  async function retryFailedReport(): Promise<boolean> {
    const at = now().getTime();
    const due = [...failedReports].find(([, failed]) => failed.nextAt <= at);
    if (due === undefined) return false;
    const [key, failed] = due;
    failedReports.delete(key);
    try {
      await recordDeploymentInStandby(failed.report, Promise.resolve());
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      const failures = failed.failures + 1;
      if (at - failed.firstFailedAt >= REPORT_RETRY_GIVE_UP_MS) {
        logger.error`Gave up recording the standby report of allocation ${failed.report.allocationId} after ${String(failures)} attempts; the Hub's standby record may be wrong until its sidecar's next hello: ${message}`;
        failed.done();
        return true;
      }
      failedReports.set(key, {
        ...failed,
        failures,
        nextAt:
          at +
          Math.min(
            REPORT_RETRY_MAX_MS,
            REPORT_RETRY_MIN_MS * 2 ** (failures - 1),
          ),
      });
      return true;
    }
    failed.done();
    return true;
  }

  async function recordDeploymentInStandby(
    report: SidecarEventMap["deployment.standby"],
    earlier: Promise<void>,
  ): Promise<void> {
    const [anchor] = await anchorOf(report);
    if (anchor === undefined) return;
    await earlier;
    if (report.inStandby) {
      // A child in standby that no standby request stands for is woken; a
      // pending standby request is recorded from its command's answer.
      let unrequested = false;
      await withReportingGeneration(report, async (tx, runId) => {
        const woken = await tx
          .update(workflowRun)
          .set({
            standbyState: "waking",
            standbyStateAt: now(),
            standbyWakeAt: null,
            standbyReason:
              "The sidecar reported the workflow child in standby, and no standby was asked for",
          })
          .where(
            and(
              eq(workflowRun.id, runId),
              isNull(workflowRun.standbyState),
              inArray(workflowRun.status, [...liveWorkflowRunStatuses]),
              isNull(workflowRun.cancellationRequestedAt),
            ),
          )
          .returning({ id: workflowRun.id });
        unrequested = woken.length > 0;
        if (unrequested) standbyRetries.delete(runId);
      });
      if (unrequested)
        logger.warn`Waking the workflow child of ${anchor.id}: its sidecar reports it in standby, and no standby is asked for`;
      await driveStandbyState(anchor.id);
      return;
    }
    // A running child ends a recorded standby. A pending request stands, a
    // wake too: this report can predate a standby or pause the wake must call
    // off on the sidecar, so only the wake's answer ends it. An automatic
    // standby still confirming stands too until its own answer clears it, so
    // the reason of a wake that came first is not recorded, as for a request
    // still entering.
    let wokenPolicyStandbyAfterMs: number | undefined;
    let endedStandby = false;
    await withReportingGeneration(report, async (tx, runId) => {
      const updated = await tx
        .update(workflowRun)
        .set({
          standbyState: null,
          standbyStateAt: now(),
          standbyWakeAt: null,
          standbyReason: report.reason ?? REPORTED_RUNNING_REASON,
        })
        .where(
          and(
            eq(workflowRun.id, runId),
            eq(workflowRun.standbyState, "standby"),
          ),
        )
        .returning({ lifecyclePolicy: workflowRun.lifecyclePolicy });
      if (updated[0] !== undefined) {
        endedStandby = true;
        wokenPolicyStandbyAfterMs = standbyAfterMsOf(
          updated[0].lifecyclePolicy,
        );
      }
      // After a reconnect the `hello` can end the standby request before the
      // wake report held across it arrives; that report still says what woke
      // the child.
      if (report.reason !== undefined) {
        await tx
          .update(workflowRun)
          .set({ standbyReason: report.reason })
          .where(
            and(
              eq(workflowRun.id, runId),
              isNull(workflowRun.standbyState),
              eq(workflowRun.standbyReason, REPORTED_RUNNING_REASON),
            ),
          );
      }
    });
    if (endedStandby) {
      logger.info`Workflow child of ${anchor.id} woke from standby: ${report.reason ?? REPORTED_RUNNING_REASON}`;
    }
    const existing = idleStandbyStates.get(anchor.id);
    const sameGen =
      existing !== undefined && existing.generation === report.generation;
    const standbyAfterMs =
      wokenPolicyStandbyAfterMs ??
      (sameGen && existing.kind === "scheduled"
        ? existing.standbyAfterMs
        : undefined);
    if (
      standbyAfterMs !== undefined &&
      (endedStandby || report.reason !== undefined)
    ) {
      const retried = standbyRetries.get(anchor.id)?.action;
      if (retried === "idle-check" || retried === "idle-standby") {
        standbyRetries.delete(anchor.id);
      }
      resetIdleStandbyWait(anchor.id, report.generation, standbyAfterMs);
    }
  }

  async function markStopped(tx: DBExecutor, run: Run): Promise<void> {
    // Forced termination may leave only a partial event log. The Hub records
    // the outcome after the worker confirms its stop or the provisioner confirms
    // destruction; it never reports cancellation while an unfenced worker lives.
    // A pending projection means accepted history may hold an outcome a live
    // row does not show yet, so the stop is recorded only after recovery clears
    // it. The allocation lock keeps a new receive from advancing Git meanwhile.
    if (await pendingProjections.hasAny(run.id, tx)) return;
    const endedAt = now();
    const stopped = await tx
      .update(workflowRun)
      .set({ status: "cancelled", endedAt })
      .where(
        and(
          eq(workflowRun.anchorRunId, run.id),
          inArray(workflowRun.status, [...liveWorkflowRunStatuses]),
        ),
      )
      .returning({ id: workflowRun.id });
    await deactivateRunPrincipals(
      tx,
      run.tenantId,
      stopped.map((row) => row.id),
      endedAt,
    );
    // The deployment ends here, so every approval of it expires, one of a
    // run that ended earlier included.
    await expireDeploymentApprovals(tx, run.id, endedAt);
    await dispatches.abandonUnsettled(
      run.id,
      "workflow_cancelled",
      getRequestedCancellation(run).reason,
      endedAt,
      tx,
    );
  }

  type ControlRequest = {
    target: AllocatedSidecarTarget;
    tenantId: string;
    runId: string;
    agentAddress: string;
    action: "cancel" | "stop";
    reason: string;
    timeoutMs: number;
    cancellationDeadline: Date;
    operatorRequested: boolean;
  };

  // beginRelease clears the message when a code comes without one, so both
  // are required.
  async function forceRelease(
    command: ControlRequest,
    failure: { failureCode: string; failureMessage: string },
  ): Promise<void> {
    await withRun(
      command.tenantId,
      command.runId,
      async (_tx, run, allocation, release) => {
        if (
          !isLiveWorkflowRunStatus(run.status) ||
          allocation === undefined ||
          allocation.generation !== command.target.generation ||
          !isSidecarAllocationDispatchable(allocation.status)
        )
          return;
        await release({
          allocationId: allocation.id,
          expectedGeneration: allocation.generation,
          expectedStatus: allocation.status,
          ...failure,
          now: now(),
        });
      },
    );
  }

  async function recordConfirmedStop(command: ControlRequest): Promise<void> {
    // An outcome that cannot be recorded yet is retried by the next sweep,
    // which repeats the stop.
    await recoverHistory(command.tenantId, command.runId, "stop");
    await withRun(
      command.tenantId,
      command.runId,
      async (tx, run, allocation) => {
        if (
          allocation?.generation === command.target.generation &&
          isLiveWorkflowRunStatus(run.status)
        )
          await markStopped(tx, run);
      },
    );
  }

  // Pack ingestion holds a live run's allocation lock while it moves the
  // ref, so a live run with nothing due skips the locked pass instead of
  // waiting behind a receive. Retention confirmation also needs no write;
  // terminal runs lock only to derive or begin release.
  async function needsLockedPass(
    tenantId: string,
    runId: string,
  ): Promise<boolean> {
    const run = await db.query.workflowRun.findFirst({
      where: and(
        eq(workflowRun.id, runId),
        eq(workflowRun.tenantId, tenantId),
        eq(workflowRun.anchorRunId, runId),
      ),
      columns: {
        status: true,
        expiresAt: true,
        cancellationRequestedAt: true,
        infrastructureFailedAt: true,
        capacityReleaseAt: true,
        endedAt: true,
        lifecyclePolicy: true,
      },
    });
    if (run === undefined) return false;
    if (run.infrastructureFailedAt !== null) return true;
    if (!isLiveWorkflowRunStatus(run.status)) {
      return run.capacityReleaseAt === null
        ? workflowCapacityReleaseAt(run) !== null
        : run.capacityReleaseAt <= now();
    }
    return (
      run.cancellationRequestedAt !== null ||
      (run.expiresAt !== null && run.expiresAt <= now())
    );
  }

  async function retainTerminalAllocation(tenantId: string, runId: string) {
    const [allocation] = await db
      .select({
        id: sidecarAllocation.id,
        sidecarId: sidecarAllocation.sidecarId,
        generation: sidecarAllocation.generation,
        historyDrainingGeneration: sidecarAllocation.historyDrainingGeneration,
        historyDrainingSince: sidecarAllocation.historyDrainingSince,
        historyClosedGeneration: sidecarAllocation.historyClosedGeneration,
        allocationStatus: sidecarAllocation.status,
        status: workflowRun.status,
        endedAt: workflowRun.endedAt,
        capacityReleaseAt: workflowRun.capacityReleaseAt,
        lifecyclePolicy: workflowRun.lifecyclePolicy,
      })
      .from(sidecarAllocation)
      .innerJoin(workflowRun, eq(workflowRun.id, sidecarAllocation.anchorRunId))
      .where(
        and(
          eq(workflowRun.id, runId),
          eq(workflowRun.tenantId, tenantId),
          notInArray(workflowRun.status, [...liveWorkflowRunStatuses]),
          runPrincipalHasActiveKey(workflowRun.tenantId, workflowRun.id),
          eq(sidecarAllocation.status, "allocated"),
          eq(
            sidecarAllocation.ensureAcceptedGeneration,
            sidecarAllocation.generation,
          ),
          isNull(sidecarAllocation.initializationLeaseId),
        ),
      );
    if (allocation === undefined || allocation.sidecarId === null)
      return undefined;
    const target = {
      allocationId: allocation.id,
      generation: allocation.generation,
    };
    if (!retentionRouter.holdsAllocatedBinding(target)) return undefined;
    const retention = retentionRouter.getAllocationRetention(target);
    const releaseAt = workflowCapacityReleaseAt(allocation);
    // Overflow and policy expiry retain the existing accepted-history release
    // policy. A kept decision alone does not prove the Hub received final history.
    // A copy whose release is due, or that refused retention, is not
    // retained; while its history still drains, it is stopped instead, so it
    // reports its tips and the Hub can close the history before it releases
    // the copy.
    const releasing =
      retention === "refused" || (releaseAt !== null && releaseAt <= now());
    const control = !releasing
      ? "retain"
      : workflowHistoryDrain(
            { ...allocation, status: allocation.allocationStatus },
            now(),
          ) === "open"
        ? "stop"
        : undefined;
    if (control === undefined)
      return retention === undefined ? undefined : { ...target, retention };
    const previous = retentionBackoff.get(target.allocationId);
    const backoff =
      previous?.generation === target.generation ? previous : undefined;
    if (backoff !== undefined && now().getTime() < backoff.nextAt)
      return undefined;
    if (
      !retentionsInFlight.has(target.allocationId) &&
      hasRetentionRoom(allocation.sidecarId)
    ) {
      retentionsInFlight.add(target.allocationId);
      retentionsPerSidecar.set(
        allocation.sidecarId,
        (retentionsPerSidecar.get(allocation.sidecarId) ?? 0) + 1,
      );
      void requestTerminalControl(
        control,
        target,
        allocation.sidecarId,
        runId,
        backoff?.failures ?? 0,
      );
    }
    return retention === undefined ? undefined : { ...target, retention };
  }

  async function requestTerminalControl(
    control: "retain" | "stop",
    target: AllocatedSidecarTarget,
    sidecarId: string,
    runId: string,
    previousFailures: number,
  ): Promise<void> {
    try {
      if (control === "retain")
        await retentionRouter.retainAllocation(target, STOP_CONTROL_TIMEOUT_MS);
      else
        await retentionRouter.stopTerminalAllocation(
          target,
          STOP_CONTROL_TIMEOUT_MS,
        );
      retentionBackoff.delete(target.allocationId);
    } catch (cause) {
      const failures = previousFailures + 1;
      retentionBackoff.set(target.allocationId, {
        generation: target.generation,
        failures,
        nextAt:
          now().getTime() +
          Math.min(
            RECOVERY_BACKOFF_MAX_MS,
            RECOVERY_BACKOFF_MIN_MS * 2 ** Math.min(failures - 1, 6),
          ),
      });
      logger.warn`${control === "retain" ? "Retention" : "The terminal stop"} remains unconfirmed for ${runId}: ${cause instanceof Error ? cause.message : String(cause)}`;
    } finally {
      retentionsInFlight.delete(target.allocationId);
      const count = retentionsPerSidecar.get(sidecarId);
      if (count === undefined || count < 1) {
        logger.error`Missing in-flight retention count for sidecar ${sidecarId} after the terminal ${control} of ${runId}`;
      } else if (count === 1) {
        retentionsPerSidecar.delete(sidecarId);
      } else {
        retentionsPerSidecar.set(sidecarId, count - 1);
      }
    }
  }

  async function reconcileRun(tenantId: string, runId: string): Promise<void> {
    // Request retention before recovering history, but keep network waits out
    // of the lifecycle workers so a silent sidecar cannot delay other runs'
    // cancellation or expiry. The next sweep observes the router's confirmed
    // retention, including refusals requiring release.
    let retained: Awaited<ReturnType<typeof retainTerminalAllocation>>;
    try {
      retained = await retainTerminalAllocation(tenantId, runId);
    } catch (cause) {
      logger.warn`Retention remains unconfirmed for ${runId}: ${cause instanceof Error ? cause.message : String(cause)}`;
    }
    await recoverHistory(tenantId, runId, "sweep");
    if (
      retained?.retention !== "refused" &&
      !(await needsLockedPass(tenantId, runId))
    ) {
      // A run that needs the locked pass is being cancelled, has lost its
      // capacity, or has ended, so no sidecar could carry out a standby
      // request for it. A pending projection also brings a run here, which
      // must not cut a matching retry's wait short.
      await unlinkOrPlacePausedDeployment(tenantId, runId);
      await driveStandbyState(runId, { respectRetry: true });
      return;
    }
    const command = await withRun(
      tenantId,
      runId,
      async (
        tx,
        original,
        allocation,
        release,
      ): Promise<ControlRequest | null> => {
        // Capacity was lost for good while accepted history was unreconciled;
        // once recovery has recorded that history, the runs still live fail.
        if (original.infrastructureFailedAt !== null) {
          await allocations.applyDeferredInfrastructureFailure(runId, tx);
          return null;
        }
        let run = original;
        if (isLiveWorkflowRunStatus(run.status)) {
          if (run.expiresAt !== null && run.expiresAt <= now()) {
            run = await beginCancellation(
              tx,
              run,
              "Maximum deployment lifetime exceeded",
              "expiry",
            );
          }
          if (run.cancellationRequestedAt === null) return null;
          if (
            allocation === undefined ||
            allocation.status === "released" ||
            allocation.status === "failed" ||
            ((allocation.status === "releasing" ||
              allocation.status === "destroy_failed") &&
              allocation.deploymentCleanupConfirmed)
          ) {
            await markStopped(tx, run);
            return null;
          }
          // Only a paused deployment keeps live runs through a stopped
          // cleanup, for a wake after recovery. Cancelled, they end now.
          if (allocation.status === "destroy_failed") {
            await allocations.failStoppedCleanupRuns(
              {
                allocationId: allocation.id,
                generation: allocation.generation,
                now: now(),
              },
              tx,
            );
            return null;
          }
          if (allocation.status === "releasing") return null;
          if (
            allocation.status !== "allocated" ||
            allocation.sidecarId === null ||
            run.address === null
          ) {
            await release({
              allocationId: allocation.id,
              expectedStatus: allocation.status,
              expectedGeneration: allocation.generation,
              now: now(),
            });
            return null;
          }
          const cancellation = getRequestedCancellation(run);
          const remaining = cancellation.deadline.getTime() - now().getTime();
          return {
            target: {
              allocationId: allocation.id,
              generation: allocation.generation,
            },
            tenantId,
            runId,
            agentAddress: run.address,
            action: remaining > 0 ? "cancel" : "stop",
            reason: cancellation.reason,
            timeoutMs:
              remaining > 0
                ? Math.max(1, Math.min(CANCEL_CONTROL_TIMEOUT_MS, remaining))
                : STOP_CONTROL_TIMEOUT_MS,
            cancellationDeadline: cancellation.deadline,
            operatorRequested: run.operatorCancellationRequestedAt !== null,
          };
        }
        if (
          allocation === undefined ||
          !isSidecarAllocationDispatchable(allocation.status)
        )
          return null;
        if (run.status === "deployed" || run.status === "running") return null;
        // A release fences the copy, so it waits while the history drains:
        // until the terminal control closes it, or for as long as the Hub
        // waits for a copy's last history.
        const drain = workflowHistoryDrain(allocation, now());
        const historyDrains = drain === "open";
        const warnIfUnclosed = () => {
          if (drain === "expired")
            logger.warn`Releasing ${runId} without comparing its copy's history with the Hub's: nothing closed it within ${String(WORKFLOW_HISTORY_WAIT_MS)} ms of the end`;
        };
        const refusal =
          retained?.retention === "refused" &&
          retained.allocationId === allocation.id &&
          retained.generation === allocation.generation
            ? {
                failureCode: "sidecar_retention_limit_exceeded",
                failureMessage:
                  "The sidecar could not retain this copy because its kept-record limit was reached",
              }
            : undefined;
        if (
          refusal !== undefined &&
          !historyDrains &&
          !(await pendingProjections.hasAny(runId, tx))
        ) {
          warnIfUnclosed();
          await release({
            allocationId: allocation.id,
            expectedStatus: allocation.status,
            expectedGeneration: allocation.generation,
            ...refusal,
            now: now(),
          });
          return null;
        }
        const releaseAt = workflowCapacityReleaseAt(run);
        if (releaseAt === null) return null;
        if (run.capacityReleaseAt === null)
          await tx
            .update(workflowRun)
            .set({ capacityReleaseAt: releaseAt })
            .where(eq(workflowRun.id, runId));
        if (releaseAt > now() || historyDrains) return null;
        warnIfUnclosed();
        await release({
          allocationId: allocation.id,
          expectedStatus: allocation.status,
          expectedGeneration: allocation.generation,
          ...refusal,
          now: now(),
        });
        return null;
      },
    );
    if (command === null) return;
    if (sendControl === undefined) {
      logger.warn`Workflow control is unavailable for ${runId}`;
      if (command.action === "stop")
        await forceRelease(command, STOP_FAILED_RELEASE);
      return;
    }
    try {
      await sendControl(
        command.target,
        {
          runId,
          agentAddress: command.agentAddress,
          action: command.action,
          reason: command.reason,
        },
        command.timeoutMs,
      );
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      // An operator asked for this cancellation, so a sidecar that has been
      // gone from this Hub for the reconnect grace loses its capacity without
      // a wait for the cancellation deadline and the stop grace.
      const releaseForOperator =
        command.operatorRequested &&
        error instanceof WorkflowControlNotConnectedError &&
        now().getTime() - error.notConnectedSince.getTime() >=
          operatorCancelReconnectGraceMs;
      // A live worker that stayed silent or refused has failed to stop. Any
      // other failure is retried briefly, since this Hub may not hold the
      // worker's connection yet, the worker may still be deploying, its
      // acknowledgement may not have been processed in time, or its history
      // may not have reached the Hub yet. Once the grace passes, no failure
      // can postpone the stop further.
      const failedDefinitively =
        error instanceof WorkflowControlTimeoutError ||
        error instanceof WorkflowControlRejectedError;
      const retriedTooLong =
        now().getTime() >=
        Math.max(command.cancellationDeadline.getTime(), startedAt) +
          unreachableStopGraceMs;
      if (releaseForOperator) {
        logger.warn`Workflow ${command.action} for ${runId} found no sidecar: ${message}`;
        await forceRelease(command, {
          failureCode: "workflow_cancel_unreachable",
          failureMessage:
            "The sidecar was not connected when an operator cancelled the workflow; reclaiming capacity",
        });
      } else if (
        command.action === "stop" &&
        (failedDefinitively || retriedTooLong)
      ) {
        logger.warn`Workflow stop failed for ${runId}: ${message}`;
        await forceRelease(command, STOP_FAILED_RELEASE);
      } else {
        logger.info`Workflow ${command.action} for ${runId} deferred: ${message}`;
      }
      return;
    }
    if (command.action === "stop") await recordConfirmedStop(command);
  }

  // A run whose work stays due, such as a cancellation waiting on its worker
  // or history under backoff, remains eligible. Pause at the end of each pass
  // so the scheduler's immediate refill cannot repeatedly scan it in a loop.
  const sweep = createAnchorRunSweep(
    createLifecycleSweepQueries(
      db,
      now,
      () => {
        const candidates = retentionRouter.getRetentionCandidates();
        const current = new Map(
          candidates.map((target) => [target.allocationId, target.generation]),
        );
        for (const [id, backoff] of retentionBackoff)
          if (current.get(id) !== backoff.generation)
            retentionBackoff.delete(id);
        return candidates.filter((target) => {
          // A confirmed refusal needs release, not a retention request. Other
          // lifecycle branches still select expiry, cancellation and history work
          // even when this retention branch has no request capacity.
          if (retentionRouter.getAllocationRetention(target) === "refused")
            return true;
          if (
            retentionsInFlight.has(target.allocationId) ||
            !hasRetentionRoom(target.sidecarId)
          )
            return false;
          const backoff = retentionBackoff.get(target.allocationId);
          return backoff === undefined || backoff.nextAt <= now().getTime();
        });
      },
      standbyCommandsInFlight,
      () => {
        const at = now().getTime();
        const candidates = standbyRouter.getIdleStandbyCandidates();
        if (idleStandbyStates.size > 0) {
          const current = new Map(
            candidates.map((target) => [target.runId, target.generation]),
          );
          for (const [runId, state] of idleStandbyStates) {
            const gen = current.get(runId);
            if (gen === state.generation) {
              if (state.missingSince !== null) {
                idleStandbyStates.set(runId, { ...state, missingSince: null });
              }
            } else if (!standbyCommands.has(runId)) {
              if (gen !== undefined) {
                idleStandbyStates.delete(runId);
              } else if (state.missingSince === null) {
                idleStandbyStates.set(runId, { ...state, missingSince: at });
              } else if (at - state.missingSince > STANDBY_RETRY_FORGET_MS) {
                idleStandbyStates.delete(runId);
              }
            }
          }
        }
        return candidates.filter((target) => {
          if (standbyCommands.has(target.runId)) return false;
          if (!hasIdleStandbyRoom(target.sidecarId)) return false;
          if (standbyRetryWaits(target.runId, "idle-check")) return false;
          const state = idleStandbyStates.get(target.runId);
          if (state === undefined || state.generation !== target.generation)
            return true;
          return state.kind === "scheduled" && state.nextAt <= at;
        });
      },
    ),
    {
      intervalMs: SWEEP_INTERVAL_MS,
      now,
    },
  );

  // A command whose binding is gone, or that a newer request replaced, does
  // not hold its run back.
  function standbyCommandsInFlight() {
    const enterStandby: string[] = [];
    const pause: string[] = [];
    const confirming: string[] = [];
    const wake: string[] = [];
    for (const [runId, { action, target }] of standbyCommands) {
      if (!standbyRouter.holdsAllocatedBinding(target)) continue;
      if (action === "standby") enterStandby.push(runId);
      else if (action === "pause") pause.push(runId);
      else if (action === "idle-standby") confirming.push(runId);
      else if (action === "wake") wake.push(runId);
    }
    const at = now().getTime();
    for (const [runId, retry] of standbyRetries) {
      if (at < retry.nextAt) {
        if (retry.action === "standby") enterStandby.push(runId);
        else if (retry.action === "pause") pause.push(runId);
        else if (retry.action === "idle-standby") confirming.push(runId);
        else if (retry.action === "wake") wake.push(runId);
      } else if (at - retry.nextAt > STANDBY_RETRY_FORGET_MS) {
        standbyRetries.delete(runId);
      }
    }
    return { enterStandby, pause, confirming, wake };
  }

  async function reconcileNext(): Promise<boolean> {
    if (await retryFailedReport()) return true;
    const run = await sweep.select();
    if (run === null) return false;
    try {
      await reconcileRun(run.tenantId, run.id);
    } catch (error) {
      logger.error`Lifecycle reconciliation failed for ${run.id}: ${error instanceof Error ? error.message : String(error)}`;
    } finally {
      sweep.release(run.id);
    }
    return true;
  }

  return {
    getStatus,
    releaseCapacity,
    releaseStoppedCleanup,
    requestCancellation,
    requestStandby: (tenantId: string, runId: string) =>
      requestStandbyState(tenantId, runId, "standby", false),
    requestPause: (
      tenantId: string,
      runId: string,
      options: { readonly releaseCapacity: boolean },
    ) =>
      requestStandbyState(tenantId, runId, "paused", options.releaseCapacity),
    requestWake: (tenantId: string, runId: string) =>
      requestStandbyState(tenantId, runId, "awake", false),
    noteDeploymentInStandby,
    reconcileNext,
  };
}

export type WorkflowLifecycleService = ReturnType<
  typeof createWorkflowLifecycleService
>;

/**
 * Selects the deployments `reconcileRun` can act on: a live run that is
 * cancelling, past its expiry, or waiting on a standby or wake request or an
 * automatic standby its sidecar is not already answering, a connected live
 * deployment whose `standbyAfter` idle check is due on this Hub, terminal
 * copies needing retention or release, a deferred infrastructure failure, and
 * accepted history left unprojected past its grace. A new action there needs a
 * branch here. Deployments are never deleted, so each branch starts from an
 * index over rows still active in its own sense and reaches an anchor only by
 * key: a pass costs time in proportion to current capacity, not to every
 * deployment ever created. Status lists are SQL literals rather than bound
 * parameters: a plan made without parameter values could not otherwise use the
 * partial indexes.
 *
 * Each branch keeps its next candidate for the rest of a pass and is read again
 * only once the sweep takes that candidate, so a branch with nothing due is
 * scanned once per pass rather than once per selection. Work that becomes due
 * behind a branch's kept candidate waits for the next pass.
 */
export function createLifecycleSweepQueries(
  db: DB["db"],
  now: () => Date,
  getRetentionCandidates: SidecarAllocationRouter["getRetentionCandidates"],
  getStandbyCommandsInFlight: () => {
    enterStandby: string[];
    pause: string[];
    confirming: string[];
    wake: string[];
  },
  getIdleStandbyCandidates: SidecarAllocationRouter["getIdleStandbyCandidates"],
): AnchorRunSweepQueries<{ id: string; tenantId: string }> {
  // Selection runs once per candidate of every pass, so it is built once.
  function prepareBranches(afterCursor: boolean) {
    const inPass = (column: AnyPgColumn) =>
      and(
        ...(afterCursor ? [gt(column, sql.placeholder("afterRunId"))] : []),
        lte(column, sql.placeholder("passEnd")),
        sql`${column} <> all(${sql.placeholder("activeRunIds")})`,
      );
    // An anchor is reached only by key from a candidate row. Postgres badly
    // underestimates `id = anchor_run_id`, and a join would let it hash every
    // deployment instead; a limited lateral lookup cannot be flattened into one.
    const anchorOf = (anchorRunId: AnyPgColumn, condition?: SQL) =>
      db
        .select({ present: sql<number>`1`.as("present") })
        .from(workflowRun)
        .where(
          and(
            eq(workflowRun.id, anchorRunId),
            eq(workflowRun.anchorRunId, workflowRun.id),
            condition,
          ),
        )
        .limit(1)
        .as("anchor");
    // Retention work uses a connection snapshot; generation checks discard a
    // candidate that changed while the pass ran. Release and history work do
    // not depend on a connection or an outstanding retention decision.
    const retentionDue = db
      .select({ id: sidecarAllocation.anchorRunId })
      .from(sidecarAllocation)
      .crossJoinLateral(
        anchorOf(
          sidecarAllocation.anchorRunId,
          and(
            notInArray(workflowRun.status, [...liveWorkflowRunStatuses]),
            runPrincipalHasActiveKey(workflowRun.tenantId, workflowRun.id),
            // Undated policies go through releaseDue, which derives the deadline.
            or(
              gt(
                workflowRun.capacityReleaseAt,
                sql.param(
                  sql.placeholder("now"),
                  workflowRun.capacityReleaseAt,
                ),
              ),
              and(
                isNull(workflowRun.capacityReleaseAt),
                sql`${workflowRun.lifecyclePolicy} -> 'capacityRetention' ->> ${workflowRun.status} is null`,
              ),
            ),
          ),
        ),
      )
      .where(
        and(
          eq(sidecarAllocation.status, "allocated"),
          sql`${sidecarAllocation.id} = any(${sql.placeholder("retentionIds")}::text[])`,
          sql`${sidecarAllocation.generation} = (${sql.placeholder("retentionGenerations")}::jsonb ->> ${sidecarAllocation.id})::integer`,
          eq(
            sidecarAllocation.ensureAcceptedGeneration,
            sidecarAllocation.generation,
          ),
          isNull(sidecarAllocation.initializationLeaseId),
          inPass(sidecarAllocation.anchorRunId),
        ),
      )
      .orderBy(asc(sidecarAllocation.anchorRunId))
      .limit(1);
    const releaseDue = db
      .select({ id: sidecarAllocation.anchorRunId })
      .from(sidecarAllocation)
      .crossJoinLateral(
        anchorOf(
          sidecarAllocation.anchorRunId,
          and(
            notInArray(workflowRun.status, [...liveWorkflowRunStatuses]),
            or(
              lte(
                workflowRun.capacityReleaseAt,
                sql.param(
                  sql.placeholder("now"),
                  workflowRun.capacityReleaseAt,
                ),
              ),
              and(
                isNull(workflowRun.capacityReleaseAt),
                sql`${workflowRun.lifecyclePolicy} -> 'capacityRetention' ->> ${workflowRun.status} is not null`,
              ),
            ),
          ),
        ),
      )
      .where(
        and(
          sql`${sidecarAllocation.status} in ('pending', 'provisioning', 'allocated', 'replacing', 'unlinked')`,
          inPass(sidecarAllocation.anchorRunId),
        ),
      )
      .orderBy(asc(sidecarAllocation.anchorRunId))
      .limit(1);
    const liveDue = db
      .select({ id: workflowRun.id })
      .from(workflowRun)
      .where(
        and(
          sql`${workflowRun.id} = ${workflowRun.anchorRunId} and ${workflowRun.status} in ('deployed', 'running')`,
          or(
            isNotNull(workflowRun.cancellationRequestedAt),
            lte(
              workflowRun.expiresAt,
              sql.param(sql.placeholder("now"), workflowRun.expiresAt),
            ),
            sql`(${workflowRun.standbyState} = 'entering' and ${workflowRun.id} <> all(${sql.placeholder("standbyInFlight")}::text[]))`,
            sql`(${workflowRun.standbyState} = 'pausing' and ${workflowRun.id} <> all(${sql.placeholder("pausesInFlight")}::text[]))`,
            // A paused deployment whose capacity is to be released and whose
            // copy is not removed yet, which retires its key.
            and(
              sql`${workflowRun.standbyState} = 'paused' and ${workflowRun.standbyReleaseCapacity}`,
              runPrincipalHasActiveKey(workflowRun.tenantId, workflowRun.id),
            ),
            sql`(${workflowRun.standbyState} = 'resuming' and exists (select 1 from ${sidecarAllocation} where ${sidecarAllocation.anchorRunId} = ${workflowRun.id} and ${sidecarAllocation.status} = 'unlinked'))`,
            sql`(${workflowRun.standbyState} = 'confirming' and ${workflowRun.id} <> all(${sql.placeholder("confirmingInFlight")}::text[]))`,
            sql`(${workflowRun.standbyState} = 'waking' and ${workflowRun.id} <> all(${sql.placeholder("wakesInFlight")}::text[]))`,
          ),
          inPass(workflowRun.id),
        ),
      )
      .orderBy(asc(workflowRun.id))
      .limit(1);
    const infrastructureFailed = db
      .select({ id: workflowRun.id })
      .from(workflowRun)
      .where(
        and(
          isNotNull(workflowRun.infrastructureFailedAt),
          eq(workflowRun.id, workflowRun.anchorRunId),
          inPass(workflowRun.id),
        ),
      )
      .orderBy(asc(workflowRun.id))
      .limit(1);
    // Any deployment, live or not, whose accepted history may still be
    // unprojected.
    const unprojectedHistory = db
      .select({ id: workflowPendingProjection.anchorRunId })
      .from(workflowPendingProjection)
      .crossJoinLateral(anchorOf(workflowPendingProjection.anchorRunId))
      .where(
        and(
          lte(
            workflowPendingProjection.createdAt,
            sql.param(
              sql.placeholder("pendingCutoff"),
              workflowPendingProjection.createdAt,
            ),
          ),
          inPass(workflowPendingProjection.anchorRunId),
        ),
      )
      .orderBy(asc(workflowPendingProjection.anchorRunId))
      .limit(1);
    // Connected live deployments whose policy sets `standbyAfter` and whose
    // idle check is due on this Hub.
    const idleStandbyDue = db
      .select({ id: sidecarAllocation.anchorRunId })
      .from(sidecarAllocation)
      .crossJoinLateral(
        anchorOf(
          sidecarAllocation.anchorRunId,
          and(
            sql`${workflowRun.status} in ('deployed', 'running')`,
            isNull(workflowRun.cancellationRequestedAt),
            isNull(workflowRun.standbyState),
            sql`${workflowRun.lifecyclePolicy} ? 'standbyAfter'`,
            runPrincipalHasActiveKey(workflowRun.tenantId, workflowRun.id),
          ),
        ),
      )
      .where(
        and(
          eq(sidecarAllocation.status, "allocated"),
          sql`${sidecarAllocation.id} = any(${sql.placeholder("idleIds")}::text[])`,
          sql`${sidecarAllocation.generation} = (${sql.placeholder("idleGenerations")}::jsonb ->> ${sidecarAllocation.id})::integer`,
          eq(
            sidecarAllocation.ensureAcceptedGeneration,
            sidecarAllocation.generation,
          ),
          isNull(sidecarAllocation.initializationLeaseId),
          inPass(sidecarAllocation.anchorRunId),
        ),
      )
      .orderBy(asc(sidecarAllocation.anchorRunId))
      .limit(1);
    const position = afterCursor ? "next" : "first";
    return {
      retention: retentionDue.prepare(`lifecycle_sweep_retention_${position}`),
      release: releaseDue.prepare(`lifecycle_sweep_release_${position}`),
      live: liveDue.prepare(`lifecycle_sweep_live_${position}`),
      idleStandby: idleStandbyDue.prepare(
        `lifecycle_sweep_idle_standby_${position}`,
      ),
      infrastructure: infrastructureFailed.prepare(
        `lifecycle_sweep_infrastructure_${position}`,
      ),
      history: unprojectedHistory.prepare(
        `lifecycle_sweep_history_${position}`,
      ),
    };
  }
  const first = prepareBranches(false);
  const next = prepareBranches(true);
  const branches = (
    [
      "retention",
      "release",
      "live",
      "idleStandby",
      "infrastructure",
      "history",
    ] as const
  ).map((name) => ({ name, first: first[name], next: next[name] }));
  // Postgres picks the lowest candidate, so the choice follows the same
  // collation as the cursor comparisons.
  const lowest = db
    .select({ id: workflowRun.id, tenantId: workflowRun.tenantId })
    .from(workflowRun)
    .where(
      eq(
        workflowRun.id,
        sql`least(${sql.join(
          branches.map(
            (_, index) => sql`${sql.placeholder(`candidate${index}`)}::text`,
          ),
          sql`, `,
        )})`,
      ),
    )
    .prepare("lifecycle_sweep_lowest");
  // Undefined until the branch is read this pass, null once it has nothing left.
  let candidates: (string | null | undefined)[] = [];
  let retentionIds: string[] = [];
  let retentionGenerations = "{}";
  let idleIds: string[] = [];
  let idleGenerations = "{}";
  return {
    async findPassEnd() {
      const [last] = await db
        .select({ id: workflowRun.id })
        .from(workflowRun)
        .where(eq(workflowRun.id, workflowRun.anchorRunId))
        .orderBy(desc(workflowRun.id))
        .limit(1);
      return last?.id;
    },
    async findNext({ afterRunId, passEnd, activeRunIds }) {
      if (afterRunId === undefined) {
        candidates = branches.map(() => undefined);
        const retention = getRetentionCandidates();
        retentionIds = retention.map((target) => target.allocationId);
        retentionGenerations = JSON.stringify(
          Object.fromEntries(
            retention.map((target) => [target.allocationId, target.generation]),
          ),
        );
        const idle = getIdleStandbyCandidates();
        idleIds = idle.map((target) => target.allocationId);
        idleGenerations = JSON.stringify(
          Object.fromEntries(
            idle.map((target) => [target.allocationId, target.generation]),
          ),
        );
      }
      const at = now();
      const inFlight = getStandbyCommandsInFlight();
      const values = {
        passEnd,
        activeRunIds,
        retentionIds,
        retentionGenerations,
        idleIds,
        idleGenerations,
        standbyInFlight: inFlight.enterStandby,
        pausesInFlight: inFlight.pause,
        confirmingInFlight: inFlight.confirming,
        wakesInFlight: inFlight.wake,
        now: at,
        pendingCutoff: new Date(at.getTime() - PENDING_PROJECTION_GRACE_MS),
      };
      for (const [index, branch] of branches.entries()) {
        if (
          (branch.name === "retention" && retentionIds.length === 0) ||
          (branch.name === "idleStandby" && idleIds.length === 0)
        ) {
          candidates[index] = null;
          continue;
        }
        const candidate = candidates[index];
        if (
          candidate === null ||
          (candidate !== undefined && candidate !== afterRunId)
        )
          continue;
        const [row] =
          afterRunId === undefined
            ? await branch.first.execute(values)
            : await branch.next.execute({ ...values, afterRunId });
        candidates[index] = row?.id ?? null;
      }
      if (candidates.every((candidate) => candidate === null)) return undefined;
      const [selected] = await lowest.execute(
        Object.fromEntries(
          candidates.map((candidate, index) => [
            `candidate${index}`,
            candidate,
          ]),
        ),
      );
      return selected;
    },
  };
}
