import { createWorkflowRunDispatchStore, type DB } from "@intx/db";

import { createReconciliationScheduler } from "./reconciliation-scheduler";
import type { RepoStore } from "./repo-store";
import {
  createWorkflowDispatchProjection,
  DEFAULT_WORKFLOW_PROJECTION_CONCURRENCY,
} from "./workflow-dispatch-projection";
import {
  attachWorkflowDispatchAcknowledgements,
  createWorkflowDispatchService,
  type WorkflowDispatchServiceDeps,
} from "./workflow-dispatch-service";
import type { SidecarEventEmitter } from "./ws/sidecar-events";

export type WorkflowDispatchRuntimeDeps = {
  readonly db: DB["db"];
  readonly repoStore: Pick<RepoStore, "openCommittedReads">;
  readonly allocationStore: WorkflowDispatchServiceDeps["allocationStore"];
  readonly router: WorkflowDispatchServiceDeps["router"];
  readonly events: Pick<SidecarEventEmitter, "on">;
};

/**
 * The Hub's durable workflow dispatch: the service that drives dispatch rows
 * onto sidecars, the projection that settles them from accepted history, and
 * the schedulers that run both from `start`.
 */
export function createWorkflowDispatchRuntime({
  db,
  repoStore,
  allocationStore,
  router,
  events,
}: WorkflowDispatchRuntimeDeps) {
  const projection = createWorkflowDispatchProjection({ db, repoStore });
  const service = createWorkflowDispatchService({
    dispatchStore: createWorkflowRunDispatchStore(db),
    allocationStore,
    router,
    resolveAnchorAddress: async (anchorRunId) => {
      const row = await db.query.workflowRun.findFirst({
        where: (run, { eq }) => eq(run.id, anchorRunId),
        columns: { address: true },
      });
      return row?.address ?? null;
    },
  });
  const detachAcknowledgements = attachWorkflowDispatchAcknowledgements({
    events,
    dispatchService: service,
  });
  const dispatchScheduler = createReconciliationScheduler({
    name: "Workflow dispatch",
    concurrency: 1,
    reconcileNext: async () => {
      // Drain directly instead of poking the guarded wake(): a stuck drain
      // must not block unrelated dispatches. Claims are lease-guarded and
      // skip locked rows, so concurrent drains route around each other while
      // enqueue notifications still enter through wake().
      await service.reconcileUntilIdle();
      return false;
    },
  });
  const projectionScheduler = createReconciliationScheduler({
    name: "Workflow dispatch projection",
    concurrency: DEFAULT_WORKFLOW_PROJECTION_CONCURRENCY,
    reconcileNext: async () => {
      await projection.reconcileNext();
      return false;
    },
  });

  return {
    service,
    projection,
    start(): void {
      projectionScheduler.start();
      dispatchScheduler.start();
    },
    /** Stop both schedulers and the service, and wait for all their work. */
    async close(): Promise<void> {
      detachAcknowledgements();
      projectionScheduler.stop();
      dispatchScheduler.stop();
      await Promise.all([
        projectionScheduler.settled(),
        dispatchScheduler.settled(),
        service.close(),
      ]);
    },
  };
}

export type WorkflowDispatchRuntime = ReturnType<
  typeof createWorkflowDispatchRuntime
>;
