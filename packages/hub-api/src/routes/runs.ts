import { eq, and, inArray, isNotNull } from "drizzle-orm";
import { Hono, type Context } from "hono";
import { bodyLimit } from "hono/body-limit";
import { describeRoute, validator } from "hono-openapi";

import {
  offering,
  sessionMail,
  workflowDefinition,
  workflowRun,
} from "@intx/db/schema";
import type {
  DB,
  GrantStoreFactory,
  ApprovalStore,
  PrincipalKeyStore,
  RunTokenStore,
} from "@intx/db";
import {
  createWorkflowRunLaunchSpecStore,
  runPrincipalActiveKeySql,
} from "@intx/db";
import { getLogger } from "@intx/log";
import type { ConditionRegistry, GrantStore } from "@intx/types/authz";
import { extractPartByPath } from "@intx/mime";

import {
  WorkflowRunResponse,
  WorkflowLifecycleResponse,
  ErrorResponse,
  StepStateSnapshot,
  WorkflowRunHealth,
  RunAuthorizationResponse,
  RunApprovalsResponse,
  OfferingDetail,
  SendMailRequest,
  PauseWorkflowRequest,
  RecoverWorkflowCapacityRequest,
  WorkflowRunEventsResponse,
  WorkflowRunTriggerResponse,
  paginatedSchema,
} from "@intx/types";
import {
  createWorkflowRunReader,
  type WorkflowLifecycleService,
  findRoutableById,
  readStepStateSnapshot,
  checkStepStateKey,
  resolveRunIdForSession,
  runRowToRoutableRecord,
  type EventCollectorRegistry,
  type MailSendAuthorizer,
  type RepoStore,
  type RoutableRecord,
  type SessionService,
  type SidecarRouter,
  WORKFLOW_RUN_REF,
} from "@intx/hub-sessions";
import { formatOffering } from "./offerings";
import { formatApproval } from "./approvals";
import {
  formatRunView,
  viewStatusOf,
  mapRunStatusToViewStatus,
} from "./run-view";
import { formatRunEvent } from "./run-events-view";

import type { TenantEnv } from "../context";
import { errorResponse } from "../error-response";
import { createAuthorizeGrant, idResource } from "../middleware/grant";
import type { RequireGrant } from "../middleware/grant";
import { loadCommittedRunGrants } from "../run-grant-materialization";
import { workflowRunRepoId } from "../workflow-run-lifecycle";
import {
  createWorkflowRunTrigger,
  MAX_MAIL_BODY_BYTES,
  type WorkflowDispatch,
} from "../workflow-run-trigger";
import {
  parsePageParams,
  cursorCondition,
  pageOrder,
  paginatedResponse,
  pageParameters,
} from "../pagination";
import { jsonResponse } from "../openapi";

const logger = getLogger(["hub", "runs"]);

// Durable workflow mail history is not implemented on this route yet.
function workflowRunOperationUnsupported(
  c: Context<TenantEnv>,
  operation: string,
) {
  return errorResponse(
    c,
    "not_implemented",
    `${operation} is not yet supported for workflow runs`,
  );
}

function standbyResponse(
  c: Context<TenantEnv>,
  tenantId: string,
  runId: string,
  result: Awaited<ReturnType<WorkflowLifecycleService["requestStandby"]>>,
): Response {
  switch (result) {
    case "not_found":
      return errorResponse(c, "not_found", "Run not found");
    case "terminal":
      return errorResponse(c, "conflict", "Run is already terminal");
    case "cancelling":
      return errorResponse(c, "conflict", "Run is being cancelled");
    case "unallocated":
      return errorResponse(
        c,
        "conflict",
        "The deployment's allocation can no longer be dispatched to a sidecar",
      );
    case "paused":
      return errorResponse(
        c,
        "conflict",
        "The deployment is pausing or paused, and only a wake ends a pause",
      );
    case "resuming":
      return errorResponse(
        c,
        "conflict",
        "The deployment is being placed again after a pause and has no copy to stop until it runs again",
      );
    case "settled":
      return c.body(null, 204);
    case "pending":
      c.header(
        "Location",
        `/api/tenants/${tenantId}/workflows/runs/${runId}/lifecycle`,
      );
      return c.body(null, 202);
  }
}

type RunStatusFilter =
  | "deployed"
  | "running"
  | "updating"
  | "error"
  | "stopped";

function isRunStatusFilter(
  status: string | undefined,
): status is RunStatusFilter {
  return (
    status === "deployed" ||
    status === "running" ||
    status === "updating" ||
    status === "error" ||
    status === "stopped"
  );
}

type WorkflowRunStatus = (typeof workflowRun.$inferSelect)["status"];

// The `workflow_run` statuses that present as a given run-view status filter,
// derived as the inverse of `mapRunStatusToViewStatus` so the two cannot drift:
// every run status is bucketed under the view status it maps onto. The
// `deployed` run status maps onto the `deployed` filter, and the run-list query
// below now selects top-level anchor runs, so that filter returns the deployed
// anchors. No run status maps onto `updating`, so that filter selects no runs
// (empty array) and the caller skips the run query entirely.
const RUN_STATUSES_BY_VIEW_STATUS: Record<
  RunStatusFilter,
  WorkflowRunStatus[]
> = (() => {
  const byStatus: Record<RunStatusFilter, WorkflowRunStatus[]> = {
    deployed: [],
    running: [],
    updating: [],
    error: [],
    stopped: [],
  };
  for (const runStatus of workflowRun.status.enumValues) {
    byStatus[mapRunStatusToViewStatus(runStatus)].push(runStatus);
  }
  return byStatus;
})();

// The row shape the run-list query projects: the run columns the run view
// needs, plus the definition name.
type RunListRow = {
  run: typeof workflowRun.$inferSelect;
  definitionName: string;
  publicKey: string | null;
};

// Shape a listed run into the routing record the run view expects, through the
// same builder `findRoutableById` uses. The query filters `address` non-null,
// so a null here is a broken invariant and surfaces loudly.
function runToRecord(row: RunListRow): RoutableRecord {
  if (row.run.address === null) {
    throw new Error(`run ${row.run.id} listed with a null address`);
  }
  return runRowToRoutableRecord(row.run, row.run.address, row.publicKey);
}

export type CreateRunRoutesDeps = {
  db: DB["db"];
  principalKeyStore: PrincipalKeyStore;
  runTokenStore: RunTokenStore;
  sessionService: SessionService;
  sidecarRouter: SidecarRouter;
  eventCollectors: EventCollectorRegistry;
  // The workflow-run substrate that backs the durable run-event log the
  // turns/events routes read and the run-event state the mail-send trigger
  // reads. It is null when the hub runs without the deploy surface; the
  // substrate-backed routes then answer 503 rather than fabricating state,
  // since createRunRoutes mounts unconditionally.
  repoStore: RepoStore | null;
  // The durable dispatch a provisioned deployment's trigger enqueues onto.
  // Absent when the hub runs without durable dispatch; the trigger then 503s a
  // provisioned send, exactly as the deployment Trigger route does.
  workflowDispatch?: WorkflowDispatch;
  workflowLifecycleService?: WorkflowLifecycleService;
  grantStore: GrantStore;
  // Builds a grant store that reads through the given executor; the mail-send
  // trigger reads delegator grants with it.
  grantStoreFor: GrantStoreFactory;
  // Decides whether the caller may send the mail that starts a run.
  authorizeMailSend: MailSendAuthorizer;
  conditionRegistry: ConditionRegistry;
  requireGrant: RequireGrant;
  // The run approvals-list route reads the run's approval decisions here.
  approvalStore: ApprovalStore;
};

export function createRunRoutes({
  db,
  principalKeyStore,
  runTokenStore,
  sidecarRouter,
  eventCollectors,
  repoStore,
  workflowDispatch,
  workflowLifecycleService,
  grantStore,
  grantStoreFor,
  authorizeMailSend,
  conditionRegistry,
  requireGrant,
  approvalStore,
}: CreateRunRoutesDeps): Hono<TenantEnv> {
  const app = new Hono<TenantEnv>();
  const authorizeGrant = createAuthorizeGrant({
    grantStore,
    conditionRegistry,
  });
  const launchSpecs = createWorkflowRunLaunchSpecStore(db);

  // The run-event log reader is available only when the workflow-run substrate
  // is; a null reader makes the turns/events routes answer 503, never an empty
  // log masquerading as real state.
  const runReader =
    repoStore !== null ? createWorkflowRunReader(repoStore) : null;
  const lifecycleService = workflowLifecycleService ?? null;

  // The mail-send trigger fires the run through its workflow-native Trigger
  // path. It needs the run-event substrate (terminal-state read), so a null
  // repoStore leaves the trigger null and the mail-send route answers 503.
  const triggerWorkflowRun =
    repoStore !== null
      ? createWorkflowRunTrigger({
          db,
          principalKeyStore,
          runTokenStore,
          grantStoreFor,
          authorizeMailSend,
          sidecarRouter,
          ...(workflowDispatch !== undefined ? { workflowDispatch } : {}),
          repoStore,
        })
      : null;

  // The turns and events routes project the same top-level run: its committed,
  // git-backed event log, read whole and seq-ordered. `turns` presents that log
  // as the run's step and lifecycle events (the log carries only those); the
  // `events` stream is the same projection the admin UI polls, deduplicating on
  // seq. Both resolve the run first (a 404 tenant-scopes the read) and 503 when
  // the substrate is absent.
  async function serveRunEvents(c: Context<TenantEnv>, runId: string) {
    const tenantCtx = c.get("tenant");

    const record = await findRoutableById(db, runId, tenantCtx.id);
    if (record === undefined) {
      return errorResponse(c, "not_found", "Run not found");
    }

    if (runReader === null) {
      return errorResponse(
        c,
        "unavailable",
        "The run event log is not available",
      );
    }

    // The top-level run's own events live under `runs/<runId>/` in its
    // deployment's event repo: the run id is the local part of the deployment
    // address the supervisor keys the log by, so this reads exactly the run
    // named by `:runId` and excludes its section/body child runs. A run that
    // has not been triggered yet has no `runs/<runId>/` and reads as an empty
    // timeline -- honestly empty, distinct from the 503 absent-substrate case.
    const events = await runReader.readRunEvents(
      workflowRunRepoId(runId, tenantCtx.domain),
      WORKFLOW_RUN_REF,
      runId,
    );
    return c.json({ runId, events: events.map(formatRunEvent) });
  }

  app.get(
    "/",
    requireGrant("workflow-run:*", "read"),
    describeRoute({
      tags: ["Runs"],
      summary: "List workflow runs",
      description:
        "Lists the tenant's top-level workflow runs. Filterable by definitionId and status.",
      parameters: [
        { name: "definitionId", in: "query", schema: { type: "string" } },
        {
          name: "status",
          in: "query",
          schema: {
            type: "string",
            enum: ["deployed", "running", "updating", "error", "stopped"],
          },
        },
        ...pageParameters,
      ],
      responses: {
        200: jsonResponse("List of runs", paginatedSchema(WorkflowRunResponse)),
      },
    }),
    async (c) => {
      const tenantCtx = c.get("tenant");
      const definitionId = c.req.query("definitionId");
      const status = c.req.query("status");
      const { limit, cursor } = parsePageParams({
        cursor: c.req.query("cursor"),
        limit: c.req.query("limit"),
      });

      // A run is listed when it is a top-level run: it owns a routing address
      // and self-anchors (`anchorRunId === id`). This is the SQL form of the
      // shared `isTopLevelRun` predicate the detail resolver classifies on, so
      // the list and the resolver cannot drift. It drops an address-less child
      // park row, and now includes the deployed/live anchors. When a status
      // filter selects no run statuses (`updating`), skip the query entirely.
      const statusFilter = isRunStatusFilter(status) ? status : undefined;

      const runStatuses =
        statusFilter === undefined
          ? undefined
          : RUN_STATUSES_BY_VIEW_STATUS[statusFilter];
      let runRows: RunListRow[] = [];
      if (runStatuses === undefined || runStatuses.length > 0) {
        const runConditions = [
          eq(workflowRun.tenantId, tenantCtx.id),
          isNotNull(workflowRun.address),
          eq(workflowRun.anchorRunId, workflowRun.id),
        ];
        if (definitionId !== undefined) {
          runConditions.push(eq(workflowRun.definitionId, definitionId));
        }
        if (runStatuses !== undefined) {
          runConditions.push(inArray(workflowRun.status, runStatuses));
        }
        if (cursor) {
          runConditions.push(
            cursorCondition(workflowRun.createdAt, workflowRun.id, cursor),
          );
        }

        runRows = await db
          .select({
            run: workflowRun,
            definitionName: workflowDefinition.name,
            publicKey: runPrincipalActiveKeySql(
              workflowRun.tenantId,
              workflowRun.id,
            ),
          })
          .from(workflowRun)
          .innerJoin(
            workflowDefinition,
            eq(workflowRun.definitionId, workflowDefinition.id),
          )
          .where(and(...runConditions))
          .orderBy(...pageOrder(workflowRun.createdAt, workflowRun.id))
          .limit(limit);
      }

      return c.json(
        paginatedResponse(
          runRows.map((r) => formatRunView(runToRecord(r), r.definitionName)),
          runRows.map((r) => ({ createdAt: r.run.createdAt, id: r.run.id })),
          limit,
        ),
      );
    },
  );

  // Checks its grant in the handler, after the session mail row names the
  // run; see GRANT_EXEMPTIONS in route-registration.test.ts.
  app.get(
    "/blobs/:blobId",
    describeRoute({
      tags: ["Runs"],
      summary: "Fetch a blob by ID",
      description:
        "Returns raw bytes for a MIME part. Blob IDs are issued by the mail parsing layer.",
      responses: {
        200: {
          description: "Blob bytes",
          content: { "application/octet-stream": {} },
        },
        400: jsonResponse("Invalid blob ID", ErrorResponse),
        403: jsonResponse("Forbidden", ErrorResponse),
        404: jsonResponse("Blob not found", ErrorResponse),
      },
    }),
    async (c) => {
      const blobId = c.req.param("blobId");

      // Blob IDs have the format: blob_<mailId>_<partPath>
      // where partPath is an IMAP-style section specifier (digits and dots only).
      // mailId may itself contain underscores, so we match the suffix.
      const blobMatch = /^blob_(.+?)_(\d[\d.]*)$/.exec(blobId);
      if (!blobMatch) {
        return errorResponse(c, "bad_request", "Invalid blob ID format");
      }

      const mailId = blobMatch[1];
      const partPath = blobMatch[2];

      if (!mailId || !partPath) {
        return errorResponse(c, "bad_request", "Invalid blob ID format");
      }

      const tenant = c.get("tenant");

      const mailRow = await db.query.sessionMail.findFirst({
        where: and(
          eq(sessionMail.id, mailId),
          eq(sessionMail.tenantId, tenant.id),
        ),
      });

      if (!mailRow) {
        return errorResponse(c, "not_found", "Blob not found");
      }

      // The authorization subject is the mail's owning routable. A folded run's
      // mail carries a null runId and keys on its session, so recover the
      // run id from the session; a legacy row's non-null runId is used
      // directly. Route the run resolution through workflow_run so the subject
      // is proven to name a real run of this tenant -- a session held by any
      // non-run principal fails closed to 404 rather than authorizing a
      // fabricated subject.
      const resolvedRunId =
        mailRow.runId ??
        (await resolveRunIdForSession(db, mailRow.sessionId, tenant.id));
      if (!resolvedRunId) {
        return errorResponse(c, "not_found", "Blob not found");
      }

      const principal = c.get("principal");

      const allowed = await authorizeGrant({
        principalId: principal.id,
        tenantId: tenant.id,
        resource: `workflow-run:${resolvedRunId}`,
        action: "read",
        consumer: c.get("consumer"),
      });

      if (!allowed) {
        return errorResponse(
          c,
          "forbidden",
          "You do not have permission to perform this action",
        );
      }

      let partBytes: Uint8Array;
      try {
        partBytes = extractPartByPath(mailRow.raw, partPath);
      } catch {
        return errorResponse(c, "not_found", "Blob not found");
      }

      return c.body(
        // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- Uint8Array.buffer.slice always returns ArrayBuffer
        partBytes.buffer.slice(
          partBytes.byteOffset,
          partBytes.byteOffset + partBytes.byteLength,
        ) as ArrayBuffer,
        200,
        {
          "Content-Type": "application/octet-stream",
        },
      );
    },
  );

  app.get(
    "/:runId",
    requireGrant(idResource("workflow-run", "runId"), "read"),
    describeRoute({
      tags: ["Runs"],
      summary: "Get run detail",
      description:
        "Returns workflow run state including status, public key, and sidecar assignment.",
      responses: {
        200: jsonResponse("Run detail", WorkflowRunResponse),
        404: jsonResponse("Run not found", ErrorResponse),
      },
    }),
    async (c) => {
      const tenantCtx = c.get("tenant");
      const runId = c.req.param("runId");

      // Resolve the top-level workflow run. The run's definition supplies the
      // display name.
      const record = await findRoutableById(db, runId, tenantCtx.id);
      if (record === undefined) {
        return errorResponse(c, "not_found", "Run not found");
      }

      // The display name lives on the definition the record belongs to,
      // scoped to the tenant.
      const definitionRow = await db.query.workflowDefinition.findFirst({
        where: and(
          eq(workflowDefinition.id, record.definitionId),
          eq(workflowDefinition.tenantId, tenantCtx.id),
        ),
      });
      if (definitionRow === undefined) {
        return errorResponse(c, "not_found", "Run not found");
      }

      // Enrich with runtime status from the event collector if available.
      const runtimeStatus = eventCollectors.getStatus(record.address);

      return c.json(
        formatRunView(record, definitionRow.name, runtimeStatus?.status),
      );
    },
  );

  app.get(
    "/:runId/authorization",
    requireGrant(idResource("workflow-run", "runId"), "read"),
    describeRoute({
      tags: ["Runs"],
      summary: "Get run authorization",
      description:
        "Returns the run's effective authorization floor: its committed grants and their resolved effects. A standing 'always' approval mutates the tool's committed grant in place at resolve time (approve-always sets allow, reject-always sets deny), so a standing-resolved tool reads that effect directly here. An approve-always on a tool the run's delegator no longer allows removes the grant instead, so the tool is not listed. This is the floor the runtime enforces, so the view mirrors what the run can do. A grant whose expiry has passed is left out. Complete for the source-ref deploy lineage (the shipping pipeline); a pinned-tool deploy's sidecar-injected ask floor is not reflected here.",
      responses: {
        200: jsonResponse("Run authorization", RunAuthorizationResponse),
        404: jsonResponse("Run not found", ErrorResponse),
      },
    }),
    async (c) => {
      const tenantCtx = c.get("tenant");
      const runId = c.req.param("runId");

      const record = await findRoutableById(db, runId, tenantCtx.id);
      if (record === undefined) {
        return errorResponse(c, "not_found", "Run not found");
      }

      // The run's committed per-run grants ARE its effective floor: a standing
      // ("always") resolution mutates them in place (ask -> allow on
      // approve-always, ask -> deny on reject-always), so what the child
      // enforces and what this returns are the same rows -- the view cannot
      // drift from enforcement. A row past its expiry is left out, as the
      // hub's checks and the child skip it until a re-derivation deletes it.
      // A run with no committed grants (deployed but never triggered) has an
      // empty floor.
      const committed = await loadCommittedRunGrants(db, tenantCtx.id, runId);
      if (committed === null) {
        return c.json({ runId, grants: [] });
      }
      const now = new Date();
      return c.json({
        runId,
        grants: committed.stepGrants
          .filter((g) => g.expiresAt === null || g.expiresAt > now)
          .map((g) => ({
            resource: g.resource,
            action: g.action,
            effect: g.effect,
          })),
      });
    },
  );

  app.get(
    "/:runId/approvals",
    requireGrant(idResource("workflow-run", "runId"), "read"),
    describeRoute({
      tags: ["Runs"],
      summary: "List run approvals",
      description:
        "Returns the run's approval decisions, newest first, across every status. The tools an operator turned into standing approvals are the entries with scope 'always' and status 'approved'.",
      responses: {
        200: jsonResponse("Run approvals", RunApprovalsResponse),
        404: jsonResponse("Run not found", ErrorResponse),
      },
    }),
    async (c) => {
      const tenantCtx = c.get("tenant");
      const runId = c.req.param("runId");

      const record = await findRoutableById(db, runId, tenantCtx.id);
      if (record === undefined) {
        return errorResponse(c, "not_found", "Run not found");
      }

      const approvals = await approvalStore.listByRunId(tenantCtx.id, runId);
      return c.json({ runId, approvals: approvals.map(formatApproval) });
    },
  );

  app.get(
    "/:runId/health",
    requireGrant(idResource("workflow-run", "runId"), "read"),
    describeRoute({
      tags: ["Runs"],
      summary: "Get run health",
      description:
        "Returns liveness and readiness for a live run. Liveness reflects whether the run's sidecar connection is active. Readiness reflects whether the run has an active event collector and can process work.",
      responses: {
        200: jsonResponse("Health status", WorkflowRunHealth),
        404: jsonResponse("Run not found", ErrorResponse),
        410: jsonResponse("Run stopped", ErrorResponse),
      },
    }),
    async (c) => {
      const tenantCtx = c.get("tenant");
      const runId = c.req.param("runId");

      const record = await findRoutableById(db, runId, tenantCtx.id);
      if (record === undefined) {
        return errorResponse(c, "not_found", "Run not found");
      }

      if (viewStatusOf(record) === "stopped") {
        return errorResponse(c, "gone", "Run has stopped");
      }

      const routableAddresses = sidecarRouter.getRoutableAddresses();
      const liveness = routableAddresses.includes(record.address)
        ? "ok"
        : "unhealthy";

      const status = eventCollectors.getStatus(record.address);
      const readiness = status !== undefined ? "ok" : "not_ready";

      return c.json({ liveness, readiness, lastCheckedAt: null });
    },
  );

  app.get(
    "/:runId/offerings",
    requireGrant(idResource("workflow-run", "runId"), "read"),
    describeRoute({
      tags: ["Runs"],
      summary: "List run offerings",
      description:
        "Returns the offerings associated with the run's workflow definition. These represent the capabilities the run can provide.",
      responses: {
        200: jsonResponse("List of offerings", OfferingDetail.array()),
        404: jsonResponse("Run not found", ErrorResponse),
      },
    }),
    async (c) => {
      const tenantCtx = c.get("tenant");
      const runId = c.req.param("runId");

      const record = await findRoutableById(db, runId, tenantCtx.id);
      if (record === undefined) {
        return errorResponse(c, "not_found", "Run not found");
      }

      // Offerings are keyed on the definition (their `agentId` column holds a
      // definition id). Resolve the record's definition, then filter offerings
      // on its id and display its name.
      const definitionRow = await db.query.workflowDefinition.findFirst({
        where: eq(workflowDefinition.id, record.definitionId),
      });
      if (definitionRow === undefined) {
        return errorResponse(c, "not_found", "Run not found");
      }

      const offerings = await db.query.offering.findMany({
        where: and(
          eq(offering.agentId, definitionRow.id),
          eq(offering.tenantId, tenantCtx.id),
        ),
      });

      return c.json(
        offerings.map((o) => formatOffering(o, definitionRow.name)),
      );
    },
  );

  app.get(
    "/:runId/lifecycle",
    requireGrant(idResource("workflow-run", "runId"), "read"),
    describeRoute({
      tags: ["Runs"],
      summary: "Get workflow lifecycle status",
      description:
        "Returns the deployment's saved policy, deadlines, standby state, and allocation cleanup status. Policy edits apply to new deployments.",
      responses: {
        200: jsonResponse("Lifecycle status", WorkflowLifecycleResponse),
        404: jsonResponse("Run not found", ErrorResponse),
        503: jsonResponse(
          "Workflow lifecycle service unavailable",
          ErrorResponse,
        ),
      },
    }),
    async (c) => {
      if (lifecycleService === null)
        return errorResponse(
          c,
          "unavailable",
          "Workflow lifecycle service unavailable",
        );
      const status = await lifecycleService.getStatus(
        c.get("tenant").id,
        c.req.param("runId"),
      );
      if (status === null)
        return errorResponse(c, "not_found", "Run not found");
      return c.json(status);
    },
  );

  app.post(
    "/:runId/capacity/release",
    requireGrant(idResource("workflow-run", "runId"), "manage"),
    describeRoute({
      tags: ["Runs"],
      summary: "Release workflow capacity",
      description:
        "Durably requests release of a terminal top-level run's allocation. Poll the Location header for cleanup status. Stopped cleanup returns 409. After a cleanup disconnect timeout, automatic cleanup resumes only if the sidecar reconnects. If the sidecar has been destroyed, operator recovery is required. Exhausted retries, permanent provider rejections, `provisioner_unavailable`, and `sidecar_cleanup_preparation_timeout` require operator recovery. Reconnects and this request do not restart exhausted cleanup. Unregistering or revoking a registered sidecar resumes its disconnect timeouts, exhausted retries and preparation timeouts. Once removal is confirmed outside the Hub, `POST .../capacity/recover` releases the allocation. Returns 503 while accepted run history cannot yet be reconciled; retry later.",
      responses: {
        202: { description: "Release requested" },
        204: { description: "Capacity already released or absent" },
        404: jsonResponse("Run not found", ErrorResponse),
        409: jsonResponse(
          "Run is live or automatic cleanup has stopped",
          ErrorResponse,
        ),
        503: jsonResponse(
          "Workflow lifecycle service or run history unavailable",
          ErrorResponse,
        ),
      },
    }),
    async (c) => {
      if (lifecycleService === null)
        return errorResponse(
          c,
          "unavailable",
          "Workflow lifecycle service unavailable",
        );
      const tenantId = c.get("tenant").id;
      const runId = c.req.param("runId");
      const result = await lifecycleService.releaseCapacity(tenantId, runId);
      switch (result) {
        case "not_found":
          return errorResponse(c, "not_found", "Run not found");
        case "live":
          return errorResponse(
            c,
            "conflict",
            "Only terminal top-level runs can release their allocation",
          );
        case "history_pending":
          return errorResponse(
            c,
            "unavailable",
            "The run's accepted history is not reconciled yet; retry later",
          );
        case "cleanup_exhausted":
          return errorResponse(
            c,
            "conflict",
            "Automatic cleanup retries are exhausted; operator intervention is required. Unregistering or revoking a registered sidecar resumes its cleanup.",
          );
        case "cleanup_failed":
          return errorResponse(
            c,
            "conflict",
            "Capacity cleanup stopped; operator intervention is required. Unregistering or revoking a registered sidecar resumes cleanup that timed out preparing.",
          );
        case "cleanup_disconnected":
          return errorResponse(
            c,
            "conflict",
            "Cleanup timed out waiting for the sidecar; capacity remains reserved. Automatic cleanup resumes only if the sidecar reconnects or, for a registered sidecar, is unregistered or revoked. If the sidecar has been destroyed, operator recovery is required.",
          );
        case "released":
          return c.body(null, 204);
        case "pending":
          c.header(
            "Location",
            `/api/tenants/${tenantId}/workflows/runs/${runId}/lifecycle`,
          );
          return c.body(null, 202);
      }
    },
  );

  app.post(
    "/:runId/capacity/recover",
    requireGrant(idResource("workflow-run", "runId"), "recover"),
    describeRoute({
      tags: ["Runs"],
      summary: "Release capacity whose cleanup stopped",
      description:
        "Releases a `destroy_failed` allocation on the caller's word that its deployment copy and provider hold are gone. The Hub does not verify this. Use it only after confirming removal outside the Hub, since a copy that is still running keeps using the sidecar while the Hub places other work there. Send the allocation generation read from the lifecycle status. Requires the `recover` action on the run, which only the owner role holds by default. Repeating a successful request returns 204. The allocation keeps `sidecar_cleanup_operator_released` with the caller and the stopped cleanup's reason as its failure record. A paused deployment's allocation is left `unlinked` instead of released, so a wake can place the deployment again.",
      responses: {
        204: { description: "Capacity released" },
        404: jsonResponse("Run or allocation not found", ErrorResponse),
        409: jsonResponse(
          "Cleanup has not stopped, or the allocation generation changed",
          ErrorResponse,
        ),
        503: jsonResponse(
          "Workflow lifecycle service unavailable",
          ErrorResponse,
        ),
      },
    }),
    validator("json", RecoverWorkflowCapacityRequest),
    async (c) => {
      if (lifecycleService === null)
        return errorResponse(
          c,
          "unavailable",
          "Workflow lifecycle service unavailable",
        );
      const result = await lifecycleService.releaseStoppedCleanup(
        c.get("tenant").id,
        c.req.param("runId"),
        c.req.valid("json").generation,
        c.get("principal").id,
      );
      switch (result) {
        case "not_found":
          return errorResponse(c, "not_found", "Run or allocation not found");
        case "not_stopped":
          return errorResponse(
            c,
            "conflict",
            "Only an allocation whose automatic cleanup stopped can be recovered",
          );
        case "generation_mismatch":
          return errorResponse(
            c,
            "conflict",
            "The allocation generation changed; read the lifecycle status again",
          );
        case "released":
          return c.body(null, 204);
      }
    },
  );

  app.delete(
    "/:runId",
    requireGrant(idResource("workflow-run", "runId"), "manage"),
    describeRoute({
      tags: ["Runs"],
      summary: "Stop a run",
      description:
        "Durably requests cancellation of a live top-level run. Its saved cancellation retention policy controls subsequent capacity release. A run whose accepted history holds a terminal event that the Hub has not recorded yet also gets 202, and the Hub then records the run's own outcome. Poll the Location header for progress.",
      responses: {
        202: { description: "Cancellation requested" },
        404: jsonResponse("Run not found", ErrorResponse),
        409: jsonResponse("Run is already terminal", ErrorResponse),
        503: jsonResponse(
          "Workflow lifecycle service unavailable",
          ErrorResponse,
        ),
      },
    }),
    async (c) => {
      if (lifecycleService === null)
        return errorResponse(
          c,
          "unavailable",
          "Workflow lifecycle service unavailable",
        );
      const tenantId = c.get("tenant").id;
      const runId = c.req.param("runId");
      const result = await lifecycleService.requestCancellation(
        tenantId,
        runId,
        `Cancellation requested by ${c.get("principal").id}`,
      );
      if (result === "not_found")
        return errorResponse(c, "not_found", "Run not found");
      if (result === "terminal")
        return errorResponse(c, "conflict", "Run is already terminal");
      c.header(
        "Location",
        `/api/tenants/${tenantId}/workflows/runs/${runId}/lifecycle`,
      );
      return c.body(null, 202);
    },
  );

  app.post(
    "/:runId/standby",
    requireGrant(idResource("workflow-run", "runId"), "manage"),
    describeRoute({
      tags: ["Runs"],
      summary: "Put a deployment in standby",
      description:
        "Durably requests that a live top-level run's workflow child stop once every run of the deployment only waits on input from outside. Work in progress goes on until then, and the deployment keeps its capacity. A signal, an approval decision, a due timer or `POST .../wake` runs the child again. Mail also wakes it unless the run is waiting on a signal, approval or timer with no open mail input. Poll the Location header for progress; a standby request the sidecar refuses returns to `awake` with its reason.",
      responses: {
        202: { description: "Standby requested" },
        204: { description: "The deployment is already in standby" },
        404: jsonResponse("Run not found", ErrorResponse),
        409: jsonResponse(
          "Run is terminal, being cancelled, pausing, paused, or being placed again after a pause (`resuming`), or its allocation can no longer be dispatched to a sidecar",
          ErrorResponse,
        ),
        503: jsonResponse(
          "Workflow lifecycle service unavailable",
          ErrorResponse,
        ),
      },
    }),
    async (c) => {
      if (lifecycleService === null)
        return errorResponse(
          c,
          "unavailable",
          "Workflow lifecycle service unavailable",
        );
      const tenantId = c.get("tenant").id;
      const runId = c.req.param("runId");
      return standbyResponse(
        c,
        tenantId,
        runId,
        await lifecycleService.requestStandby(tenantId, runId),
      );
    },
  );

  app.post(
    "/:runId/pause",
    requireGrant(idResource("workflow-run", "runId"), "manage"),
    describeRoute({
      tags: ["Runs"],
      summary: "Pause a deployment",
      description:
        "Durably requests that a live top-level run's workflow child stop once every run of the deployment only waits on input from outside, as standby does. Unlike standby, nothing but `POST .../wake` runs the child again: mail, signals and approval decisions wait on the Hub, and a timer that comes due fires on the wake. The deployment keeps its copy on its sidecar unless `releaseCapacity` is true: once paused, the Hub then removes the copy and releases its capacity, and keeps the run and address; the Hub does not carry over files held only on the sidecar, and a wake restores the runs from the Hub's history only. Repeating the request with `releaseCapacity` releases the capacity of a deployment already paused. Poll the Location header for progress; a pause the sidecar refuses returns to `awake` with its reason.",
      responses: {
        202: {
          description:
            "Pause requested, or the release of a paused deployment's capacity",
        },
        204: {
          description:
            "The deployment is already paused, with its capacity released if that was asked",
        },
        404: jsonResponse("Run not found", ErrorResponse),
        409: jsonResponse(
          "Run is terminal, being cancelled, being placed again after a pause (`resuming`), or its allocation can no longer be dispatched to a sidecar",
          ErrorResponse,
        ),
        503: jsonResponse(
          "Workflow lifecycle service unavailable",
          ErrorResponse,
        ),
      },
    }),
    validator("json", PauseWorkflowRequest),
    async (c) => {
      if (lifecycleService === null)
        return errorResponse(
          c,
          "unavailable",
          "Workflow lifecycle service unavailable",
        );
      const tenantId = c.get("tenant").id;
      const runId = c.req.param("runId");
      return standbyResponse(
        c,
        tenantId,
        runId,
        await lifecycleService.requestPause(tenantId, runId, {
          releaseCapacity: c.req.valid("json").releaseCapacity === true,
        }),
      );
    },
  );

  app.post(
    "/:runId/wake",
    requireGrant(idResource("workflow-run", "runId"), "manage"),
    describeRoute({
      tags: ["Runs"],
      summary: "Wake a deployment",
      description:
        "Durably requests that the workflow child of a deployment in standby run again, or that a standby request in progress be abandoned. A paused deployment that kept its copy runs again on it. One whose capacity was released is instead placed again through the provisioner chooser, on any sidecar, and its runs are restored there from the history the Hub holds; files held only on its old sidecar are not carried over. A wake that cannot be placed leaves the deployment paused with its reason, and can be asked for again. Poll the Location header for progress.",
      responses: {
        202: { description: "Wake requested" },
        204: { description: "The deployment is already awake" },
        404: jsonResponse("Run not found", ErrorResponse),
        409: jsonResponse(
          "Run is terminal, being cancelled, or its allocation can no longer be dispatched to a sidecar",
          ErrorResponse,
        ),
        503: jsonResponse(
          "Workflow lifecycle service unavailable",
          ErrorResponse,
        ),
      },
    }),
    async (c) => {
      if (lifecycleService === null)
        return errorResponse(
          c,
          "unavailable",
          "Workflow lifecycle service unavailable",
        );
      const tenantId = c.get("tenant").id;
      const runId = c.req.param("runId");
      return standbyResponse(
        c,
        tenantId,
        runId,
        await lifecycleService.requestWake(tenantId, runId),
      );
    },
  );

  app.get(
    "/:runId/events",
    requireGrant(idResource("workflow-run", "runId"), "read"),
    describeRoute({
      tags: ["Runs"],
      summary: "Read a run's event log",
      description:
        "Returns the run's committed, seq-ordered event log (RunStarted, StepStarted, StepCompleted, SignalAwaited, RunCompleted, etc.). The full log is returned on every call; a client polling for live updates deduplicates on seq. A run that has not been triggered yet returns an empty list.",
      responses: {
        200: jsonResponse("Seq-ordered run events", WorkflowRunEventsResponse),
        404: jsonResponse("Run not found", ErrorResponse),
        503: jsonResponse("Run event log unavailable", ErrorResponse),
      },
    }),
    async (c) => serveRunEvents(c, c.req.param("runId")),
  );

  app.post(
    "/:runId/mail",
    requireGrant(idResource("workflow-run", "runId"), "manage"),
    describeRoute({
      tags: ["Runs"],
      summary: "Send mail to a run",
      description:
        "Delivers a fresh signed conversation message to the run, firing it through the run's workflow-native Trigger path. The first accepted message fires the run; while it remains live, later messages may resume its onTrigger input. A terminal run cannot be fired again. The returned messageId identifies this trigger occurrence. The body is either a message for the hub to sign with the caller's hub-held key (`content`, `attachments`), or a complete message the caller signed with its own key (`rawMessage`, base64). A caller whose key the hub does not hold, such as a workflow run, must send `rawMessage`: the hub checks its routing headers (From, To, Cc, Bcc, Message-ID, Interchange-Type and Interchange-Tenant-ID) and its signature against the caller's recorded key, then relays the bytes it verified.",
      responses: {
        202: jsonResponse(
          "Trigger accepted for delivery",
          WorkflowRunTriggerResponse,
        ),
        400: jsonResponse(
          "Attachment validation error. Each variant carries a structured code (too_many_attachments, oversize_attachment, disallowed_mime_type, invalid_attachment_name, malformed_base64, oversize_total) with the offending index and limits. A caller-signed message is refused with `malformed_raw_message`, `mail_header_invalid` (From, To, Cc, Bcc, Message-ID, Interchange-Type or Interchange-Tenant-ID) or `mail_signature_invalid`; a structured body from a caller whose key the hub does not hold is refused with `signed_mail_required`. A malformed request body that fails SendMailRequest validation returns the generic error shape instead.",
          ErrorResponse,
        ),
        403: jsonResponse(
          "The caller lacks `manage` on the run, (`insufficient_grants`) a delegator lacks a grant the definition requires, or (`mail_send_denied`) no `mail.send` grant of the caller allows mail to the run",
          ErrorResponse,
        ),
        404: jsonResponse("Run not found", ErrorResponse),
        409: jsonResponse(
          "Run address is not routable, its allocation is no longer active, the run is stopping or terminal, (`deployer_unavailable`) the definition has invoker-sourced grant requirements and the deployer is not recorded or no longer active, (`workflow_run_principal_inactive`) the first trigger finds the run principal suspended or deactivated, (`deployment_not_ready`) the first trigger arrives before the run's deployment is deployed or while a new copy of it is being deployed, or (`message_id_conflict`) the caller already queued a caller-signed message with that Message-ID for the run with a different payload, or a signal for the run has it as its id",
          ErrorResponse,
        ),
        413: jsonResponse(
          "Request body exceeds the maximum allowed size",
          ErrorResponse,
        ),
        503: jsonResponse(
          "Run trigger substrate unavailable, or (`sender_key_unavailable`, with `Retry-After`) no signing key is recorded for the caller of a caller-signed message, as while a run's sidecar is replaced",
          ErrorResponse,
        ),
      },
    }),
    bodyLimit({
      maxSize: MAX_MAIL_BODY_BYTES,
      onError: (c) =>
        errorResponse(
          c,
          "payload_too_large",
          "Request body exceeds the maximum allowed size",
        ),
    }),
    validator("json", SendMailRequest),
    async (c) => {
      const tenantCtx = c.get("tenant");
      const runId = c.req.param("runId");

      // Resolve the top-level run first so an unknown id tenant-scopes to a 404,
      // exactly as the turns/events routes do, before the trigger runs.
      const record = await findRoutableById(db, runId, tenantCtx.id);
      if (record === undefined) {
        return errorResponse(c, "not_found", "Run not found");
      }

      // Mail send fires the run through its workflow-native Trigger path. That
      // path needs the workflow asset and the run-event substrate; when the hub
      // runs without the deploy surface the trigger is null, so answer 503
      // rather than silently dropping the send.
      if (triggerWorkflowRun === null) {
        return errorResponse(
          c,
          "unavailable",
          "The run trigger substrate is not available",
        );
      }

      const result = await triggerWorkflowRun({
        tenant: tenantCtx,
        principal: c.get("principal"),
        userName: c.get("user")?.name ?? null,
        anchorRunId: runId,
        message: c.req.valid("json"),
      });
      return c.json(
        result.body,
        result.status,
        result.ok ? {} : result.headers,
      );
    },
  );

  app.get(
    "/:runId/mail",
    requireGrant(idResource("workflow-run", "runId"), "read"),
    describeRoute({
      tags: ["Runs"],
      summary: "List mail for a run",
      description:
        "Not implemented. The hub has no durable mail archive for workflow runs, so this route returns `501` with the code `not_implemented` for every run the caller may read.",
      responses: {
        404: jsonResponse("Run not found", ErrorResponse),
        501: jsonResponse("Run mail history is not implemented", ErrorResponse),
      },
    }),
    async (c) => {
      // A run's mail history was keyed on a launched instance's session; a
      // workflow (anchor) run has no durable mail archive yet, so there is
      // genuinely new backing to build. Gated to not-implemented until a
      // workflow-run mail archive lands (tracked as INTR-454).
      return workflowRunOperationUnsupported(c, "Run mail history");
    },
  );

  app.get(
    "/:runId/turns",
    requireGrant(idResource("workflow-run", "runId"), "read"),
    describeRoute({
      tags: ["Runs"],
      summary: "List a run's turns",
      description:
        "Returns the run's step and lifecycle events in seq order -- the same committed event log the events route serves, presented as the run's turns. A run that has not been triggered yet returns an empty list.",
      responses: {
        200: jsonResponse("Seq-ordered run events", WorkflowRunEventsResponse),
        404: jsonResponse("Run not found", ErrorResponse),
        503: jsonResponse("Run event log unavailable", ErrorResponse),
      },
    }),
    async (c) => serveRunEvents(c, c.req.param("runId")),
  );

  app.get(
    "/:runId/steps/:stepId/state",
    requireGrant(idResource("workflow-run", "runId"), "read"),
    describeRoute({
      tags: ["Runs"],
      summary: "Export a step's state",
      description:
        "Returns an agent step's durable state as last committed to the Hub: its conversation turns, token usage, and reply-thread state. A later deployment can import the snapshot through its `stepState` field once its `connectorState` is set to null. The run may be live or stopped; a live run's snapshot may trail the agent by the turns the Hub has not received yet. `runId` must be a deployment's top-level run: a step of a run that another run spawned, such as a child workflow, cannot be exported. `stepId` is the id of a top-level agent step, or `<section>.<step>` for an agent step in the inline body of a top-level onTrigger section, such as `section.reply`. A map item, a step in a loop body, a step more than one level down, and a step in a `{ ref }` body cannot be exported, since a deployment cannot import them. A step that has not run since its deployment imported state for it returns that imported state. Pending operations and the reply targets of parked turns are not exported, since their correlation ids only mean something inside the run that registered them. Tool output the size cap spilled out of a turn is part of step state but not of the export, so the turn carries only the text left inline, and its `tool-output:///` reference resolves on a replacement host but not after an import.",
      responses: {
        200: jsonResponse("Step state snapshot", StepStateSnapshot),
        404: jsonResponse(
          "Run not found, the run is not a deployment's top-level run, the step has no committed state, or `stepId` names neither a top-level agent step nor an agent step in an onTrigger section's inline body",
          ErrorResponse,
        ),
        500: jsonResponse(
          "The step's committed state could not be read",
          ErrorResponse,
        ),
        503: jsonResponse("Run history unavailable", ErrorResponse),
      },
    }),
    async (c) => {
      const tenantCtx = c.get("tenant");
      const runId = c.req.param("runId");
      const stepId = c.req.param("stepId");

      const record = await findRoutableById(db, runId, tenantCtx.id);
      if (record === undefined) {
        return errorResponse(c, "not_found", "Run not found");
      }
      // Every step's state lives under the top-level run at its key, map
      // items and loop body steps too. Only the keys the deploy accepts for
      // an import are exported, so the route applies the import's rule.
      const spec = await launchSpecs.get(runId);
      if (spec === null) {
        return errorResponse(
          c,
          "not_found",
          "The run is not a deployment's top-level run, so its steps have no state to export",
        );
      }
      const key = checkStepStateKey(
        spec.frozenApprovalBundle.projection,
        stepId,
      );
      if (!key.ok) {
        return errorResponse(c, "not_found", key.reason);
      }
      if (repoStore === null) {
        return errorResponse(
          c,
          "unavailable",
          "The run history is not available",
        );
      }

      let snapshot: StepStateSnapshot | null;
      try {
        snapshot = await readStepStateSnapshot({
          repoStore,
          repoId: workflowRunRepoId(runId, tenantCtx.domain),
          runId,
          stepId,
        });
      } catch (cause) {
        logger.error`Exporting step ${stepId} of run ${runId} failed: ${cause instanceof Error ? cause.message : String(cause)}`;
        return errorResponse(
          c,
          "step_state_unreadable",
          "The step's committed state could not be read",
        );
      }
      if (snapshot === null) {
        return errorResponse(c, "not_found", "The step has no committed state");
      }
      return c.json(snapshot);
    },
  );

  return app;
}
