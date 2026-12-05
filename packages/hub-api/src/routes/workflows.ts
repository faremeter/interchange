import { and, desc, eq, isNotNull } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { Hono } from "hono";
import { bodyLimit } from "hono/body-limit";
import { createMiddleware } from "hono/factory";
import { describeRoute, validator } from "hono-openapi";
import { ArkError, type } from "arktype";

import {
  asset,
  isLiveWorkflowRunStatus,
  sidecarAllocation,
  workflowDefinition,
  workflowRun,
} from "@intx/db/schema";
import {
  TenantConfigInvalidError,
  WorkflowRunDispatchPayloadConflictError,
  type DB,
  type GrantStoreFactory,
  type PrincipalKeyStore,
  type RunTokenStore,
} from "@intx/db";
import type { MailSendAuthorizer } from "@intx/authz";
import {
  correlationIdFromSignalName,
  DELIVERY_KEY_PREFIX,
  ErrorResponse,
  deriveWorkflowRunId,
  findUnstorableStepState,
  isSidecarAllocationDispatchable,
  SendMailRequest,
  StepStateImport,
  WorkflowDeploymentResponse,
  type SidecarAllocationStatus,
  type WorkflowDeploymentStatus,
} from "@intx/types";
import { WorkflowDefinitionSource } from "@intx/types/workflow-sources";
import {
  createWorkflowRunReader,
  type RepoStore,
  type SidecarRouter,
  type WorkflowAllocationService,
  WorkflowProvisioningError,
  WORKFLOW_RUN_REF,
  workflowSourceRepoKind,
} from "@intx/hub-sessions";
import { generateId } from "@intx/hub-common";
import {
  deriveRunAddress,
  WorkflowDefinitionInvalidError,
} from "@intx/workflow-deploy";

import type { TenantEnv } from "../context";
import { errorResponse, tenantConfigErrorResponse } from "../error-response";
import {
  denyUnlessBodyGrant,
  idResource,
  type AuthorizeGrant,
  type RequireGrant,
} from "../middleware/grant";
import {
  lockDispatchableAllocation,
  lockWorkflowRunState,
} from "../run-grant-materialization";
import { ts } from "../format";
import { WorkflowRunEventsResponse, formatRunEvent } from "./run-events-view";
import {
  readDurableWorkflowRunLifecycle,
  workflowRunRepoId,
} from "../workflow-run-lifecycle";
import {
  createWorkflowRunTrigger,
  MAX_MAIL_BODY_BYTES,
  WorkflowRunTriggerResponse,
  type WorkflowDispatch,
} from "../workflow-run-trigger";
import { jsonResponse } from "../openapi";

// Request body for the general workflow deploy. The definition is CODE-SOURCED:
// `source` names where its bytes come from and `entry` the `interchange.workflow`
// module the sidecar evaluates; the hub installs + probes + gates + freezes it
// and deploys by source-ref. The caller supplies the ordered catalog offerings
// from which the Hub resolves the inference chain. `pin` selects the definition
// package for the `registry` and asset-`tarball` variants (asset-`source`
// selects by `packageName`). The `source` union is validated at this boundary.
// `stepState` starts agent steps from exported state, keyed by the key of
// each step's place.
const SourceOfferingIds = type("string > 0")
  .array()
  .atLeastLength(1)
  .narrow(
    (offeringIds, ctx) =>
      new Set(offeringIds).size === offeringIds.length ||
      ctx.mustBe("a list of unique catalog offering ids"),
  );

const DeployWorkflow = type({
  source: WorkflowDefinitionSource,
  entry: "string > 0",
  sourceOfferingIds: SourceOfferingIds,
  defaultSourceOfferingId: "string > 0",
  "pin?": "string > 0",
  "stepState?": StepStateImport,
});

// A rejected deploy names at most this many issues, each by a path of at most
// this many characters. A body at the size limit can hold issues by the
// million, each repeating its step's key in its path.
const MAX_REPORTED_ISSUES = 10;
const MAX_REPORTED_PATH_LENGTH = 200;

function reportedPath(path: readonly PropertyKey[]): string {
  let out = "";
  for (const key of path) {
    // Each key is cut before it is joined, so a long one is never copied whole.
    const segment =
      typeof key === "number"
        ? `[${String(key)}]`
        : `${out === "" ? "" : "."}${String(key).slice(0, MAX_REPORTED_PATH_LENGTH)}`;
    if (out.length + segment.length > MAX_REPORTED_PATH_LENGTH) {
      return `${(out + segment).slice(0, MAX_REPORTED_PATH_LENGTH)}…`;
    }
    out += segment;
  }
  return out;
}

// Request body for signal delivery. `signalId` is caller-supplied and
// stable: the workflow-run state machine dedups on `observedSignalIds`,
// so a server-generated id would defeat idempotent retries. Reject an
// empty id at the boundary rather than letting a blank value reach the
// supervisor.
const DeliverSignal = type({
  runId: "string > 0",
  signalName: "string > 0",
  signalId: "string > 0",
  "payload?": "unknown",
  // Addresses one onTrigger relay park. Absent, delivery stays
  // name-FIFO and does not complete a correlated park.
  "correlationId?": "string > 0",
});

const WorkflowRunListResponse = type({
  runIds: "string[]",
});

// A deployment's API shape, assembled from its anchor run and the run's
// definition. The old projection reported a constant "deployed" for every row
// -- no code path ever wrote another status -- and the anchor run's own status
// (running -> terminal) is a different, run-level concept, so the deployment
// status is synthesized as that same constant. `definitionAssetId` comes from
// the run's definition; a null asset is a corrupt definition the deployment
// contract cannot represent, so it surfaces loudly rather than emitting null
// into a string field.
function formatDeployment(
  row: {
    id: string;
    tenantId: string;
    definitionAssetId: string | null;
    createdAt: Date;
    allocationStatus?: SidecarAllocationStatus | null;
    allocationNextAttemptAt?: Date | null;
  },
  statusOverride?: WorkflowDeploymentStatus,
): WorkflowDeploymentResponse {
  if (row.definitionAssetId === null) {
    throw new Error(
      `deployment ${row.id}: anchor run's definition has no asset`,
    );
  }
  return {
    id: row.id,
    tenantId: row.tenantId,
    definitionAssetId: row.definitionAssetId,
    status: statusOverride ?? formatAllocationStatus(row),
    createdAt: ts(row.createdAt),
  };
}

function formatAllocationStatus(row: {
  allocationStatus?: SidecarAllocationStatus | null;
  allocationNextAttemptAt?: Date | null;
}): WorkflowDeploymentStatus {
  switch (row.allocationStatus) {
    case undefined:
    case null:
      return "deployed";
    case "pending":
    case "provisioning":
      return "pending";
    case "allocated":
      return row.allocationNextAttemptAt == null ? "deployed" : "pending";
    case "replacing":
      return "recovering";
    case "unlinked":
    case "releasing":
    case "destroy_failed":
    case "released":
    case "failed":
      return row.allocationStatus;
    default: {
      const unreachable: never = row.allocationStatus;
      return unreachable;
    }
  }
}

// A deployment exists iff its anchor run does -- the workflow_run whose id is
// the deployment id, carrying its routing identity. `anchorRunId` is
// non-null on a deployment-anchored run, distinguishing it from a folded-agent
// run (which never shares an anchor run anyway).
async function deploymentAnchorRunExists(
  db: DB["db"],
  anchorRunId: string,
  tenantId: string,
): Promise<boolean> {
  const [row] = await db
    .select({ id: workflowRun.id })
    .from(workflowRun)
    .where(
      and(
        eq(workflowRun.id, anchorRunId),
        eq(workflowRun.tenantId, tenantId),
        isNotNull(workflowRun.anchorRunId),
      ),
    )
    .limit(1);
  return row !== undefined;
}

export type CreateWorkflowRoutesDeps = {
  db: DB["db"];
  principalKeyStore: PrincipalKeyStore;
  runTokenStore: RunTokenStore;
  workflowAllocationService?: WorkflowAllocationService;
  workflowDispatch?: WorkflowDispatch;
  sidecarRouter: SidecarRouter;
  repoStore: RepoStore;
  // Builds a grant store that reads through the given executor; the trigger
  // reads delegator grants with it.
  grantStoreFor: GrantStoreFactory;
  // Decides whether the caller may send the mail that starts a run.
  authorizeMailSend: MailSendAuthorizer;
  authorizeGrant: AuthorizeGrant;
  requireGrant: RequireGrant;
};

export function createWorkflowRoutes({
  db,
  principalKeyStore,
  runTokenStore,
  workflowAllocationService,
  workflowDispatch,
  sidecarRouter,
  repoStore,
  grantStoreFor,
  authorizeMailSend,
  authorizeGrant,
  requireGrant,
}: CreateWorkflowRoutesDeps): Hono<TenantEnv> {
  const app = new Hono<TenantEnv>();
  const runReader = createWorkflowRunReader(repoStore);
  const triggerWorkflowRun = createWorkflowRunTrigger({
    db,
    principalKeyStore,
    runTokenStore,
    grantStoreFor,
    authorizeMailSend,
    sidecarRouter,
    ...(workflowDispatch !== undefined ? { workflowDispatch } : {}),
    repoStore,
  });

  async function readRunLifecycle(
    anchorRunId: string,
    tenantDomain: string,
    runId: string,
  ) {
    const deploymentAddress = deriveRunAddress({
      runId: anchorRunId,
      domain: tenantDomain,
    });
    return readDurableWorkflowRunLifecycle(repoStore, deploymentAddress, runId);
  }

  app.post(
    "/deployments",
    requireGrant("workflow:*", "create"),
    describeRoute({
      tags: ["Workflows"],
      summary: "Deploy a workflow",
      description:
        "Installs, gates, and freezes a code-sourced workflow definition from its `source`/`entry`, reusing a validated probe for an unchanged source revision under the current internal probe cache version, then creates a pending provisioned deployment. Provisioning continues asynchronously; the response returns the deployment record. An optional `stepState` map starts agent steps from state exported off any earlier run, keyed by the ids of the workflow's top-level agent steps, or by `<section>.<step>` for an agent step in the inline body of a top-level onTrigger section, such as `section.reply`, each with a URL-encoded form of at most 255 bytes; each step starts from its snapshot until it has committed state of its own. A snapshot continues only on the model that produced it: the Hub refuses one with an assistant turn from any model other than the one the step is pinned to, or with one that records no model, since it does not convert a conversation between models. It closes tool calls left without a result, turns safety-rating blocks into text, and drops assistant turns with no content. It refuses a snapshot whose tool results do not follow their calls, or that repeats a tool call or a tool result, and one that carries a reply thread: an imported step starts without one, so it replies only to senders that mailed its own deployment. It also refuses a snapshot with a system turn, since an imported step keeps the system prompt its deployment approved, and one with a key the snapshot format does not declare. It refuses a key that names a step in a loop body, a map item, a step more than one level down, a section that is not an onTrigger step, a step in a `{ ref }` body, or a body step that is not an agent step. A body step's snapshot must come from the model the body step is pinned to. A conversation exported from a top-level step can be imported at a body step, so a deployment rewritten as an onTrigger section keeps its conversation. The body is limited to 44 MiB.",
      responses: {
        201: jsonResponse(
          "Workflow deployment accepted for provisioning",
          WorkflowDeploymentResponse,
        ),
        400: jsonResponse(
          "Request body invalid, including step state that carries a number JSON cannot represent, nests deeper than 64 levels, or has a mailboxUidNext above 2147483648",
          ErrorResponse,
        ),
        403: jsonResponse(
          "Caller lacks the read grant on the definition asset",
          ErrorResponse,
        ),
        404: jsonResponse("Definition asset not found", ErrorResponse),
        409: jsonResponse(
          "Asset kind does not match the source's package format, workflow definition, source offering chain, or stored tenant config invalid, step state names a step that is not a top-level agent step of the workflow or an agent step in a top-level onTrigger section's inline body, or cannot seed the step it names, workflow provisioning unavailable, or provisioner selection failed",
          ErrorResponse,
        ),
        413: jsonResponse("Request body too large", ErrorResponse),
        500: jsonResponse(
          "Deployment projection row missing after preparation, or imported step state could not be stored",
          ErrorResponse,
        ),
        502: jsonResponse("Sidecar unavailable", ErrorResponse),
      },
    }),
    // Imported step state makes the body client-sized, so it takes the bound
    // the routes that carry mail bodies do.
    bodyLimit({
      maxSize: MAX_MAIL_BODY_BYTES,
      onError: (c) =>
        errorResponse(
          c,
          "payload_too_large",
          "Request body exceeds the maximum allowed size",
        ),
    }),
    // ArkType prints the values it rejects, even while it validates a
    // union, and printing recurses once per level of nesting. Step state
    // nested past its limit is rejected by that limit before the validator
    // sees it. A body that does not parse is the validator's to report.
    createMiddleware(async (c, next) => {
      let body: unknown;
      try {
        body = await c.req.json();
      } catch {
        return next();
      }
      const unstorable = findUnstorableStepState(
        typeof body === "object" && body !== null && "stepState" in body
          ? body.stepState
          : undefined,
      );
      if (unstorable !== null) {
        return errorResponse(
          c,
          "invalid_request",
          `stepState must be ${unstorable.expected} (was ${unstorable.actual})`,
        );
      }
      return next();
    }),
    // The default rejection echoes the body, and each issue's own message
    // ends with the value it rejects; either can be as large as the body
    // limit allows. The rejection names the first issues' fields and what
    // each must be, bounded by MAX_REPORTED_ISSUES and
    // MAX_REPORTED_PATH_LENGTH.
    validator("json", DeployWorkflow, (result, c) => {
      if (!result.success) {
        const reported = result.error
          .slice(0, MAX_REPORTED_ISSUES)
          .map((issue) =>
            issue instanceof ArkError
              ? `${issue.path.length === 0 ? "" : `${reportedPath(issue.path)} `}must be ${issue.expected}`
              : "request body is invalid",
          );
        const unreported = result.error.length - reported.length;
        if (unreported > 0) reported.push(`and ${String(unreported)} more`);
        return errorResponse(c, "invalid_request", reported.join("; "));
      }
    }),
    async (c) => {
      const tenant = c.get("tenant");
      const body = c.req.valid("json");

      // The deployment anchors its frozen `workflow_definition` to the asset
      // it sources from, whichever kind the package format lives in. A
      // registry-sourced deploy has no backing asset for the definition, so
      // this route does not support it yet.
      if (body.source.kind !== "asset") {
        return errorResponse(
          c,
          "unsupported_source",
          "Registry-sourced workflow deploys are not yet supported on this route",
        );
      }
      const definitionAssetId = body.source.assetId;

      const denied = await denyUnlessBodyGrant({
        c,
        authorizeGrant,
        resource: `asset:${definitionAssetId}`,
        action: "read",
      });
      if (denied !== null) {
        return denied;
      }

      const assetRow = await db.query.asset.findFirst({
        where: and(
          eq(asset.id, definitionAssetId),
          eq(asset.tenantId, tenant.id),
        ),
      });
      if (!assetRow) {
        return errorResponse(c, "not_found", "Definition asset not found");
      }
      const expectedKind = workflowSourceRepoKind(body.source);
      if (assetRow.kind !== expectedKind) {
        return errorResponse(
          c,
          "asset_kind_mismatch",
          `A ${body.source.package.format}-format workflow source must name a ${expectedKind} asset; ${assetRow.id} is a ${assetRow.kind} asset`,
        );
      }

      if (workflowAllocationService === undefined) {
        return errorResponse(
          c,
          "workflow_provisioning_unavailable",
          "Workflow provisioning is not configured on this Hub",
        );
      }

      const anchorRunId = generateId("workflowRun");
      const sessionId = generateId("session");

      let deployedId: string;
      let deploymentStatus: WorkflowDeploymentStatus;
      try {
        const prepared =
          await workflowAllocationService.prepareProvisionedDeployment({
            tenantId: tenant.id,
            anchorRunId,
            deploymentDomain: tenant.domain,
            source: body.source,
            entry: body.entry,
            ...(body.pin !== undefined ? { pin: body.pin } : {}),
            definitionAssetId: assetRow.id,
            sessionId,
            sourceAuthorityPrincipalId: c.get("principal").id,
            sourceOfferingIds: body.sourceOfferingIds,
            defaultSourceOfferingId: body.defaultSourceOfferingId,
            ...(body.stepState !== undefined
              ? { stepState: body.stepState }
              : {}),
          });
        deployedId = prepared.anchorRunId;
        deploymentStatus = prepared.status;
      } catch (err) {
        // An install/gate rejection or an unapproved/mis-ordered source chain
        // is a client/definition error, not a sidecar-reachability failure.
        if (err instanceof WorkflowDefinitionInvalidError) {
          return errorResponse(c, "invalid_workflow", err.message);
        }
        if (err instanceof TenantConfigInvalidError) {
          return tenantConfigErrorResponse(c, err);
        }
        if (err instanceof WorkflowProvisioningError) {
          // Imported state the Hub could not store is its own failure; every
          // other provisioning error is a conflict with this deployment.
          if (err.code === "step_state_unwritable") {
            return errorResponse(c, err.code, err.message);
          }
          return c.json(
            { error: { code: err.code, message: err.message } },
            409,
          );
        }
        return errorResponse(
          c,
          "sidecar_unavailable",
          err instanceof Error ? err.message : "Failed to deploy workflow",
        );
      }

      // The pending deployment was persisted; reading back the anchor run is
      // an internal persistence concern. The id is server-minted for this
      // request, so a missing row is an invariant violation, not a
      // sidecar-reachability failure, and must surface as a 500 rather than be
      // mislabeled 502. Keyed on the run id alone -- no tenant filter -- since
      // the id was just minted for this tenant's deploy.
      const [row] = await db
        .select({
          id: workflowRun.id,
          tenantId: workflowRun.tenantId,
          definitionAssetId: workflowDefinition.assetId,
          createdAt: workflowRun.createdAt,
        })
        .from(workflowRun)
        .innerJoin(
          workflowDefinition,
          eq(workflowRun.definitionId, workflowDefinition.id),
        )
        .where(eq(workflowRun.id, deployedId))
        .limit(1);
      if (!row) {
        return errorResponse(
          c,
          "anchor_run_missing",
          `anchor workflow_run ${deployedId} missing after deployment preparation`,
        );
      }
      return c.json(formatDeployment(row, deploymentStatus), 201);
    },
  );

  app.get(
    "/deployments",
    requireGrant("workflow:*", "read"),
    describeRoute({
      tags: ["Workflows"],
      summary: "List workflow deployments",
      description:
        "Lists the workflow deployments for the tenant, most recent first.",
      responses: {
        200: jsonResponse(
          "List of workflow deployments",
          WorkflowDeploymentResponse.array(),
        ),
      },
    }),
    async (c) => {
      const tenant = c.get("tenant");
      // List the deployments as their anchor runs -- the workflow_run whose id
      // equals its own deployment_id. There is deliberately NO run-status
      // filter: allocation lifecycle is separate from run execution status.
      // Deployments without an allocation row retain the legacy "deployed"
      // projection; provisioned deployments derive their public lifecycle from
      // the allocation joined below. The `id = deployment_id`
      // predicate (with the explicit non-null, matching
      // deploymentAnchorRunExists) is the anchor-run identity; child and
      // folded runs never satisfy it.
      const rows = await db
        .select({
          id: workflowRun.id,
          tenantId: workflowRun.tenantId,
          definitionAssetId: workflowDefinition.assetId,
          createdAt: workflowRun.createdAt,
          allocationStatus: sidecarAllocation.status,
          allocationNextAttemptAt: sidecarAllocation.nextAttemptAt,
        })
        .from(workflowRun)
        .innerJoin(
          workflowDefinition,
          eq(workflowRun.definitionId, workflowDefinition.id),
        )
        .leftJoin(
          sidecarAllocation,
          eq(sidecarAllocation.anchorRunId, workflowRun.id),
        )
        .where(
          and(
            eq(workflowRun.tenantId, tenant.id),
            eq(workflowRun.id, workflowRun.anchorRunId),
            isNotNull(workflowRun.anchorRunId),
          ),
        )
        .orderBy(desc(workflowRun.createdAt));
      return c.json(rows.map((row) => formatDeployment(row)));
    },
  );

  app.post(
    "/:runId/signals",
    requireGrant(idResource("workflow-run", "runId"), "manage"),
    describeRoute({
      tags: ["Workflows"],
      summary: "Deliver a signal to a workflow run",
      description: `Delivers a caller-supplied, stable signal to the named run of a workflow deployment. The signalId must be supplied by the caller; the run state machine dedups on it. A signalId may not start with "${DELIVERY_KEY_PREFIX}", which is reserved for mail delivery keys. An onTrigger body await is addressed by correlationId from that relay's SignalAwaited together with the author signalName. Omit correlationId to address a name-FIFO await, such as a loop or a top-level gate.`,
      responses: {
        202: {
          description: "Signal accepted for delivery",
        },
        400: jsonResponse(
          `Reserved signal name, a signalId with the reserved ${DELIVERY_KEY_PREFIX} prefix, or a runId that is not the deployment's addressable run`,
          ErrorResponse,
        ),
        404: jsonResponse("Workflow deployment not found", ErrorResponse),
        409: jsonResponse(
          "Workflow run has not started, is terminal, its deployment allocation is no longer active, or the signalId conflicts with a previously accepted payload or with the Message-ID of mail queued for the run",
          ErrorResponse,
        ),
        502: jsonResponse("Sidecar unavailable", ErrorResponse),
        503: jsonResponse(
          "Durable workflow dispatch unavailable",
          ErrorResponse,
        ),
      },
    }),
    validator("json", DeliverSignal),
    async (c) => {
      const tenant = c.get("tenant");
      const anchorRunId = c.req.param("runId");
      const body = c.req.valid("json");
      const agentAddress = deriveRunAddress({
        runId: anchorRunId,
        domain: tenant.domain,
      });
      const runId = deriveWorkflowRunId(agentAddress);
      const signalRun = alias(workflowRun, "signal_top_level_run");

      const [deployment] = await db
        .select({
          allocationId: sidecarAllocation.id,
          allocationStatus: sidecarAllocation.status,
          anchorStatus: workflowRun.status,
          runStatus: signalRun.status,
        })
        .from(workflowRun)
        .leftJoin(
          sidecarAllocation,
          eq(sidecarAllocation.anchorRunId, workflowRun.id),
        )
        .leftJoin(
          signalRun,
          and(
            eq(signalRun.id, runId),
            eq(signalRun.anchorRunId, workflowRun.id),
          ),
        )
        .where(
          and(
            eq(workflowRun.id, anchorRunId),
            eq(workflowRun.tenantId, tenant.id),
            isNotNull(workflowRun.anchorRunId),
          ),
        )
        .limit(1);
      if (deployment === undefined) {
        return errorResponse(c, "not_found", "Workflow deployment not found");
      }

      // A reserved control-plane channel name (`signalName(correlationId)`) is
      // the hub's own approval/input plane. Delivering on it through this route
      // would let a caller answer a pending approval directly -- bypassing the
      // approval co-write and its authorization -- so reject it. Author signals
      // to a workflow use free-form names.
      if (correlationIdFromSignalName(body.signalName) !== undefined) {
        return errorResponse(
          c,
          "reserved_signal_name",
          "signalName names a reserved control-plane channel; deliver author-named signals only",
        );
      }

      // The prefix is reserved for mail delivery keys (`deriveDeliveryKey`),
      // so a caller's signalId never equals one.
      if (body.signalId.startsWith(DELIVERY_KEY_PREFIX)) {
        return errorResponse(
          c,
          "reserved_signal_id",
          `signalId may not start with "${DELIVERY_KEY_PREFIX}"; that prefix is reserved for mail delivery keys`,
        );
      }

      // Only the deployment's single addressable run may be signaled. A
      // synthetic body-child run id (or any other id) is not addressable: a
      // signal for a section body is delivered to the parent deployment run and
      // relayed down by the runtime, never addressed to the child directly.
      if (body.runId !== runId) {
        return errorResponse(
          c,
          "unaddressable_run",
          "runId is not the addressable run of this deployment",
        );
      }

      const durableLifecycle = await readRunLifecycle(
        anchorRunId,
        tenant.domain,
        runId,
      );

      if (
        !isLiveWorkflowRunStatus(deployment.anchorStatus) ||
        deployment.runStatus === null ||
        !isLiveWorkflowRunStatus(deployment.runStatus) ||
        durableLifecycle !== "live"
      ) {
        return errorResponse(
          c,
          "workflow_run_not_running",
          durableLifecycle !== "live"
            ? durableLifecycle === "terminal"
              ? "Workflow run is terminal"
              : "Workflow run has not started"
            : !isLiveWorkflowRunStatus(deployment.anchorStatus)
              ? `Workflow deployment is ${deployment.anchorStatus}`
              : deployment.runStatus === null
                ? "Workflow run has not started"
                : `Workflow run is ${deployment.runStatus}`,
        );
      }

      if (
        deployment.allocationStatus !== null &&
        !isSidecarAllocationDispatchable(deployment.allocationStatus)
      ) {
        return errorResponse(
          c,
          "deployment_unreachable",
          `Workflow deployment allocation is ${deployment.allocationStatus}`,
        );
      }

      const allocationId = deployment.allocationId;
      if (allocationId !== null) {
        if (workflowDispatch === undefined) {
          return errorResponse(
            c,
            "workflow_dispatch_unavailable",
            "Durable workflow dispatch is unavailable for this provisioned deployment",
          );
        }
        try {
          const enqueued = await db.transaction(async (tx) => {
            if (
              !(await lockDispatchableAllocation(tx, allocationId, anchorRunId))
            ) {
              return "allocation-unavailable" as const;
            }
            // Pack receipt moves the Git ref only while it holds this
            // allocation lock; it validates the pack before it takes the lock.
            // Read again after acquiring it so the preflight result cannot go
            // stale while this transaction waits behind a terminal pack.
            if (
              (await readRunLifecycle(anchorRunId, tenant.domain, runId)) !==
              "live"
            ) {
              return "run-not-running" as const;
            }
            if (
              (await lockWorkflowRunState(tx, anchorRunId, anchorRunId)) !==
              "running"
            ) {
              return "run-not-running" as const;
            }
            await workflowDispatch.service.enqueueSignal(
              {
                anchorRunId,
                signal: {
                  agentAddress,
                  runId: body.runId,
                  signalName: body.signalName,
                  signalId: body.signalId,
                  payload: body.payload ?? null,
                  ...(body.correlationId !== undefined
                    ? { correlationId: body.correlationId }
                    : {}),
                },
              },
              tx,
            );
            return "enqueued" as const;
          });
          if (enqueued !== "enqueued") {
            return c.json(
              {
                error: {
                  code:
                    enqueued === "run-not-running"
                      ? "workflow_run_not_running"
                      : "deployment_unreachable",
                  message:
                    enqueued === "run-not-running"
                      ? "Workflow run is no longer running"
                      : "Workflow deployment allocation is no longer active",
                },
              },
              409,
            );
          }
          // enqueueSignal may wake before the transaction commits.
          workflowDispatch.service.wake();
          return c.body(null, 202);
        } catch (error) {
          if (error instanceof WorkflowRunDispatchPayloadConflictError) {
            return errorResponse(
              c,
              "signal_id_conflict",
              "signalId has already been used with a different signal payload, or a mail queued for the run has it as its Message-ID",
            );
          }
          throw error;
        }
      }

      try {
        await sidecarRouter.sendSignalDeliver({
          agentAddress,
          runId: body.runId,
          signalName: body.signalName,
          signalId: body.signalId,
          payload: body.payload,
          ...(body.correlationId !== undefined
            ? { correlationId: body.correlationId }
            : {}),
        });
      } catch (err) {
        return errorResponse(
          c,
          "sidecar_unavailable",
          err instanceof Error
            ? err.message
            : "Failed to deliver signal to sidecar",
        );
      }

      return c.body(null, 202);
    },
  );

  app.post(
    "/:runId/mail",
    requireGrant(idResource("workflow-run", "runId"), "manage"),
    describeRoute({
      tags: ["Workflows"],
      summary: "Trigger a workflow run",
      description:
        "Delivers a fresh signed conversation message to the deployment's stable top-level run. The first accepted message fires that run; while it remains live, later messages may resume its onTrigger input. A terminal deployment run cannot be fired again. The returned messageId identifies this trigger occurrence. The body is either a message for the hub to sign with the caller's hub-held key (`content`, `attachments`), or a complete message the caller signed with its own key (`rawMessage`, base64). For `rawMessage`, the hub checks its routing headers (From, To, Cc, Bcc, Message-ID, Interchange-Type and Interchange-Tenant-ID) and its signature against the caller's recorded key, then relays the bytes it verified. A workflow run calls this route with its run token and posts a `rawMessage` it signed; it gets 400 `signed_mail_required` for a `content` body.",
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
          "The caller lacks `manage` on the deployment, (`insufficient_grants`) a delegator lacks a grant the definition requires, or (`mail_send_denied`) no `mail.send` grant of the caller allows mail to the deployment",
          ErrorResponse,
        ),
        404: jsonResponse("Workflow deployment not found", ErrorResponse),
        409: jsonResponse(
          "Deployment address is not routable, its allocation is no longer active, its top-level run is stopping or terminal, (`deployer_unavailable`) the definition has invoker-sourced grant requirements and the deployer is not recorded or no longer active, (`workflow_run_principal_inactive`) the first trigger finds the run principal suspended or deactivated, (`deployment_not_ready`) the first trigger arrives before the deployment's copy is deployed or while a new copy of it is being deployed, or (`message_id_conflict`) the caller already queued a caller-signed message with that Message-ID for the run with a different payload, or a signal for the run has it as its id",
          ErrorResponse,
        ),
        413: jsonResponse(
          "Request body exceeds the maximum allowed size",
          ErrorResponse,
        ),
        503: jsonResponse(
          "Durable workflow dispatch unavailable, or (`sender_key_unavailable`, with `Retry-After`) no signing key is recorded for the caller of a caller-signed message, as while a run's sidecar is replaced",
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
      const result = await triggerWorkflowRun({
        tenant: c.get("tenant"),
        principal: c.get("principal"),
        userName: c.get("user")?.name ?? null,
        anchorRunId: c.req.param("runId"),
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
    "/:runId/runs",
    requireGrant(idResource("workflow-run", "runId"), "read"),
    describeRoute({
      tags: ["Workflows"],
      summary: "List workflow runs",
      description:
        "Lists the run ids present in the deployment's workflow-run event log. Returns an empty list when no run has committed events yet.",
      responses: {
        200: jsonResponse("List of run ids", WorkflowRunListResponse),
        404: jsonResponse("Workflow deployment not found", ErrorResponse),
      },
    }),
    async (c) => {
      const tenant = c.get("tenant");
      const anchorRunId = c.req.param("runId");

      if (!(await deploymentAnchorRunExists(db, anchorRunId, tenant.id))) {
        return errorResponse(c, "not_found", "Workflow deployment not found");
      }

      const runIds = await runReader.listRunIds(
        workflowRunRepoId(anchorRunId, tenant.domain),
        WORKFLOW_RUN_REF,
      );
      return c.json({ runIds });
    },
  );

  app.get(
    "/:runId/runs/:eventRunId/events",
    requireGrant(idResource("workflow-run", "runId"), "read"),
    describeRoute({
      tags: ["Workflows"],
      summary: "Read a workflow run's event log",
      description:
        "Returns the seq-ordered event projection (RunStarted, StepStarted, StepCompleted, SignalAwaited, RunCompleted, etc.) for a single run. The full event log is returned in ascending seq order; an unknown run returns an empty list.",
      responses: {
        200: jsonResponse("Seq-ordered run events", WorkflowRunEventsResponse),
        404: jsonResponse("Workflow deployment not found", ErrorResponse),
      },
    }),
    async (c) => {
      const tenant = c.get("tenant");
      const anchorRunId = c.req.param("runId");
      const runId = c.req.param("eventRunId");

      if (!(await deploymentAnchorRunExists(db, anchorRunId, tenant.id))) {
        return errorResponse(c, "not_found", "Workflow deployment not found");
      }

      // The inner :eventRunId is not independently tenant-checked, and does
      // not need to be: the events repo is addressed by the tenant-verified
      // run id and the caller's own tenant.domain, so an event run id only
      // selects within this tenant's deployment repo -- it cannot reach
      // another tenant's runs.
      const events = await runReader.readRunEvents(
        workflowRunRepoId(anchorRunId, tenant.domain),
        WORKFLOW_RUN_REF,
        runId,
      );
      return c.json({ runId, events: events.map(formatRunEvent) });
    },
  );

  return app;
}
