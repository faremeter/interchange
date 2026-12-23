import { eq, ne, and } from "drizzle-orm";
import { Hono } from "hono";
import { describeRoute, validator } from "hono-openapi";

import {
  principal,
  principalRole,
  role,
  user,
  workflowRun,
} from "@intx/db/schema";
import {
  createPrincipalStore,
  deleteRunTokensForPrincipals,
  isReferencedRowViolation,
  lockPersonalSidecars,
  parsePrincipalRow,
} from "@intx/db";
import type { DB, GrantStoreFactory, PrincipalKeyStore } from "@intx/db";
import type { SidecarRouter } from "@intx/hub-sessions";
import {
  PrincipalResponse,
  ErrorResponse,
  UpdatePrincipal,
  InviteMember,
  paginatedSchema,
} from "@intx/types";

import type { TenantEnv } from "../context";
import { errorResponse } from "../error-response";
import { findUserPrincipal } from "../principal-lookup";
import { ts } from "../format";
import { generateId } from "@intx/hub-common";
import { idResource } from "../middleware/grant";
import type { RequireGrant } from "../middleware/grant";
import { resolveWorkflowPrincipalLabels } from "./workflow-principal-name";
import {
  changeDelegatorGrants,
  findDelegatedAnchorRunIds,
} from "../run-delegated-grants";
import { lockTenantRunDelegatedGrants } from "../run-grant-materialization";
import {
  parsePageParams,
  cursorCondition,
  pageOrder,
  paginatedResponse,
  pageParameters,
} from "../pagination";
import { jsonResponse } from "../openapi";

type ResolvedIdentity = { displayName: string; email?: string };

function formatPrincipal(
  row: typeof principal.$inferSelect,
  roles: { id: string; name: string }[],
  identity?: ResolvedIdentity,
) {
  const parsed = parsePrincipalRow(row);
  return {
    id: parsed.id,
    tenantId: parsed.tenantId,
    kind: parsed.kind,
    refId: parsed.refId,
    displayName: identity?.displayName ?? parsed.refId,
    ...(identity?.email ? { email: identity.email } : {}),
    status: parsed.status,
    roles,
    createdAt: ts(parsed.createdAt),
    updatedAt: ts(parsed.updatedAt),
  };
}

async function resolveIdentities(
  db: DB["db"],
  principals: (typeof principal.$inferSelect)[],
): Promise<Map<string, ResolvedIdentity>> {
  const identities = new Map<string, ResolvedIdentity>();

  const userRefIds = principals
    .filter((p) => p.kind === "user")
    .map((p) => p.refId);
  const workflowRefIds = principals
    .filter((p) => p.kind === "workflow")
    .map((p) => p.refId);

  if (userRefIds.length > 0) {
    const users = await db.query.user.findMany({
      where: (u, { inArray }) => inArray(u.id, userRefIds),
    });
    for (const u of users) {
      identities.set(u.id, { displayName: u.name, email: u.email });
    }
  }

  if (workflowRefIds.length > 0) {
    const wfNames = await resolveWorkflowPrincipalLabels(db, workflowRefIds);
    for (const [refId, displayName] of wfNames) {
      identities.set(refId, { displayName });
    }
  }

  return identities;
}

async function loadRolesForPrincipal(db: DB["db"], principalId: string) {
  const assignments = await db.query.principalRole.findMany({
    where: eq(principalRole.principalId, principalId),
  });
  if (assignments.length === 0) return [];

  const roleIds = assignments.map((a) => a.roleId);
  const roles = await db.query.role.findMany({
    where: (r, { inArray }) => inArray(r.id, roleIds),
  });
  return roles.map((r) => ({ id: r.id, name: r.name }));
}

export type CreatePrincipalRoutesDeps = {
  db: DB["db"];
  requireGrant: RequireGrant;
  grantStoreFor: GrantStoreFactory;
  sidecarRouter: Pick<SidecarRouter, "sendRunGrants" | "disconnectSidecar">;
};

// A run principal whose run still exists cannot be removed: the run names it
// by `refId`, and it holds the deployment's signing key.
class RunPrincipalReferencedError extends Error {
  constructor() {
    super("Principal is still referenced by its run");
    this.name = "RunPrincipalReferencedError";
  }
}

// Deleting a principal deletes their sidecars, and a probe on one would lose
// it.
class PersonalSidecarProbingError extends Error {
  constructor() {
    super(
      "A probe is running on the principal's sidecar; retry once it finishes",
    );
    this.name = "PersonalSidecarProbingError";
  }
}

export function createPrincipalRoutes({
  db,
  requireGrant,
  grantStoreFor,
  sidecarRouter,
}: CreatePrincipalRoutesDeps): Hono<TenantEnv> {
  const app = new Hono<TenantEnv>();
  const delegatorDeps = { db, grantStoreFor, sidecarRouter };

  app.get(
    "/",
    requireGrant("principal:*", "read"),
    describeRoute({
      tags: ["Principals"],
      summary: "List principals in the tenant",
      description:
        "Lists all principals (users, agents, and workflow runs) in the tenant. Filterable by kind and status.",
      parameters: [
        {
          name: "kind",
          in: "query",
          schema: { type: "string", enum: ["user", "agent", "workflow"] },
        },
        {
          name: "status",
          in: "query",
          schema: {
            type: "string",
            enum: ["active", "suspended", "invited", "deactivated"],
          },
        },
        ...pageParameters,
      ],
      responses: {
        200: jsonResponse(
          "List of principals",
          paginatedSchema(PrincipalResponse),
        ),
      },
    }),
    async (c) => {
      const tenantCtx = c.get("tenant");
      const kind = c.req.query("kind");
      const status = c.req.query("status");
      const { limit, cursor } = parsePageParams({
        cursor: c.req.query("cursor"),
        limit: c.req.query("limit"),
      });

      const conditions = [eq(principal.tenantId, tenantCtx.id)];
      if (kind === "user" || kind === "agent" || kind === "workflow") {
        conditions.push(eq(principal.kind, kind));
      }
      if (
        status === "active" ||
        status === "suspended" ||
        status === "invited" ||
        status === "deactivated"
      ) {
        conditions.push(eq(principal.status, status));
      } else {
        // Exclude deactivated principals by default
        conditions.push(ne(principal.status, "deactivated"));
      }
      if (cursor) {
        conditions.push(
          cursorCondition(principal.createdAt, principal.id, cursor),
        );
      }

      const rows = await db.query.principal.findMany({
        where: and(...conditions),
        orderBy: pageOrder(principal.createdAt, principal.id),
        limit,
      });

      const allAssignments =
        rows.length > 0
          ? await db.query.principalRole.findMany({
              where: (pr, { inArray }) =>
                inArray(
                  pr.principalId,
                  rows.map((p) => p.id),
                ),
            })
          : [];

      const roleIds = [...new Set(allAssignments.map((a) => a.roleId))];
      const roles =
        roleIds.length > 0
          ? await db.query.role.findMany({
              where: (r, { inArray }) => inArray(r.id, roleIds),
            })
          : [];
      const roleMap = new Map(roles.map((r) => [r.id, r]));

      const rolesByPrincipal = new Map<
        string,
        { id: string; name: string }[]
      >();
      for (const a of allAssignments) {
        const r = roleMap.get(a.roleId);
        if (!r) continue;
        const list = rolesByPrincipal.get(a.principalId) ?? [];
        list.push({ id: r.id, name: r.name });
        rolesByPrincipal.set(a.principalId, list);
      }

      const identities = await resolveIdentities(db, rows);

      const items = rows.map((p) =>
        formatPrincipal(
          p,
          rolesByPrincipal.get(p.id) ?? [],
          identities.get(p.refId),
        ),
      );

      return c.json(paginatedResponse(items, rows, limit));
    },
  );

  app.get(
    "/:principalId",
    requireGrant(idResource("principal", "principalId"), "read"),
    describeRoute({
      tags: ["Principals"],
      summary: "Get principal details",
      description:
        "Returns principal details including kind, status, assigned roles, and effective grants.",
      responses: {
        200: jsonResponse("Principal details", PrincipalResponse),
        404: jsonResponse("Principal not found", ErrorResponse),
      },
    }),
    async (c) => {
      const tenantCtx = c.get("tenant");
      const principalId = c.req.param("principalId");

      const row = await db.query.principal.findFirst({
        where: and(
          eq(principal.id, principalId),
          eq(principal.tenantId, tenantCtx.id),
        ),
      });

      if (!row) {
        return errorResponse(c, "not_found", "Principal not found");
      }

      const roles = await loadRolesForPrincipal(db, principalId);
      const identities = await resolveIdentities(db, [row]);
      return c.json(formatPrincipal(row, roles, identities.get(row.refId)));
    },
  );

  app.patch(
    "/:principalId",
    requireGrant(idResource("principal", "principalId"), "manage"),
    describeRoute({
      tags: ["Principals"],
      summary: "Update principal status",
      description: "Activate, suspend, or deactivate a principal.",
      responses: {
        200: jsonResponse("Principal updated", PrincipalResponse),
        403: jsonResponse("Insufficient grants", ErrorResponse),
      },
    }),
    validator("json", UpdatePrincipal),
    async (c) => {
      const tenantCtx = c.get("tenant");
      const principalId = c.req.param("principalId");
      const body = c.req.valid("json");

      // Deactivating a principal also deletes its run tokens, in the same
      // transaction, so reactivating it cannot bring a token back. A deployer
      // that is not active delegates nothing, so the runs it deployed or that
      // act for it are re-derived.
      const updated = await changeDelegatorGrants(
        delegatorDeps,
        tenantCtx.id,
        async (tx) => {
          const [row] = await tx
            .update(principal)
            .set({ status: body.status, updatedAt: new Date() })
            .where(
              and(
                eq(principal.id, principalId),
                eq(principal.tenantId, tenantCtx.id),
              ),
            )
            .returning();
          if (row !== undefined && body.status === "deactivated") {
            await deleteRunTokensForPrincipals(tx, [row.id]);
          }
          return {
            value: row,
            principalIds: row === undefined ? [] : [row.id],
          };
        },
      );

      if (!updated) {
        return errorResponse(c, "not_found", "Principal not found");
      }

      const roles = await loadRolesForPrincipal(db, principalId);
      const identities = await resolveIdentities(db, [updated]);
      return c.json(
        formatPrincipal(updated, roles, identities.get(updated.refId)),
      );
    },
  );

  app.delete(
    "/:principalId",
    requireGrant(idResource("principal", "principalId"), "manage"),
    describeRoute({
      tags: ["Principals"],
      summary: "Remove principal from tenant",
      description:
        "Removes a principal from the tenant, and deletes the sidecars registered as theirs.",
      responses: {
        204: {
          description: "Principal removed",
        },
        403: jsonResponse("Insufficient grants", ErrorResponse),
        409: jsonResponse(
          "Principal is still referenced, or a probe is running on their sidecar",
          ErrorResponse,
        ),
      },
    }),
    async (c) => {
      const tenantCtx = c.get("tenant");
      const principalId = c.req.param("principalId");

      // Two invariants, each owned by one layer:
      //   - Existence within the tenant is owned by the delete's WHERE clause
      //     (`id` AND `tenantId`). authz cannot own it: the resource string
      //     `principal:{id}` is opaque, so a wildcard grant matches an id in any
      //     tenant. A foreign or unknown id matches zero rows -> 404, disclosing
      //     nothing across the tenant boundary.
      //   - "Cannot delete a principal a row still references" is owned by the
      //     foreign keys that point at principal.id. The handler does not query
      //     those dependents. A credential pre-check would miss
      //     agent_session.principal_id (NO ACTION),
      //     workflow_run_launch_spec.source_authority_principal_id (restrict),
      //     workflow_run_launch_spec.acting_for_principal_id (restrict),
      //     and workflow_definition.creator_principal_id (NO ACTION). The delete
      //     fires a violation only for a row actually being deleted, so the
      //     catch maps it to a 409 instead of a 500. A run principal is the
      //     exception: its run names it by `refId`, which no foreign key
      //     covers, and it holds the deployment's signing key. The handler
      //     refuses it with the same 409 while its run exists.
      // Grants, role assignments, principal keys and the principal's own
      // sidecars cascade from the principal. An asset it created loses its
      // creator, so the runs that delegate from it as creator are found
      // before the delete and re-derived after it. The violation aborts the
      // transaction, so it is mapped outside it.
      let deleted;
      try {
        deleted = await changeDelegatorGrants(
          delegatorDeps,
          tenantCtx.id,
          async (tx) => {
            const [run] = await tx
              .select({ id: workflowRun.id })
              .from(principal)
              .innerJoin(
                workflowRun,
                and(
                  eq(workflowRun.id, principal.refId),
                  eq(workflowRun.tenantId, principal.tenantId),
                ),
              )
              .where(
                and(
                  eq(principal.id, principalId),
                  eq(principal.tenantId, tenantCtx.id),
                  eq(principal.kind, "workflow"),
                ),
              )
              .limit(1);
            if (run !== undefined) throw new RunPrincipalReferencedError();
            const sidecarIds = await lockPersonalSidecars(tx, {
              tenantId: tenantCtx.id,
              principalId,
            });
            if (sidecarIds === null) throw new PersonalSidecarProbingError();
            const anchorRunIds = await findDelegatedAnchorRunIds(
              tx,
              tenantCtx.id,
              [principalId],
            );
            const rows = await tx
              .delete(principal)
              .where(
                and(
                  eq(principal.id, principalId),
                  eq(principal.tenantId, tenantCtx.id),
                ),
              )
              .returning();
            return {
              value: { rows, sidecarIds },
              principalIds: [],
              anchorRunIds: rows.length === 0 ? [] : anchorRunIds,
            };
          },
        );
      } catch (err) {
        if (err instanceof PersonalSidecarProbingError) {
          return errorResponse(c, "conflict", err.message);
        }
        if (
          !(err instanceof RunPrincipalReferencedError) &&
          !isReferencedRowViolation(err)
        ) {
          throw err;
        }
        return errorResponse(c, "conflict", "Principal is still referenced");
      }

      if (deleted.rows.length === 0) {
        return errorResponse(c, "not_found", "Principal not found");
      }
      // Other Hubs close theirs at their next revocation sweep.
      for (const sidecarId of deleted.sidecarIds) {
        sidecarRouter.disconnectSidecar(sidecarId);
      }

      return c.body(null, 204);
    },
  );

  return app;
}

// Invite is mounted separately at ../members/invite in app.ts
export type CreateInviteRoutesDeps = {
  db: DB["db"];
  principalKeyStore: PrincipalKeyStore;
  requireGrant: RequireGrant;
};

export function createInviteRoutes({
  db,
  principalKeyStore,
  requireGrant,
}: CreateInviteRoutesDeps): Hono<TenantEnv> {
  const inviteApp = new Hono<TenantEnv>();
  const principalStore = createPrincipalStore(db, principalKeyStore);

  inviteApp.post(
    "/",
    requireGrant("principal:*", "create"),
    describeRoute({
      tags: ["Principals"],
      summary: "Invite a user to the tenant",
      description:
        "Invites a user by email. Creates a principal with invited status and optionally assigns a role.",
      responses: {
        201: jsonResponse("Invitation sent", PrincipalResponse),
        400: jsonResponse("Validation error", ErrorResponse),
      },
    }),
    validator("json", InviteMember),
    async (c) => {
      const tenantCtx = c.get("tenant");
      const body = c.req.valid("json");

      const invitedUser = await db.query.user.findFirst({
        where: eq(user.email, body.email),
      });

      if (!invitedUser) {
        return errorResponse(c, "not_found", "No user found with that email");
      }

      const existing = await findUserPrincipal(db, {
        tenantId: tenantCtx.id,
        userId: invitedUser.id,
      });

      if (existing) {
        return errorResponse(
          c,
          "conflict",
          "User is already a member of this tenant",
        );
      }

      const now = new Date();

      const roleRow = body.roleId
        ? await db.query.role.findFirst({
            where: and(
              eq(role.id, body.roleId),
              eq(role.tenantId, tenantCtx.id),
            ),
          })
        : undefined;

      const row = await db.transaction(async (tx) => {
        // A new principal delegates to no run, so nothing is re-derived. The
        // tenant lock still orders the role assignment with a role delete,
        // which checks for members under the same lock.
        await lockTenantRunDelegatedGrants(tx, tenantCtx.id);
        const invited = await principalStore.create(
          {
            id: generateId("principal"),
            tenantId: tenantCtx.id,
            kind: "user",
            refId: invitedUser.id,
            status: "invited",
            createdAt: now,
            updatedAt: now,
          },
          tx,
        );
        if (roleRow) {
          await tx.insert(principalRole).values({
            principalId: invited.id,
            roleId: roleRow.id,
            createdAt: now,
          });
        }
        return invited;
      });

      const roles: { id: string; name: string }[] = roleRow
        ? [{ id: roleRow.id, name: roleRow.name }]
        : [];

      const identity: ResolvedIdentity = {
        displayName: invitedUser.name,
        email: invitedUser.email,
      };
      return c.json(formatPrincipal(row, roles, identity), 201);
    },
  );

  return inviteApp;
}
