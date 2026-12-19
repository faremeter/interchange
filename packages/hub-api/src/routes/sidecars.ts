import { and } from "drizzle-orm";
import type { Context } from "hono";
import { Hono } from "hono";
import { describeRoute, validator } from "hono-openapi";

import {
  visibleRegisteredSidecars,
  type DB,
  type RegisteringCustodian,
} from "@intx/db";
import { sidecar } from "@intx/db/schema";
import {
  sidecarRegistrationAction,
  type SidecarRegistrationService,
} from "@intx/hub-sessions";
import { getLogger } from "@intx/log";
import {
  ErrorResponse,
  paginatedSchema,
  RegisteredSidecarSummary,
  RegisterSidecarRequest,
  SidecarAdapterManifestResponse,
  SidecarRegistrationResponse,
} from "@intx/types";

import type { TenantEnv } from "../context";
import { errorResponse } from "../error-response";
import { ts } from "../format";
import { denyUnlessBodyGrant, type AuthorizeGrant } from "../middleware/grant";
import { jsonResponse } from "../openapi";
import {
  cursorCondition,
  pageOrder,
  pageParameters,
  paginatedResponse,
  parsePageParams,
} from "../pagination";

const log = getLogger(["hub", "sidecar-registration"]);

export type CreateSidecarRoutesDeps = {
  db: DB["db"];
  sidecarRegistrationService: SidecarRegistrationService;
  authorizeGrant: AuthorizeGrant;
};

/**
 * Sidecars a tenant or a principal runs themselves. A caller who may create
 * sidecars sees their own, and one who may manage them every one in the
 * tenant.
 */
export function createSidecarRoutes({
  db,
  sidecarRegistrationService,
  authorizeGrant,
}: CreateSidecarRoutesDeps): Hono<TenantEnv> {
  const app = new Hono<TenantEnv>();

  // Null when the caller holds neither grant. A caller with `create` alone is
  // not refused, so only the `create` check logs its denial.
  const visibleTo = async (c: Context<TenantEnv>) => {
    const check = {
      principalId: c.get("principal").id,
      tenantId: c.get("tenant").id,
      resource: "sidecar:*",
      consumer: c.get("consumer"),
    };
    const manage = await authorizeGrant({
      ...check,
      action: "manage",
      quiet: true,
    });
    if (!manage && !(await authorizeGrant({ ...check, action: "create" })))
      return null;
    return {
      tenantId: check.tenantId,
      principalId: check.principalId,
      allInTenant: manage,
    };
  };
  const forbidden = (c: Context<TenantEnv>) =>
    errorResponse(
      c,
      "forbidden",
      "You do not have permission to perform this action",
    );

  app.post(
    "/",
    describeRoute({
      tags: ["Sidecars"],
      summary: "Register a sidecar",
      description:
        "Mints a sidecar identity for a machine the tenant or the caller runs. A personal sidecar requires a user principal and sidecar:* create; a tenant's requires sidecar:* manage, and a workflow run cannot register one. Registering is a trusted action: whoever controls the machine can use every credential secret and the run authority of the work placed on it. The Hub places work on it only when the deployment's placement hint asks for a registered sidecar, only work its custodian may run, and only while the caller stays active and keeps the grant. The token is returned exactly once.",
      responses: {
        201: jsonResponse("Sidecar registered", SidecarRegistrationResponse),
        400: jsonResponse("Validation error", ErrorResponse),
        403: jsonResponse(
          "Caller lacks the grant or may not register this sidecar",
          ErrorResponse,
        ),
      },
    }),
    validator("json", RegisterSidecarRequest),
    async (c) => {
      const tenantId = c.get("tenant").id;
      const principal = c.get("principal");
      const principalId = principal.id;
      const { custodian, labels = [] } = c.req.valid("json");
      // A personal sidecar runs on a machine one person controls; a run or an
      // agent controls none.
      if (custodian === "principal" && principal.kind !== "user")
        return errorResponse(
          c,
          "forbidden",
          "Only a user principal can register a personal sidecar",
        );
      // A run's grant may hold only for its consumer, which the later checks
      // of the registrar's grant cannot see.
      if (principal.kind === "workflow")
        return errorResponse(
          c,
          "forbidden",
          "A workflow run cannot register a sidecar",
        );
      const registering: RegisteringCustodian =
        custodian === "tenant"
          ? { kind: "tenant", tenantId }
          : { kind: "principal", tenantId, principalId };
      const denied = await denyUnlessBodyGrant({
        c,
        authorizeGrant,
        resource: "sidecar:*",
        action: sidecarRegistrationAction(registering),
      });
      if (denied !== null) return denied;
      const registration = await sidecarRegistrationService.register({
        custodian: registering,
        registeredByPrincipalId: principalId,
        labels,
      });
      log.info(
        "{principalId} registered {custodian} sidecar {sidecarId} in tenant {tenantId}",
        {
          principalId,
          custodian,
          sidecarId: registration.sidecarId,
          tenantId,
        },
      );
      return c.json(registration, 201);
    },
  );

  app.get(
    "/",
    describeRoute({
      tags: ["Sidecars"],
      summary: "List registered sidecars",
      description:
        "Lists the caller's own registered sidecars when the caller holds sidecar:* create, and every registered sidecar in the tenant, personal ones included, when the caller holds sidecar:* manage. Unregistered sidecars and tokens are never returned.",
      parameters: [...pageParameters],
      responses: {
        200: jsonResponse(
          "Registered sidecars",
          paginatedSchema(RegisteredSidecarSummary),
        ),
        403: jsonResponse(
          "Caller holds neither sidecar:* create nor manage",
          ErrorResponse,
        ),
      },
    }),
    async (c) => {
      const visibility = await visibleTo(c);
      if (visibility === null) return forbidden(c);
      const { limit, cursor } = parsePageParams({
        cursor: c.req.query("cursor"),
        limit: c.req.query("limit"),
      });
      const rows = await db.query.sidecar.findMany({
        columns: {
          id: true,
          custodianPrincipalId: true,
          labels: true,
          adapterManifestDigest: true,
          createdAt: true,
        },
        where: and(
          visibleRegisteredSidecars(visibility),
          ...(cursor
            ? [cursorCondition(sidecar.createdAt, sidecar.id, cursor)]
            : []),
        ),
        orderBy: pageOrder(sidecar.createdAt, sidecar.id),
        limit,
      });
      const summaries = await Promise.all(
        rows.map(
          async (row): Promise<RegisteredSidecarSummary> => ({
            sidecarId: row.id,
            custodian:
              row.custodianPrincipalId === null ? "tenant" : "principal",
            ...(row.custodianPrincipalId !== null
              ? { principalId: row.custodianPrincipalId }
              : {}),
            labels: row.labels,
            adapterManifestCurrent:
              await sidecarRegistrationService.loadsCurrentAdapterManifest(
                row.adapterManifestDigest,
              ),
            registeredAt: ts(row.createdAt),
          }),
        ),
      );
      return c.json(paginatedResponse(summaries, rows, limit));
    },
  );

  app.get(
    "/adapter-manifest",
    describeRoute({
      tags: ["Sidecars"],
      summary: "Read the adapter manifest registered sidecars load",
      description:
        "Returns the adapter manifest a registered sidecar must load to take work, the one registration returns. After the operator changes it, a sidecar takes no new work until it restarts with this one. Requires sidecar:* create or manage.",
      responses: {
        200: jsonResponse(
          "The Hub's current adapter manifest",
          SidecarAdapterManifestResponse,
        ),
        403: jsonResponse(
          "Caller holds neither sidecar:* create nor manage",
          ErrorResponse,
        ),
      },
    }),
    async (c) => {
      if ((await visibleTo(c)) === null) return forbidden(c);
      const { adapterManifest } = sidecarRegistrationService;
      return c.json(
        (adapterManifest !== undefined
          ? { adapterManifest }
          : {}) satisfies SidecarAdapterManifestResponse,
      );
    },
  );

  app.delete(
    "/:sidecarId",
    describeRoute({
      tags: ["Sidecars"],
      summary: "Unregister a sidecar",
      description:
        "Retires a registered sidecar the caller may list and ends the work on it as if the sidecar had stopped for good, without waiting for the machine to clean up. The Hub then refuses its token. Anything still running on the machine is its custodian's to stop.",
      responses: {
        204: { description: "Sidecar unregistered" },
        403: jsonResponse(
          "Caller holds neither sidecar:* create nor manage",
          ErrorResponse,
        ),
        404: jsonResponse("No such sidecar the caller may list", ErrorResponse),
      },
    }),
    async (c) => {
      const sidecarId = c.req.param("sidecarId");
      const visibility = await visibleTo(c);
      if (visibility === null) return forbidden(c);
      // A sidecar the caller may not list answers like a missing one, so the
      // route does not reveal which ids exist.
      if (
        !(await sidecarRegistrationService.unregister({
          sidecarId,
          ...visibility,
        }))
      )
        return errorResponse(c, "not_found", "Sidecar not found");
      log.info("{principalId} unregistered sidecar {sidecarId}", {
        principalId: visibility.principalId,
        sidecarId,
      });
      return c.body(null, 204);
    },
  );

  return app;
}
