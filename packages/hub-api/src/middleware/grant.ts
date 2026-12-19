import { createMiddleware } from "hono/factory";
import type { Context, MiddlewareHandler } from "hono";

import { authorize } from "@intx/authz";
import { getLogger } from "@intx/log";
import type { ConditionRegistry, GrantStore } from "@intx/types/authz";

import type { TenantEnv } from "../context";
import { errorResponse } from "../error-response";

const log = getLogger(["hub", "middleware", "grant"]);

type ResourceFn = (c: {
  param: (name: string) => string | undefined;
  tenantId: string;
}) => string;

/**
 * Closure-bound grant-check middleware factory returned by
 * `createRequireGrant`. Returns a Hono middleware that authorizes the
 * current principal against the given resource and action. The function
 * form of `resource` is intended to be `idResource(...)` or
 * `requestTenantResource`.
 */
export type RequireGrant = (
  resource: string | ResourceFn,
  action: string,
) => MiddlewareHandler<TenantEnv>;

export type CreateRequireGrantDeps = {
  grantStore: GrantStore;
  conditionRegistry: ConditionRegistry;
};

export type AuthorizeGrantCheck = {
  principalId: string;
  tenantId: string;
  resource: string;
  action: string;
  /**
   * The run-token consumer, or `undefined` for a caller that is not one; see
   * `TenantEnv`. Required so that no request-driven check can forget it: a
   * check without the consumer would skip a `{tool}`-scoped deny grant.
   */
  consumer: string | undefined;
  /** Skips the denial log, for a check whose denial does not refuse the request. */
  quiet?: boolean;
};

/**
 * Bound grant check for a caller that names the principal and tenant itself,
 * such as a route whose tenant comes from the request body rather than the
 * path. Logs a denial unless `quiet` and returns whether the grant allows
 * the action.
 */
export type AuthorizeGrant = (check: AuthorizeGrantCheck) => Promise<boolean>;

export function createAuthorizeGrant({
  grantStore,
  conditionRegistry,
}: CreateRequireGrantDeps): AuthorizeGrant {
  return async function authorizeGrant({
    principalId,
    tenantId,
    resource,
    action,
    consumer,
    quiet = false,
  }) {
    const result = await authorize(
      grantStore,
      principalId,
      tenantId,
      resource,
      action,
      {
        conditions: conditionRegistry,
        ...(consumer !== undefined ? { consumer } : {}),
      },
    );
    if (result.effect === "allow") return true;
    if (quiet) return false;

    log.info(
      "Authorization denied for {principalId}: {resource} {action} -> {effect}",
      {
        principalId,
        tenantId,
        resource,
        action,
        consumer: consumer ?? null,
        effect: result.effect ?? "no_match",
        resolvedBy: result.resolvedBy?.id ?? null,
      },
    );
    return false;
  };
}

const grantChecks = new WeakSet<object>();

/**
 * Builds a `requireGrant` middleware factory bound to the application's
 * grant store and condition registry. Usage:
 *
 *   const requireGrant = createRequireGrant({ grantStore, conditionRegistry });
 *   app.get("/", requireGrant("workflow-run:*", "read"), handler);
 */
export function createRequireGrant(deps: CreateRequireGrantDeps): RequireGrant {
  const authorizeGrant = createAuthorizeGrant(deps);
  return function requireGrant(resource, action) {
    const middleware = createMiddleware<TenantEnv>(async (c, next) => {
      const resolvedResource =
        typeof resource === "function"
          ? resource({
              param: (name) => c.req.param(name),
              tenantId: c.get("tenant").id,
            })
          : resource;

      const allowed = await authorizeGrant({
        principalId: c.get("principal").id,
        tenantId: c.get("tenant").id,
        resource: resolvedResource,
        action,
        consumer: c.get("consumer"),
      });
      if (allowed) {
        await next();
        return;
      }

      return errorResponse(
        c,
        "forbidden",
        "You do not have permission to perform this action",
      );
    });
    grantChecks.add(middleware);
    return middleware;
  };
}

/**
 * Whether `handler` is a grant check that `requireGrant` built. Only the
 * middleware itself carries the tag: a wrapper around it, such as one that
 * `hono/combine` builds, does not, so a check over a route's handler chain
 * finds only grant checks mounted directly.
 */
export function isGrantCheck(handler: object): boolean {
  return grantChecks.has(handler);
}

/**
 * Helper that builds a resource string from a URL parameter.
 *
 * Usage:
 *   requireGrant(idResource("workflow-run", "runId"), "manage")
 *   // resolves to "workflow-run:run_abc123" from the URL
 */
export function idResource(
  resourceType: string,
  paramName: string,
): ResourceFn {
  return (c) => {
    const id = c.param(paramName);
    return id ? `${resourceType}:${id}` : `${resourceType}:*`;
  };
}

/**
 * Resource for the request's own tenant, `tenant:<id>`. The id is the tenant
 * that authentication resolved, the same tenant the grant lookup uses, not
 * the URL segment, so the check names the tenant the request acts in.
 */
export const requestTenantResource: ResourceFn = ({ tenantId }) =>
  `tenant:${tenantId}`;

/**
 * In-handler grant check for a resource named in a request body. `idResource`
 * only reads URL params and `requireGrant` runs before the body validator, so
 * a body-sourced resource cannot be gated in middleware. Returns the same 403
 * envelope as `requireGrant` when the principal lacks `action` on `resource`,
 * or `null` when the caller may proceed.
 */
export async function denyUnlessBodyGrant(args: {
  c: Context<TenantEnv>;
  authorizeGrant: AuthorizeGrant;
  resource: string;
  action: string;
}): Promise<Response | null> {
  const allowed = await args.authorizeGrant({
    principalId: args.c.get("principal").id,
    tenantId: args.c.get("tenant").id,
    resource: args.resource,
    action: args.action,
    consumer: args.c.get("consumer"),
  });
  if (allowed) return null;
  return errorResponse(
    args.c,
    "forbidden",
    "You do not have permission to perform this action",
  );
}
