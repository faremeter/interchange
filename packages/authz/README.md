# @intx/authz

Grant evaluation engine. Given a principal, a tenant, a resource,
and an action, `authorize` collects the relevant grants from a
`GrantStore`, picks the most specific match, applies condition
evaluators, and returns the resolved effect.

Pattern matching uses colon-segmented patterns with `*` and `**`
wildcards; specificity scoring picks the most specific matching
grant; condition evaluators gate matches on runtime facts such as
time windows. An in-memory grant store is included for tests and
single-process deployments; `@intx/db` provides the database-backed
implementation.

Consumed by `@intx/hub-api` for HTTP request authorization and by
`@intx/harness` for tool-call gating.

```ts
import {
  authorize,
  createInMemoryGrantStore,
  timeWindowEvaluator,
} from "@intx/authz";

const store = createInMemoryGrantStore([
  {
    id: "g1",
    principalId: "user-1",
    roleId: null,
    effect: "allow",
    origin: "system",
    resource: "tenant:*:agent:*",
    action: "read",
    conditions: null,
    expiresAt: null,
  },
]);

const result = await authorize(
  store,
  "user-1",
  "acme",
  "tenant:acme:agent:abc",
  "read",
  { conditions: { time_window: timeWindowEvaluator } },
);

if (result.effect !== "allow") throw new Error("forbidden");
```

`authorize` returns an `AuthzResult` whose `effect` is one of
`allow`, `deny`, `ask`, or `null` when no grant matches. Callers
translate `null` into a refusal (HTTP 403, tool-call block) because
evaluation is fail-closed.

## Surface

- `authorize` — collect grants from a `GrantStore` and resolve a
  principal/tenant/resource/action query to an `AuthzResult`.
- `evaluateGrants` — the core resolution logic operating on a supplied
  `GrantRule[]` rather than a store, so it can be driven with synthetic
  grant lists. `authorize` is a thin wrapper that collects grants and
  delegates here. Every call names its `ConditionMode`: a
  `ConditionRegistry` evaluates each condition, and `"pessimistic"`
  applies a conditioned `deny` or `ask` as if it held and skips a
  conditioned `allow`, for a check that has no request.
- `authorizeAction` — decide an action against grants the caller has
  already collected, and fail closed. It returns an `AuthorizeDecision`:
  `ok: true` when the effect is `allow`, and `ok: false` with the reason
  for a `deny`, an `ask`, or no matching grant.
- `authorizeActionUntil` — decide an action like `authorizeAction` with
  pessimistic conditions. When the grants allow it, the
  `AuthorizeUntilDecision` also gives the instant at which grant expiry
  ends that `allow`, or null when the `allow` has no end.
- `evaluateCoordinateGrants` — pick the grant that decides a check in a
  coordinate namespace, given the namespace's `CoordGrammar` and the
  coordinates of the request. The winner is the grant with the highest
  coordinate tier, then the most specific pattern, then the strongest
  effect. A caller with a namespace of its own, such as the hub's mail
  checks, uses it in place of `evaluateGrants`.
- `createConditionEvaluator` — build a `ConditionEvaluator` from a
  condition name, an arktype schema for the condition body, and an
  evaluation callback. The evaluator's `validate` reports what the
  schema rejects, and its `evaluate` parses with the same schema and
  throws on the same input, so a boundary check and evaluation share
  one set of shape rules.
- `timeWindowEvaluator` — a `ConditionEvaluator` for time-of-day
  windows. Register it under the `time_window` key in a
  `ConditionRegistry` to gate grants on `{ after, before, timezone }`;
  cross-midnight windows are supported.
- `toolConsumerEvaluator` — a `ConditionEvaluator` for credential
  consumers. Register it under the `tool` key to narrow a grant to one
  consumer identity.
- `toolConsumer`, `actionConsumer`, `credentialBindingConsumer` — build
  the consumer identity for a tool factory, for a workflow action
  handler, or for the consumer a credential binding names. The launch
  path and the runtime gate both derive the identity through these
  builders.
- `CREDENTIAL_USE_CONDITIONS` — the `ConditionRegistry` for
  credential-use checks: `tool` only.
- `HUB_CONDITION_REGISTRY` — the hub's standard `ConditionRegistry`,
  registering `time_window` and `tool`.
- `RUN_CHILD_CONDITION_REGISTRY` — the `ConditionRegistry` a workflow
  run's child process evaluates step grants with: `time_window` only,
  a subset of the hub registry.
- `evaluateConditions` — run a grant's `conditions` object against a
  `ConditionRegistry`.
- `validateConditions` — check a grant's `conditions` object against a
  `ConditionRegistry` without evaluating it, returning one problem per
  unregistered key or rejected body. A boundary that stores conditions
  calls it to refuse what `evaluateConditions` would later throw on.
- `validateGrantConditions` — check a grant's conditions against every
  registry that will evaluate it: the hub registry, and the registry of
  each `GrantConditionCheck` the caller passes that applies to the row.
- `RUN_CHILD_CONDITIONS_CHECK`, `CREDENTIAL_USE_CONDITIONS_CHECK` — the
  `GrantConditionCheck` entries for a row on a workflow run's principal:
  the run child registry and the credential-use registry, where the row's
  patterns reach them.
- `createInMemoryGrantStore` — a `GrantStore` backed by an in-memory
  grant list for tests and single-process deployments.
- `matchPattern`, `patternSpecificity`, `grantSpecificity` — the
  colon-segmented wildcard matcher and the specificity scoring used to
  pick the winning grant.
- Types: `AuthorizeDecision`, `AuthorizeOptions`,
  `AuthorizeUntilDecision`, `AuthzResult`, `ConditionContext`,
  `ConditionEvaluator`, `ConditionMode`, `ConditionRegistry`, `Effect`,
  `EvalOptions`, `GrantConditionCheck`, `GrantConditionTarget`,
  `GrantRule`, `GrantStore`, `MatchedGrant`.
