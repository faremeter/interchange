import { validateConditions } from "./conditions";
import { matchPattern } from "./patterns";
import { RUN_CHILD_CONDITION_REGISTRY } from "./run-child-condition-registry";
import { CREDENTIAL_USE_CONDITIONS } from "./tool-consumer";
import type { ConditionRegistry } from "./types";

const CREDENTIAL_PREFIX = "credential:";

export type GrantConditionTarget = {
  readonly resource: string;
  readonly action: string;
  readonly conditions: Record<string, unknown> | null;
  /**
   * Whether the grant sits directly on a workflow run's principal. Such a row
   * ships to the run as a step grant, so the run child and the credential
   * gate evaluate it as well as the hub. A role grant never ships to a run,
   * because the run loads only the rows on its own principal; if that
   * changes, a role grant needs this check too.
   */
  readonly onRunPrincipal: boolean;
};

// The literal text a pattern's matches must start with: everything before
// its first `*`, or the whole pattern when it has none.
function literalPrefix(pattern: string): string {
  const star = pattern.indexOf("*");
  return star === -1 ? pattern : pattern.slice(0, star);
}

function canMatchCredential(resource: string): boolean {
  const prefix = literalPrefix(resource);
  if (!resource.includes("*")) return prefix.startsWith(CREDENTIAL_PREFIX);
  return (
    prefix.startsWith(CREDENTIAL_PREFIX) || CREDENTIAL_PREFIX.startsWith(prefix)
  );
}

function canMatchNonCredential(resource: string): boolean {
  return !literalPrefix(resource).startsWith(CREDENTIAL_PREFIX);
}

/**
 * A place, other than the hub's own check, that evaluates some grants with a
 * narrower registry. `applies` says whether the place evaluates `target`, and
 * `place` names it in a problem that only `registry` reports.
 */
export type GrantConditionCheck = {
  readonly place: string;
  applies(target: GrantConditionTarget): boolean;
  readonly registry: Readonly<ConditionRegistry>;
};

/**
 * The run child evaluates a row on a workflow run's principal for any
 * resource its pattern can match outside `credential:`.
 */
export const RUN_CHILD_CONDITIONS_CHECK: GrantConditionCheck = {
  place: "a workflow run",
  applies: (target) =>
    target.onRunPrincipal && canMatchNonCredential(target.resource),
  registry: RUN_CHILD_CONDITION_REGISTRY,
};

/**
 * The credential gate evaluates a row on a workflow run's principal for
 * `credential:<id>` / `use`.
 */
export const CREDENTIAL_USE_CONDITIONS_CHECK: GrantConditionCheck = {
  place: "credential use",
  applies: (target) =>
    target.onRunPrincipal &&
    canMatchCredential(target.resource) &&
    matchPattern(target.action, "use"),
  registry: CREDENTIAL_USE_CONDITIONS,
};

/**
 * Check a grant's conditions against every registry that will evaluate the
 * grant, not only the hub's. The hub evaluates every grant, with
 * `hubRegistry`. Each of `checks` that applies to the grant evaluates it as
 * well, with a narrower registry, and a condition outside that registry
 * throws there. The caller passes every such place that can evaluate the
 * grants it checks.
 *
 * Returns one problem per bad entry. A problem only a narrower registry
 * reports names the place that rejects it.
 */
export function validateGrantConditions(
  target: GrantConditionTarget,
  hubRegistry: Readonly<ConditionRegistry>,
  checks: readonly GrantConditionCheck[],
): string[] {
  const problems = validateConditions(target.conditions, hubRegistry);

  for (const check of checks) {
    if (!check.applies(target)) continue;
    for (const problem of validateConditions(
      target.conditions,
      check.registry,
    )) {
      if (!problems.includes(problem)) {
        problems.push(`${check.place} cannot evaluate this grant: ${problem}`);
      }
    }
  }
  return problems;
}
