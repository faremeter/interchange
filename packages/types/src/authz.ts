export type Effect = "allow" | "deny" | "ask";

export type GrantRule = {
  id: string;
  resource: string;
  action: string;
  effect: Effect;
  origin: "system" | "role" | "creator" | "invoker";
  conditions: Record<string, unknown> | null;
  expiresAt: Date | null;
  roleId: string | null;
  principalId: string | null;
};

export type GrantStore = {
  collectGrants(principalId: string, tenantId: string): Promise<GrantRule[]>;
  /**
   * Like `collectGrants`, but unions the principal's grants across the tenant
   * ancestor chain (the acting tenant plus every ancestor up to the root)
   * rather than a single tenant. Only the source-resolution credential-use
   * check uses this: it mirrors the ancestor-chain reach of credential
   * resolution so a `credential:{id}` / `use` grant stamped with an inherited
   * credential's own (ancestor) tenant still authorizes use. The general RBAC
   * path stays on the single-tenant `collectGrants`.
   */
  collectGrantsInChain(
    principalId: string,
    tenantId: string,
  ): Promise<GrantRule[]>;
};

export type ConditionContext = {
  now: Date;
  resource: string;
  action: string;
  principalId: string;
  tenantId: string;
  // Identity of the capability consumer the decision is being made for
  // (e.g. a `tool:<handle>` consumer). Empty when no consumer is in scope;
  // a consumer-scoped condition fails closed against an empty consumer.
  consumer: string;
};

/**
 * A condition's shape check and its evaluation. Both read the same rules, so
 * a boundary that accepts a condition body through `validate` stores only
 * bodies that `evaluate` can parse.
 */
export type ConditionEvaluator = {
  /** Returns null for a valid condition body, otherwise the problem. */
  validate(value: unknown): string | null;
  /** Throws when `validate` would reject the value. */
  evaluate(value: unknown, ctx: ConditionContext): boolean | Promise<boolean>;
};

export type ConditionRegistry = Record<string, ConditionEvaluator>;

/**
 * Whether a grant resource lies inside `namespace`: the bare namespace or any
 * `<namespace>:<...>` resource. A broader grant such as `*` or `mail.*`
 * matches a resource in the namespace under pattern matching but is not in
 * the namespace itself, so a gate that evaluates only this set never lets
 * such a grant decide.
 */
export function isNamespaceResource(
  namespace: string,
  resource: string,
): boolean {
  return resource === namespace || resource.startsWith(`${namespace}:`);
}

/**
 * A coordinate id is valid when it is a non-empty string with no `:` and no
 * `*`. The colon is the segment separator of a `<namespace>:<type>:<id>`
 * coordinate resource, so an id that carries one would split into extra
 * segments and make the shape ambiguous. The `*` is the wildcard of grant
 * matching, so an id that carries one would be a pattern that matches many
 * targets, not one concrete target. This owns that rule for every
 * coordinate namespace: the resource builder and the parser below use it,
 * and the `MailAccept` schema narrows on it, so the authoring boundary and
 * the resource builder share one definition.
 */
export function isValidCoordId(id: string): boolean {
  return id.length > 0 && !id.includes(":") && !id.includes("*");
}

/**
 * Grammar for `<namespace>:<coord-type>:<id>` authorization resources.
 *
 * A coordinate names one durable target that a grant in a coordinate
 * namespace applies to. A `CoordGrammar` fixes the namespace, the action its
 * grants carry, and its coordinate types, ordered lowest tier first. The
 * namespace is one segment: it may not contain a `:`, because the coord type
 * is read as the second colon-separated segment of a resource.
 *
 * The resource string is exactly three colon-separated segments (the
 * namespace, the coord type, and the id), so the id may not contain a `:` --
 * an id with a colon would split into extra segments and make the
 * three-segment shape ambiguous. The id is a literal: it may not contain a
 * `*`, which grant matching reads as a wildcard, so a built or parsed resource
 * always names one concrete target. `isValidCoordId` owns both id rules, so
 * the authoring boundary, the resource builder, and the parser share one
 * definition.
 */
export type CoordGrammar<T extends string> = {
  readonly namespace: string;
  readonly action: string;
  /** The coordinate types, lowest tier first. */
  readonly coordTypes: readonly T[];
};

export type Coordinate<T extends string> = { coordType: T; id: string };

export function defineCoordGrammar<const T extends string>(
  grammar: CoordGrammar<T>,
): CoordGrammar<T> {
  if (grammar.namespace.includes(":")) {
    throw new Error(
      `defineCoordGrammar: namespace must be one segment without ":" (received ${JSON.stringify(grammar.namespace)})`,
    );
  }
  if (new Set(grammar.coordTypes).size !== grammar.coordTypes.length) {
    throw new Error(
      `defineCoordGrammar: ${grammar.namespace} coord types must be unique`,
    );
  }
  return grammar;
}

export function isGrammarCoordType<T extends string>(
  grammar: CoordGrammar<T>,
  value: string,
): value is T {
  return grammar.coordTypes.some((coordType) => coordType === value);
}

/**
 * The tier of a coord type in `grammar`: its 1-based position in
 * `coordTypes`, or 0 when `value` is not one of them.
 */
export function coordTypeTier<T extends string>(
  grammar: CoordGrammar<T>,
  value: string,
): number {
  return grammar.coordTypes.findIndex((coordType) => coordType === value) + 1;
}

export function coordResource<T extends string>(
  grammar: CoordGrammar<T>,
  coordType: T,
  id: string,
): string {
  if (!isValidCoordId(id)) {
    throw new Error(
      `${grammar.namespace} resource: id must be a non-empty string without ":" or "*" (received ${JSON.stringify(id)})`,
    );
  }
  return `${grammar.namespace}:${coordType}:${id}`;
}

export function parseCoordResource<T extends string>(
  grammar: CoordGrammar<T>,
  resource: string,
): Coordinate<T> | null {
  const segments = resource.split(":");
  if (segments.length !== 3) return null;

  const [namespace, coordType, id] = segments;
  if (namespace !== grammar.namespace) return null;
  if (coordType === undefined || !isGrammarCoordType(grammar, coordType)) {
    return null;
  }
  if (id === undefined || !isValidCoordId(id)) return null;

  return { coordType, id };
}
