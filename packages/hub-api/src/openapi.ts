import {
  resolver as baseResolver,
  describeRoute,
  validator,
} from "hono-openapi";
import type { OpenAPIV3_1 } from "openapi-types";
import * as allTypes from "@intx/types";

type ArkTypeValue = {
  expression: string;
  toJsonSchema: () => Record<string, unknown>;
};

function isArkType(v: unknown): v is ArkTypeValue {
  if (v == null) return false;
  if (typeof v !== "object" && typeof v !== "function") return false;
  return (
    "expression" in v &&
    typeof (v as Record<string, unknown>)["expression"] === "string" &&
    "toJsonSchema" in v &&
    typeof (v as Record<string, unknown>)["toJsonSchema"] === "function"
  );
}

const typeNames = new Map<unknown, string>();
for (const [name, value] of Object.entries(allTypes)) {
  if (isArkType(value)) {
    typeNames.set(value, name);
  }
}

type ResolverResult = ReturnType<typeof baseResolver>;

/**
 * Wraps hono-openapi's resolver to register known @intx/types
 * exports as named components in the OpenAPI spec. Types not found in
 * the registry fall through to the default inline behavior.
 */
export function resolver(
  schema: Parameters<typeof baseResolver>[0],
): ResolverResult {
  const base = baseResolver(schema);
  const name = typeNames.get(schema);
  if (!name) return base;

  return {
    ...base,
    async toOpenAPISchema(options?: Record<string, unknown>): Promise<{
      schema: OpenAPIV3_1.SchemaObject;
      components: OpenAPIV3_1.ComponentsObject | undefined;
    }> {
      const result = await base.toOpenAPISchema(options);
      return {
        // $ref objects are valid SchemaObjects per OpenAPI 3.1 but the
        // openapi-types definition doesn't model the $ref-only form.
        // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- openapi-types SchemaObject doesn't model $ref-only form; valid per OpenAPI 3.1
        schema: {
          $ref: `#/components/schemas/${name}`,
        } as unknown as OpenAPIV3_1.SchemaObject,
        components: { schemas: { [name]: result.schema } },
      };
    },
  } as ResolverResult;
}

/**
 * Builds a single OpenAPI response object whose body is a JSON document
 * described by the given arktype schema. Collapses the repeated
 * `content: { "application/json": { schema: resolver(...) } }` wrapper
 * that every route's `responses` map carries.
 *
 * Uses the raw hono-openapi resolver (not the `$ref`-rewriting wrapper
 * above): the docs generator matches response schemas against full JSON
 * schemas, so a response schema must stay expanded.
 */
export function jsonResponse(
  description: string,
  schema: Parameters<typeof baseResolver>[0],
): {
  description: string;
  content: { "application/json": { schema: ResolverResult } };
} {
  return {
    description,
    content: { "application/json": { schema: baseResolver(schema) } },
  };
}

// Keywords whose value is a JSON value, not a schema. A `doc` key inside one
// of them is data and keeps its name.
const LITERAL_KEYWORDS = new Set([
  "const",
  "default",
  "enum",
  "example",
  "examples",
  "required",
]);

// Keywords whose value maps names to schemas. The names are data (a field may
// be named `doc`); only the schemas they map to are mapped. A `dependencies`
// entry is a schema or an array of property names, and an array of names has
// no `doc` key to map.
const SCHEMA_MAP_KEYWORDS = new Set([
  "$defs",
  "definitions",
  "dependencies",
  "dependentSchemas",
  "patternProperties",
  "properties",
]);

// An `x-` extension holds a value that no JSON schema or OpenAPI rule defines,
// so it keeps its keys.
function isExtension(key: string): boolean {
  return key.startsWith("x-");
}

function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function mapSchemaValues(
  map: Record<string, unknown>,
): Record<string, unknown> {
  return Object.fromEntries(
    Object.entries(map).map(([name, schema]) => [
      name,
      mapDocToDescription(schema),
    ]),
  );
}

/**
 * Returns a copy of a JSON schema in which the `doc` meta value of each
 * schema object (declared in `@intx/types`) becomes its `description`. A
 * schema object that already has a `description` keeps it and loses `doc`.
 */
export function mapDocToDescription(schema: unknown): unknown {
  if (Array.isArray(schema)) return schema.map(mapDocToDescription);
  if (!isRecord(schema)) return schema;
  const out: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(schema)) {
    if (key === "doc") {
      if (!("description" in schema)) out["description"] = value;
    } else if (LITERAL_KEYWORDS.has(key) || isExtension(key)) {
      out[key] = value;
    } else if (SCHEMA_MAP_KEYWORDS.has(key) && isRecord(value)) {
      out[key] = mapSchemaValues(value);
    } else {
      out[key] = mapDocToDescription(value);
    }
  }
  return out;
}

/**
 * Applies `mapDocToDescription` to every schema in an OpenAPI document: the
 * value of each `schema` field and each entry of `components.schemas`.
 */
export function mapOpenAPIDocs(node: unknown): unknown {
  if (Array.isArray(node)) return node.map(mapOpenAPIDocs);
  if (!isRecord(node)) return node;
  const out: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(node)) {
    if (key === "schema") {
      out[key] = mapDocToDescription(value);
    } else if (key === "schemas" && isRecord(value)) {
      out[key] = mapSchemaValues(value);
    } else if (key === "example" || key === "examples" || isExtension(key)) {
      out[key] = value;
    } else {
      out[key] = mapOpenAPIDocs(value);
    }
  }
  return out;
}

export { describeRoute, validator };
