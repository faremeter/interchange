#!/usr/bin/env bun

import { existsSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";
import { createApp, mapDocToDescription } from "@intx/hub-api";
import { createRepoDirectoryReads } from "@intx/hub-sessions";
import { setup, getLogger } from "@intx/log";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";
import * as allTypes from "@intx/types";

await setup({ dev: true });
const log = getLogger(["gen-api-docs"]);

const check = process.argv.includes("--check");
const repoRoot = resolve(import.meta.dirname ?? ".", "..");

// ---------------------------------------------------------------------------
// 1. Build type metadata by scanning packages/types/src/*.ts for export names,
//    then pulling expression and JSON Schema from the runtime ArkType objects.
// ---------------------------------------------------------------------------

// Predicates appear in arktype schemas whenever a `.narrow` callback is
// attached (e.g. CreateGrant's exactly-one-target guard). Those rules
// are runtime invariants that have no JSON-Schema analogue, so the
// generator falls back to the predicate's base shape and keeps the
// OpenAPI document focused on the wire shape. Validation still runs at
// the REST boundary; the docs simply document the structural contract.
const JSON_SCHEMA_OPTS = {
  fallback: {
    predicate: (ctx: { base: unknown }) => ctx.base,
  },
} as const;

type ArkTypeValue = {
  expression: string;
  toJsonSchema: (opts?: typeof JSON_SCHEMA_OPTS) => Record<string, unknown>;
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

type TypeInfo = {
  name: string;
  sourceFile: string;
  expression: string;
  description: string | null;
  fieldDescriptions: Record<string, string>;
};

function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

// Walks nested objects so that a description on a field of a nested object,
// such as `config.lifecycle.maxLifetime`, reaches the reference under its
// dotted path. It follows the members of a union (`anyOf`) and the items of
// an array, which it marks with `[]`.
function collectFieldDescriptions(
  schema: Record<string, unknown>,
  prefix: string,
  out: Record<string, string>,
): void {
  const properties = schema["properties"];
  if (isRecord(properties)) {
    for (const [field, prop] of Object.entries(properties)) {
      if (!isRecord(prop)) continue;
      const path = `${prefix}${field}`;
      const description = prop["description"];
      if (typeof description === "string" && !(path in out)) {
        out[path] = description;
      }
      collectFieldDescriptions(prop, `${path}.`, out);
    }
  }
  const members = schema["anyOf"];
  if (Array.isArray(members)) {
    for (const member of members) {
      if (isRecord(member)) collectFieldDescriptions(member, prefix, out);
    }
  }
  const items = schema["items"];
  if (isRecord(items) && prefix !== "") {
    collectFieldDescriptions(items, `${prefix.slice(0, -1)}[].`, out);
  }
}

const typesByName = new Map<string, TypeInfo>();
const schemaToNames = new Map<string, string[]>();

// Build a lookup of arktype values by name from the module namespace.
const allTypesMap = new Map<string, ArkTypeValue>(
  Object.entries(allTypes).flatMap(([n, v]) => (isArkType(v) ? [[n, v]] : [])),
);

const typesDir = resolve(repoRoot, "packages/types/src");
const typeFiles = readdirSync(typesDir).filter(
  (f) => f.endsWith(".ts") && f !== "index.ts",
);

for (const file of typeFiles) {
  const content = readFileSync(resolve(typesDir, file), "utf-8");
  const exportNames = [...content.matchAll(/export const (\w+)/g)]
    .map((m) => m[1])
    .filter((n): n is string => n != null);
  for (const name of exportNames) {
    const t = allTypesMap.get(name);
    if (t === undefined) continue;

    // The hub serves each `doc` meta value as `description` in /openapi.json,
    // so map the local schema the same way before it is matched against it.
    const js = mapDocToDescription(t.toJsonSchema(JSON_SCHEMA_OPTS));
    if (!isRecord(js)) continue;
    delete js["$schema"];

    const description =
      typeof js["description"] === "string" ? js["description"] : null;

    const fieldDescriptions: Record<string, string> = {};
    collectFieldDescriptions(js, "", fieldDescriptions);

    typesByName.set(name, {
      name,
      sourceFile: `packages/types/src/${file}`,
      expression: t.expression,
      description,
      fieldDescriptions,
    });

    const key = JSON.stringify(js);
    const existing = schemaToNames.get(key);
    if (existing) {
      existing.push(name);
    } else {
      schemaToNames.set(key, [name]);
    }
  }
}

// ---------------------------------------------------------------------------
// 2. Schema matching: map an OpenAPI JSON Schema back to a type name
// ---------------------------------------------------------------------------

type JsonSchema = Record<string, unknown> & {
  type?: string;
  items?: JsonSchema;
};

function matchSchema(schema: JsonSchema, tagHint?: string): string | null {
  const target = schema.type === "array" ? schema.items : schema;
  if (!target) return null;
  const key = JSON.stringify(target);
  const candidates = schemaToNames.get(key);
  if (!candidates) return null;
  if (candidates.length === 1) return candidates[0] ?? null;

  // Resolve collisions: prefer the candidate whose source file matches the tag
  if (tagHint) {
    const tagLower = tagHint.toLowerCase().replace(/s$/, "");
    const preferred = candidates.find((c) => {
      const info = typesByName.get(c);
      return info?.sourceFile.includes(tagLower);
    });
    if (preferred) return preferred;
  }
  return candidates[0] ?? null;
}

// `paginatedSchema(X)` from `@intx/types` builds a new schema on each call,
// so a paginated response matches no named export. Recognize its shape,
// `{ data: X[], nextCursor: string | null }`, and name `X` instead.
function paginatedItemSchema(schema: JsonSchema): JsonSchema | null {
  if (schema.type !== "object") return null;
  const properties = schema["properties"];
  if (!isRecord(properties)) return null;
  const keys = Object.keys(properties).sort();
  if (keys.length !== 2 || keys[0] !== "data" || keys[1] !== "nextCursor") {
    return null;
  }
  const data = properties["data"];
  if (!isRecord(data) || data["type"] !== "array") return null;
  const items = data["items"];
  return isRecord(items) ? items : null;
}

function resolveTypeName(schema: JsonSchema, tagHint?: string): string | null {
  const item = paginatedItemSchema(schema);
  if (item !== null) return matchSchema(item, tagHint);
  return matchSchema(schema, tagHint);
}

function formatTypeName(schema: JsonSchema, tagHint?: string): string {
  const item = paginatedItemSchema(schema);
  if (item !== null) {
    const itemName = matchSchema(item, tagHint);
    return itemName === null
      ? "unknown"
      : `{ data: ${itemName}[], nextCursor: string | null }`;
  }
  const name = matchSchema(schema, tagHint);
  if (!name) return "unknown";
  if (schema.type === "array") return `${name}[]`;
  return name;
}

// ---------------------------------------------------------------------------
// 3. Load the Hono app and fetch the OpenAPI spec
// ---------------------------------------------------------------------------

const app = createApp({
  // Stub dependencies — this script only calls /openapi.json which uses
  // route metadata, not runtime services. These stubs are never called.
  getSession: async () => null,
  authHandler: () => new Response("", { status: 404 }),
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- stub; only /openapi.json is called
  db: {} as never,
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- stub; only /openapi.json is called
  sidecarRouter: {} as never,
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- stub; only /openapi.json is called
  sessionService: {} as never,
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- stub; only /openapi.json is called
  eventCollectors: {} as never,
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- stub; only /openapi.json is called
  sidecarRegistrationService: {} as never,
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- stub; only /openapi.json is called
  assetService: {} as never,
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- stub; only /openapi.json is called
  repoStore: {
    directoryReads: createRepoDirectoryReads(createNodeStorageRuntime()),
  } as never,
  maxTarballBytes: 10_000_000,
});
const res = await app.request("/openapi.json");

if (!res.ok) {
  log.error("Failed to fetch OpenAPI spec: {status}", { status: res.status });
  process.exit(1);
}

type OpenAPIParam = {
  name: string;
  in: string;
  required?: boolean;
  schema?: { type?: string; enum?: string[] };
};

type OpenAPIResponse = {
  description?: string;
  content?: Record<string, { schema?: JsonSchema }>;
};

type OpenAPIOperation = {
  summary?: string;
  description?: string;
  tags?: string[];
  parameters?: OpenAPIParam[];
  requestBody?: { content?: Record<string, { schema?: JsonSchema }> };
  responses?: Record<string, OpenAPIResponse>;
};

// eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- spec shape is controlled by our own app; full OpenAPI schema validation is overkill for a dev script
const spec = (await res.json()) as {
  paths: Record<string, Record<string, OpenAPIOperation>>;
};

// ---------------------------------------------------------------------------
// 4. Extract and organize endpoints
// ---------------------------------------------------------------------------

type Endpoint = {
  method: string;
  path: string;
  summary: string;
  description: string | null;
  tag: string;
  queryParams: string[];
  bodyType: string | null;
  responses: { code: string; description: string; typeName: string | null }[];
};

const endpoints: Endpoint[] = [];
const usedTypes = new Set<string>();

function trackType(schema: JsonSchema, tagHint?: string): void {
  const name = resolveTypeName(schema, tagHint);
  if (name) usedTypes.add(name);
}

for (const [openApiPath, methods] of Object.entries(spec.paths)) {
  const path = openApiPath.replace(/\{(\w+)\}/g, ":$1");

  for (const [method, op] of Object.entries(methods)) {
    const tag = op.tags?.[0] ?? "Other";

    // Query params
    const queryParams: string[] = [];
    for (const param of op.parameters ?? []) {
      if (param.in !== "query") continue;
      let paramStr = param.name;
      if (!param.required) paramStr += "?";
      if (param.schema?.enum) {
        paramStr += `: ${param.schema.enum.join("|")}`;
      }
      queryParams.push(paramStr);
    }

    // Request body
    let bodyType: string | null = null;
    const bodySchema = op.requestBody?.content?.["application/json"]?.schema;
    if (bodySchema) {
      trackType(bodySchema, tag);
      bodyType = formatTypeName(bodySchema, tag);
    }

    // Responses
    const responses: Endpoint["responses"] = [];
    for (const [code, resp] of Object.entries(op.responses ?? {})) {
      const jsonSchema = resp.content?.["application/json"]?.schema;
      const sseContent = resp.content?.["text/event-stream"];
      let typeName: string | null = null;

      if (jsonSchema) {
        trackType(jsonSchema, tag);
        typeName = formatTypeName(jsonSchema, tag);
      } else if (sseContent) {
        typeName = "SSE stream";
      }

      responses.push({
        code,
        description: resp.description ?? "",
        typeName,
      });
    }

    endpoints.push({
      method: method.toUpperCase(),
      path,
      summary: op.summary ?? "",
      description:
        op.description && op.description !== op.summary ? op.description : null,
      tag,
      queryParams,
      bodyType,
      responses,
    });
  }
}

// Group by tag, preserving insertion order
const byTag = new Map<string, Endpoint[]>();
for (const ep of endpoints) {
  const group = byTag.get(ep.tag);
  if (group) {
    group.push(ep);
  } else {
    byTag.set(ep.tag, [ep]);
  }
}

// ---------------------------------------------------------------------------
// 5. Emit the document
// ---------------------------------------------------------------------------

const lines: string[] = [];

function emit(line = "") {
  lines.push(line);
}

emit(
  "<!-- This file is autogenerated by bin/gen-api-docs.ts. Do not edit by hand. -->",
);
emit();
emit("# Interchange Hub API");
emit();

// Endpoint index
emit("## Endpoint Index");
emit();
emit("| Method | Path | Summary |");
emit("| ------ | ---- | ------- |");
for (const ep of endpoints) {
  emit(`| ${ep.method} | ${ep.path} | ${ep.summary} |`);
}
emit();

// Grouped sections
for (const [tag, eps] of byTag) {
  emit(`## ${tag}`);
  emit();

  for (const ep of eps) {
    emit(`### ${ep.method} ${ep.path}`);
    emit(ep.summary);
    emit();

    if (ep.description) {
      emit(ep.description);
      emit();
    }

    if (ep.queryParams.length > 0) {
      emit(`Query: ${ep.queryParams.join(", ")}`);
      emit();
    }

    if (ep.bodyType) {
      emit(`Body: ${ep.bodyType}`);
      emit();
    }

    for (const r of ep.responses) {
      if (r.typeName) {
        emit(`${r.code}: ${r.typeName} -- ${r.description}`);
      } else {
        emit(`${r.code}: (no content) -- ${r.description}`);
      }
    }
    emit();
  }
}

// Type reference
emit("## Type Reference");
emit();

const sortedTypes = [...usedTypes].sort();
for (const name of sortedTypes) {
  const info = typesByName.get(name);
  if (!info) continue;
  emit(`### ${name}`);
  emit(`\`${info.expression}\``);
  emit(`Source: ${info.sourceFile}`);

  if (info.description) {
    emit();
    emit(info.description);
  }

  const fieldEntries = Object.entries(info.fieldDescriptions);
  if (fieldEntries.length > 0) {
    emit();
    for (const [field, desc] of fieldEntries) {
      emit(`**${field}**: ${desc}`);
    }
  }

  emit();
}

// ---------------------------------------------------------------------------
// 6. Write or check
// ---------------------------------------------------------------------------

const outPath = resolve(repoRoot, "docs/API.md");
const generated = lines.join("\n") + "\n";

if (check) {
  if (!existsSync(outPath)) {
    log.error("docs/API.md does not exist. Run: make docs");
    process.exit(1);
  }
  const current = readFileSync(outPath, "utf-8");
  if (generated !== current) {
    log.error("docs/API.md is stale. Run: make docs");
    process.exit(1);
  }
  log.info("docs/API.md is up to date");
} else {
  writeFileSync(outPath, generated);
  log.info("Wrote {path}", { path: outPath });
}
