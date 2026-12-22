import { describe, test, expect } from "bun:test";

import { mapDocToDescription, mapOpenAPIDocs } from "./openapi";

describe("mapDocToDescription", () => {
  test("maps doc on nested properties, anyOf members and items", () => {
    const schema = {
      type: "object",
      doc: "root",
      properties: {
        scope: {
          anyOf: [
            { const: "always", doc: "scope" },
            { const: "once", doc: "scope" },
          ],
          doc: "scope",
        },
        tags: { type: "array", items: { type: "string", doc: "tag" } },
      },
      required: ["scope"],
    };
    expect(mapDocToDescription(schema)).toEqual({
      type: "object",
      description: "root",
      properties: {
        scope: {
          anyOf: [
            { const: "always", description: "scope" },
            { const: "once", description: "scope" },
          ],
          description: "scope",
        },
        tags: {
          type: "array",
          items: { type: "string", description: "tag" },
        },
      },
      required: ["scope"],
    });
  });

  test("keeps a field named doc and doc keys inside literal values", () => {
    const schema = {
      type: "object",
      properties: { doc: { type: "string", doc: "the doc field" } },
      required: ["doc"],
      const: { doc: "value" },
      enum: [{ doc: "value" }],
      default: { doc: "value" },
      examples: [{ doc: "value" }],
    };
    expect(mapDocToDescription(schema)).toEqual({
      type: "object",
      properties: { doc: { type: "string", description: "the doc field" } },
      required: ["doc"],
      const: { doc: "value" },
      enum: [{ doc: "value" }],
      default: { doc: "value" },
      examples: [{ doc: "value" }],
    });
  });

  test("keeps fields named doc under every schema-map keyword", () => {
    const named = { doc: { type: "string", doc: "named" } };
    const mapped = { doc: { type: "string", description: "named" } };
    const schema = {
      $defs: named,
      definitions: named,
      dependentSchemas: named,
      patternProperties: named,
      dependencies: { doc: { type: "object", doc: "named" }, other: ["doc"] },
    };
    expect(mapDocToDescription(schema)).toEqual({
      $defs: mapped,
      definitions: mapped,
      dependentSchemas: mapped,
      patternProperties: mapped,
      dependencies: {
        doc: { type: "object", description: "named" },
        other: ["doc"],
      },
    });
  });

  test("keeps x- extension values", () => {
    const schema = {
      type: "string",
      doc: "field",
      "x-meta": { doc: "value", nested: { doc: "value" } },
    };
    expect(mapDocToDescription(schema)).toEqual({
      type: "string",
      description: "field",
      "x-meta": { doc: "value", nested: { doc: "value" } },
    });
  });

  test("keeps an existing description and drops doc", () => {
    expect(
      mapDocToDescription({ doc: "from doc", description: "kept" }),
    ).toEqual({ description: "kept" });
  });
});

describe("mapOpenAPIDocs", () => {
  test("maps the schemas of an OpenAPI document only", () => {
    const document = {
      paths: {
        "/x": {
          post: {
            description: "op",
            requestBody: {
              content: {
                "application/json": {
                  schema: { type: "integer", doc: "body" },
                  example: { doc: "value" },
                },
              },
            },
          },
        },
      },
      components: { schemas: { Named: { type: "string", doc: "named" } } },
      "x-tooling": { schema: { doc: "value" } },
    };
    expect(mapOpenAPIDocs(document)).toEqual({
      paths: {
        "/x": {
          post: {
            description: "op",
            requestBody: {
              content: {
                "application/json": {
                  schema: { type: "integer", description: "body" },
                  example: { doc: "value" },
                },
              },
            },
          },
        },
      },
      components: {
        schemas: { Named: { type: "string", description: "named" } },
      },
      "x-tooling": { schema: { doc: "value" } },
    });
  });
});
