import { describe, test, expect } from "bun:test";
import { type } from "arktype";

import {
  PackageJSON,
  ToolCredentialDeclarationArray,
  WorkflowPackageJSON,
  canonicalEntryPath,
  declaredDependencyMap,
  isLegalPackageName,
  isContainedEntryPath,
} from "./package-json";

describe("ToolCredentialDeclarationArray", () => {
  function acceptsDeclarations(data: unknown): boolean {
    return !(ToolCredentialDeclarationArray(data) instanceof type.errors);
  }

  test("accepts a well-formed credential declaration", () => {
    expect(
      acceptsDeclarations([
        { handle: "gh", scopes: ["repo"] },
        { handle: "stripe" },
      ]),
    ).toBe(true);
  });

  test("rejects a malformed handle", () => {
    expect(acceptsDeclarations([{ handle: "Bad Handle!" }])).toBe(false);
  });

  test("rejects non-array credentials", () => {
    expect(acceptsDeclarations({ handle: "gh" })).toBe(false);
  });

  test("rejects a non-string scope", () => {
    expect(acceptsDeclarations([{ handle: "gh", scopes: [123] }])).toBe(false);
  });

  test("rejects a duplicate handle", () => {
    expect(acceptsDeclarations([{ handle: "gh" }, { handle: "gh" }])).toBe(
      false,
    );
  });
});

describe("PackageJSON", () => {
  test("accepts a package with an interchange.tools entry", () => {
    const result = PackageJSON({
      name: "@intx/tools-posix",
      version: "1.2.3",
      interchange: { tools: "./dist/tools.js" },
    });
    expect(result instanceof type.errors).toBe(false);
    expect(result).toMatchObject({
      interchange: { tools: "./dist/tools.js" },
    });
  });

  test("accepts a package with an interchange.workflow entry", () => {
    const result = PackageJSON({
      name: "@intx/workflow-example",
      version: "1.2.3",
      interchange: { workflow: "./dist/wf.js" },
    });
    expect(result instanceof type.errors).toBe(false);
    expect(result).toMatchObject({
      interchange: { workflow: "./dist/wf.js" },
    });
  });

  test("accepts a package with both tools and workflow", () => {
    const result = PackageJSON({
      name: "@intx/combined",
      version: "1.2.3",
      interchange: { tools: "./dist/tools.js", workflow: "./dist/wf.js" },
    });
    expect(result instanceof type.errors).toBe(false);
    expect(result).toMatchObject({
      interchange: { tools: "./dist/tools.js", workflow: "./dist/wf.js" },
    });
  });

  test("accepts a package with neither tools nor workflow", () => {
    const result = PackageJSON({
      name: "left-pad",
      version: "1.3.0",
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("accepts a package with an empty interchange object", () => {
    const result = PackageJSON({
      name: "left-pad",
      version: "1.3.0",
      interchange: {},
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("rejects a non-string interchange.workflow", () => {
    const result = PackageJSON({
      name: "@intx/workflow-example",
      version: "1.2.3",
      interchange: { workflow: 42 },
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects a non-string interchange.tools", () => {
    const result = PackageJSON({
      name: "@intx/tools-posix",
      version: "1.2.3",
      interchange: { tools: 42 },
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("ignores undeclared keys alongside workflow", () => {
    const result = PackageJSON({
      name: "@intx/workflow-example",
      version: "1.2.3",
      description: "an upstream npm field",
      interchange: { workflow: "./dist/wf.js", extra: "passthrough" },
    });
    expect(result instanceof type.errors).toBe(false);
  });
});

describe("isContainedEntryPath", () => {
  test("accepts a package-relative entry", () => {
    expect(isContainedEntryPath("index.js")).toBe(true);
    expect(isContainedEntryPath("./dist/index.js")).toBe(true);
    expect(isContainedEntryPath("src/nested/wf.js")).toBe(true);
  });

  test("accepts an entry that normalizes to the package root", () => {
    expect(isContainedEntryPath(".")).toBe(true);
  });

  test("rejects a parent-traversal entry", () => {
    expect(isContainedEntryPath("../escape.js")).toBe(false);
    expect(isContainedEntryPath("dist/../../escape.js")).toBe(false);
  });

  test("rejects an absolute entry", () => {
    expect(isContainedEntryPath("/etc/passwd")).toBe(false);
  });

  test("rejects an absolute entry regardless of its leading segment", () => {
    expect(isContainedEntryPath("/pkg/index.js")).toBe(false);
    expect(isContainedEntryPath("/pkg")).toBe(false);
  });

  test("rejects a sibling that shares the root as a prefix", () => {
    expect(isContainedEntryPath("../pkg-sibling/index.js")).toBe(false);
  });

  test("keeps the POSIX results at the edges", () => {
    expect(isContainedEntryPath("")).toBe(true);
    expect(isContainedEntryPath("./")).toBe(true);
    expect(isContainedEntryPath("..foo")).toBe(true);
    expect(isContainedEntryPath("..\\x")).toBe(true);
    expect(isContainedEntryPath("../")).toBe(false);
    expect(isContainedEntryPath("a/../..")).toBe(false);
    expect(isContainedEntryPath("//a")).toBe(false);
  });
});

describe("canonicalEntryPath", () => {
  test("returns a contained entry without its leading ./", () => {
    expect(canonicalEntryPath("index.js")).toBe("index.js");
    expect(canonicalEntryPath("./dist/index.js")).toBe("dist/index.js");
    expect(canonicalEntryPath("dist//../src/@scope/wf.mjs")).toBe(
      "src/@scope/wf.mjs",
    );
  });

  test("refuses an entry that leaves the package as a file path", () => {
    expect(canonicalEntryPath("../escape.js")).toBeUndefined();
    expect(canonicalEntryPath("dist/../../escape.js")).toBeUndefined();
    expect(canonicalEntryPath("/etc/passwd")).toBeUndefined();
  });

  test("refuses an entry that names no file", () => {
    expect(canonicalEntryPath("")).toBeUndefined();
    expect(canonicalEntryPath(".")).toBeUndefined();
    expect(canonicalEntryPath("./")).toBeUndefined();
  });

  test("keeps the characters a module file name can hold on every runtime", () => {
    expect(canonicalEntryPath("dist/my workflow.js")).toBe(
      "dist/my workflow.js",
    );
    expect(canonicalEntryPath("työ/naïve.mjs")).toBe("työ/naïve.mjs");
    expect(canonicalEntryPath("dist/#1 100%.mjs")).toBe("dist/#1 100%.mjs");
    expect(canonicalEntryPath("%2e%2e/escape.js")).toBe("%2e%2e/escape.js");
  });

  test("refuses an entry holding a NUL", () => {
    expect(canonicalEntryPath("dist/work\0flow.js")).toBeUndefined();
  });

  test("refuses a character that Bun or Node cannot import a module file by", () => {
    expect(canonicalEntryPath("dist/a?b.js")).toBeUndefined();
    expect(canonicalEntryPath("..\\escape.js")).toBeUndefined();
  });

  test("refuses an entry that names a directory", () => {
    expect(canonicalEntryPath("dist/")).toBeUndefined();
    expect(canonicalEntryPath("dist/.")).toBeUndefined();
    expect(canonicalEntryPath("a/b/..")).toBeUndefined();
  });
});

describe("isLegalPackageName", () => {
  test.each(["pkg", "@scope/pkg", "hello~world", "foo..bar"])(
    "accepts %p",
    (name) => {
      expect(isLegalPackageName(name)).toBe(true);
    },
  );

  test.each([
    "/10.0.0.5:8443/admin",
    "//host/pkg",
    "../pkg",
    "a/b",
    "@scope",
    "@scope/a/b",
    ".",
    "..",
    "x".repeat(215),
  ])("refuses %p", (name) => {
    expect(isLegalPackageName(name)).toBe(false);
  });
});

describe("WorkflowPackageJSON", () => {
  // A host may hand the loader a frozen closure manifest.
  test("accepts frozen dependency maps of package names to ranges", () => {
    const result = WorkflowPackageJSON(
      Object.freeze({
        name: "wf",
        version: "1.0.0",
        dependencies: { dep: "^1.0.0" },
        optionalDependencies: { "@scope/opt": "1.0.0" },
      }),
    );
    if (result instanceof type.errors) throw new Error(result.summary);
    expect(declaredDependencyMap(result.dependencies)).toEqual({
      dep: "^1.0.0",
    });
  });

  test.each([
    ["dependencies", null],
    ["optionalDependencies", null],
    ["dependencies", []],
    ["optionalDependencies", []],
  ] as const)("reads a %s field of %p as no dependencies", (field, value) => {
    const result = WorkflowPackageJSON(
      Object.freeze({ name: "wf", version: "1.0.0", [field]: value }),
    );
    if (result instanceof type.errors) throw new Error(result.summary);
    expect(declaredDependencyMap(result[field])).toBeUndefined();
  });

  test.each([["dep"], "dep", { dep: 1 }])(
    "refuses %p as a dependency map",
    (dependencies) => {
      const result = WorkflowPackageJSON({
        name: "wf",
        version: "1.0.0",
        dependencies,
      });
      expect(result instanceof type.errors).toBe(true);
    },
  );
});
