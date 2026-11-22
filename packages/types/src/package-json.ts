// Schema for the subset of `package.json` fields the asset substrate
// and closure tooling read, plus the credential declaration `defineTool`
// takes, which is not a `package.json` field.
//
// Promoted here so the package-registry kind handler (in
// `@intx/hub-sessions`), closure materialization and the workflow child
// share one definition of what a package's manifest must hold.

import { type } from "arktype";

import { normalize } from "./posix-path";

/**
 * A tool factory's static declaration of one provider-backed credential it
 * needs: an abstract handle plus optional scopes. Advisory only -- a request
 * the workflow definition later binds to a concrete credential and the launch-time
 * grant gate authorizes; a declaration consents to nothing on its own. The
 * handle is the key the binding and the runtime delivery use.
 */
export const ToolCredentialHandle = type(/^[a-z0-9][a-z0-9._-]*$/);

export const ToolCredentialDeclaration = type({
  handle: ToolCredentialHandle,
  "scopes?": "string[]",
});
export type ToolCredentialDeclaration = typeof ToolCredentialDeclaration.infer;

/** A validated declaration as code holds it: frozen, so read-only. */
export type ReadonlyToolCredentialDeclaration = {
  readonly [K in keyof ToolCredentialDeclaration]: Readonly<
    ToolCredentialDeclaration[K]
  >;
};

/**
 * The credential declarations for one tool factory, with the unique-handle
 * invariant enforced at parse time: a handle is the binding/delivery key, so a
 * duplicate is a defect `defineTool` and the inert projector must reject rather
 * than let collapse silently downstream.
 */
export const ToolCredentialDeclarationArray =
  ToolCredentialDeclaration.array().narrow((decls, ctx) => {
    const seen = new Set<string>();
    for (const decl of decls) {
      if (seen.has(decl.handle)) {
        return ctx.mustBe(
          `an array with no duplicate credential handles; "${decl.handle}" appears more than once`,
        );
      }
      seen.add(decl.handle);
    }
    return true;
  });
export type ToolCredentialDeclarationArray =
  typeof ToolCredentialDeclarationArray.infer;

/**
 * Required fields plus the `interchange` extensions used to identify
 * interchange packages: `tools` names the module plugin factories are imported
 * from, `workflow` names the module whose evaluation produces a workflow
 * package's `WorkflowDefinition`, `directors` names the module whose exports are
 * the package's custom `defineDirector` factories, `loops` names the module
 * whose exports are the package's `loop` `while`/`carry` functions, and
 * `actions` names the module whose exports are the package's `action` handlers.
 * `loops` and `actions` refs are resolved by export name at establish.
 * `onUndeclaredKey("ignore")` lets the arbitrary upstream npm fields pass
 * through without listing them.
 */
export const PackageJSON = type({
  name: "string",
  version: "string",
  "interchange?": type({
    "tools?": "string",
    "workflow?": "string",
    "directors?": "string",
    "loops?": "string",
    "actions?": "string",
  }).onUndeclaredKey("ignore"),
}).onUndeclaredKey("ignore");
export type PackageJSON = typeof PackageJSON.infer;

// arktype's `Record` admits an array, whose indices and `length` would then
// read as declared package names.
export const DependencyMap = type("Record<string, string>").narrow(
  (map, ctx) =>
    !Array.isArray(map) || ctx.mustBe("an object of package names to ranges"),
);

/**
 * A dependency-map field of a package's manifest as npm reads it: a null
 * field and an empty array are no dependencies. Returns `undefined` for
 * those and the value otherwise, still to be checked as a map. The closure
 * resolver and the store layout both read an ordinary package's fields
 * through this, so neither refuses a manifest the other accepts.
 */
export function lenientDependencyField(value: unknown): unknown {
  if (value === null) return undefined;
  if (Array.isArray(value) && value.length === 0) return undefined;
  return value;
}

/**
 * A dependency-map field read as the closure resolver and the store layout
 * read it, so they and the Hub agree on what a package declares: a null
 * field, an empty array or a `DependencyMap`. It only checks, without a
 * morph, so a frozen manifest validates; `declaredDependencyMap` reads it.
 */
export const DependencyField = type("Record<string, string>")
  .narrow(
    (map, ctx) =>
      !Array.isArray(map) ||
      map.length === 0 ||
      ctx.mustBe("an object of package names to ranges"),
  )
  .or("null");
export type DependencyField = typeof DependencyField.infer;

/** The map a `DependencyField` declares, or `undefined` when it has none. */
export function declaredDependencyMap(
  field: DependencyField | undefined,
): Record<string, string> | undefined {
  return field === null || field === undefined || Array.isArray(field)
    ? undefined
    : field;
}

/**
 * A workflow package's own `package.json`: a `PackageJSON` whose
 * `dependencies` and `optionalDependencies` are validated too, because the
 * definition loader reaches only the packages they declare. Every other
 * manifest stays a `PackageJSON`, so a third-party package whose dependency
 * fields npm tolerates but this schema would not still resolves and loads.
 */
export const WorkflowPackageJSON = PackageJSON.and({
  "dependencies?": DependencyField,
  "optionalDependencies?": DependencyField,
});
export type WorkflowPackageJSON = typeof WorkflowPackageJSON.infer;

/**
 * True when `entry`, a path relative to a package or repository root, stays
 * inside it: an absolute path or a `..` traversal returns false. The check
 * uses POSIX path semantics so the result does not depend on the host's
 * separator or cwd.
 */
export function isContainedEntryPath(entry: string): boolean {
  if (entry.startsWith("/")) {
    return false;
  }
  const normalized = normalize(entry);
  return normalized !== ".." && !normalized.startsWith("../");
}

/**
 * The canonical form of `entry`, a module path from a package's
 * `interchange` fields, or `undefined` when it is not a relative path to a
 * file inside the package. The canonical form is POSIX-normalized with no
 * leading `./`. A segment may hold any character a file URL carries on every
 * runtime, so a closure that builds a URL from the path encodes each
 * segment: not NUL, which no file name holds, and not `?` or `\`, since
 * Bun cannot import a module file whose name holds `?`, and neither Bun nor
 * Node one whose name holds `\`.
 *
 * The workflow definition loader refuses every entry this rejects. Both the
 * push-time workflow validator (single-package workflows) and source-closure
 * resolution (monorepo workflow members) check entries with it so invalid
 * paths fail before they reach the loader. A closure still has to refuse an
 * escape through its own layout, such as a symlink.
 */
export function canonicalEntryPath(entry: string): string | undefined {
  if (/[\0?\\]/.test(entry)) return undefined;
  if (!isContainedEntryPath(entry)) return undefined;
  // A trailing slash, `.` or `..` names a directory.
  const last = entry.split("/").at(-1);
  if (last === "" || last === "." || last === "..") return undefined;
  return normalize(entry);
}

/** Module entry fields the definition loader resolves in a workflow package. */
export const WORKFLOW_ENTRY_FIELDS = [
  "workflow",
  "directors",
  "loops",
  "actions",
] as const;

/**
 * Return a human-readable error reason if any present `interchange` workflow
 * entry field fails `canonicalEntryPath`, or `null` when all present entries
 * are valid package-relative module paths.
 */
export function findInvalidWorkflowEntryPathReason(
  pkg: WorkflowPackageJSON,
): string | null {
  for (const field of WORKFLOW_ENTRY_FIELDS) {
    const fieldEntry = pkg.interchange?.[field];
    if (
      fieldEntry !== undefined &&
      canonicalEntryPath(fieldEntry) === undefined
    ) {
      return `"interchange.${field}" entry ${JSON.stringify(fieldEntry)} must be a package-relative path to a file that does not escape the package`;
    }
  }
  return null;
}

// A dependency name is an npm package name, not a path. Unscoped names are a
// single segment; scoped names are exactly `@scope/name`. A segment holds the
// characters npm allows, which are the ones `encodeURIComponent` leaves as
// they are, so legacy names like `hello~world` still resolve. `.` and `..`
// are not segments -- `name.includes("..")` would also reject a legal name
// like `foo..bar`, so each slash-separated piece is checked on its own. The
// name is also capped at npm's 214-character limit, which keeps a lookup
// keyed by it below NAME_MAX.
const PACKAGE_NAME_SEGMENT = /^[A-Za-z0-9._~!*'()-]+$/;
const NPM_PACKAGE_NAME_MAX_LENGTH = 214;

export function isLegalPackageName(name: string): boolean {
  if (name.length > NPM_PACKAGE_NAME_MAX_LENGTH) return false;
  if (name.startsWith("@")) {
    const parts = name.split("/");
    if (parts.length !== 2) return false;
    const scope = parts[0];
    const pkg = parts[1];
    if (scope === undefined || pkg === undefined) return false;
    return isPackageNameSegment(scope.slice(1)) && isPackageNameSegment(pkg);
  }
  if (name.includes("/")) return false;
  return isPackageNameSegment(name);
}

function isPackageNameSegment(segment: string): boolean {
  return (
    segment !== "." && segment !== ".." && PACKAGE_NAME_SEGMENT.test(segment)
  );
}
