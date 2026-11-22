// A workflow closure laid out on the Node filesystem: the workflow package
// directory with its direct dependencies under `node_modules/`, as the
// closure materializer in `@intx/tool-packaging` lays it out. Modules load
// through Node's own `import()`, so their bare-specifier imports resolve
// against that same tree.

import { promises as fs } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";

import { type } from "arktype";
import { isLegalPackageName, PackageJSON } from "@intx/types/package-json";

import {
  UnreadableClosureDependencyError,
  type ClosureEntry,
  type ClosurePackage,
  type WorkflowClosure,
} from "./workflow-closure";

export interface OpenNodeWorkflowClosureOpts {
  /**
   * Test seam for dynamic import. Production omits this and modules load
   * through the native dynamic-import expression. The argument is the
   * `file://` URL of the resolved entry.
   */
  readonly importModule?: (importUrl: string) => Promise<unknown>;
}

/**
 * Open the workflow package at `packageDir`: the directory holding its
 * `package.json`, with its `node_modules/` already laid out.
 *
 * @throws if `packageDir` cannot be resolved, or the workflow package's
 *   `package.json` is missing, links out of the package, is malformed, or
 *   fails validation
 */
export async function openNodeWorkflowClosure(
  packageDir: string,
  opts: OpenNodeWorkflowClosureOpts = {},
): Promise<WorkflowClosure> {
  const importModule =
    opts.importModule ?? ((url: string) => import(url) as Promise<unknown>);
  // Packages are keyed by real path, so a dependency that resolves back to
  // the workflow package is the same package.
  let workflowReal: string;
  try {
    workflowReal = await fs.realpath(packageDir);
  } catch (cause) {
    throw new Error(
      `workflow package directory ${JSON.stringify(packageDir)} could not be resolved`,
      { cause },
    );
  }
  const root = nodePackage({
    key: workflowReal,
    location: packageDir,
    manifest: await readOwnPackageJSON(workflowReal),
    importModule,
  });

  async function dependency(name: string): Promise<ClosurePackage | undefined> {
    // The name becomes a path below; a name that is not a plain package name
    // could join its way out of `node_modules/`.
    if (!isLegalPackageName(name)) return undefined;
    const slot = path.join(workflowReal, "node_modules", name);
    // The materializer links each pinned package in from its store copy
    // outside the workflow package, under a scope directory of its own
    // making. Any other slot is something the package's own tarball shipped,
    // which no pin backs: a bundled copy, a link that points back inside the
    // package, or one under a scope directory the tarball made a link.
    try {
      if (
        (
          await fs.lstat(path.join(workflowReal, "node_modules"))
        ).isSymbolicLink()
      ) {
        throw bundledDependencyError(name, slot, packageDir);
      }
      if (
        name.startsWith("@") &&
        (await fs.lstat(path.dirname(slot))).isSymbolicLink()
      ) {
        throw bundledDependencyError(name, slot, packageDir);
      }
      if (!(await fs.lstat(slot)).isSymbolicLink()) {
        throw bundledDependencyError(name, slot, packageDir);
      }
      const linked = path.resolve(path.dirname(slot), await fs.readlink(slot));
      if (linked !== workflowReal && isInsideDirectory(workflowReal, linked)) {
        throw bundledDependencyError(name, slot, packageDir);
      }
    } catch (cause) {
      if (isAbsentSlotError(cause)) return undefined;
      if (isUnreadableSlotError(cause)) {
        throw new UnreadableClosureDependencyError(name, { cause });
      }
      throw cause;
    }
    // The store copy the materializer's symlink points at lives outside the
    // `node_modules/` tree, so the package directory is the slot's real path.
    let slotReal: string;
    try {
      slotReal = await fs.realpath(slot);
    } catch (cause) {
      if (isAbsentSlotError(cause)) return undefined;
      if (isUnreadableSlotError(cause)) {
        throw new UnreadableClosureDependencyError(name, { cause });
      }
      throw cause;
    }
    // A store copy that resolves back inside the package is not one either.
    if (
      slotReal !== workflowReal &&
      isInsideDirectory(workflowReal, slotReal)
    ) {
      throw bundledDependencyError(name, slotReal, packageDir);
    }
    try {
      return nodePackage({
        key: slotReal,
        location: slotReal,
        manifest: await readOwnPackageJSON(slotReal),
        importModule,
      });
    } catch (cause) {
      if (isAbsentSlotError(cause) || isUnreadableSlotError(cause)) {
        throw new UnreadableClosureDependencyError(name, { cause });
      }
      throw cause;
    }
  }

  return { root, dependency };
}

function nodePackage(args: {
  key: string;
  location: string;
  manifest: PackageJSON;
  importModule: (importUrl: string) => Promise<unknown>;
}): ClosurePackage {
  const { key, location, manifest, importModule } = args;
  return {
    key,
    location,
    manifest,
    resolveEntry: async (entryRel, fieldLabel): Promise<ClosureEntry> => {
      const entryAbs = await resolveContainedEntry(
        key,
        location,
        entryRel,
        fieldLabel,
      );
      const importUrl = pathToFileURL(entryAbs).href;
      return { import: () => importModule(importUrl) };
    },
  };
}

function bundledDependencyError(
  name: string,
  where: string,
  packageDir: string,
): Error {
  return new Error(
    `workflow dependency ${JSON.stringify(name)} at ${where} is not linked in from outside the workflow package at ${packageDir}, so it is a copy the package bundled rather than a pinned package`,
  );
}

// A slot that is not there: no such entry, a non-directory component on the
// way to it, a symlink cycle behind the link the slot holds, or a path over
// NAME_MAX (precluded by the 214-char npm-name cap, but kept for defense in
// depth).
function isAbsentSlotError(cause: unknown): boolean {
  const code = errnoCode(cause);
  return (
    code === "ENOENT" ||
    code === "ENOTDIR" ||
    code === "ELOOP" ||
    code === "ENAMETOOLONG"
  );
}

// A slot that is there but cannot be read: inaccessible, or a directory where
// its `package.json` should be. EMFILE/ENFILE are deliberately in neither
// set: they signal process-wide file descriptor exhaustion, a systemic
// failure rather than a property of the slot, so they propagate as they are.
// Anything else (e.g. an EINVAL invariant bug) is a programming error and
// must still throw rather than being classified.
function isUnreadableSlotError(cause: unknown): boolean {
  const code = errnoCode(cause);
  return code === "EACCES" || code === "EPERM" || code === "EISDIR";
}

// `readPackageJSON` wraps a read failure in its own Error, so a slot whose
// manifest cannot be read carries its errno code on the wrapped `cause`.
function errnoCode(err: unknown): unknown {
  if (err === null || typeof err !== "object") return undefined;
  if ("code" in err) return err.code;
  if ("cause" in err) return errnoCode(err.cause);
  return undefined;
}

// Whether `target` is `dir` or lies under it, for two realpaths. Comparing
// prefixes would need a separator after `dir`, which a filesystem root
// already ends with.
function isInsideDirectory(dir: string, target: string): boolean {
  const rel = path.relative(dir, target);
  return (
    rel !== ".." && !rel.startsWith(`..${path.sep}`) && !path.isAbsolute(rel)
  );
}

// A package's directory confines the entries its manifest names, so the
// manifest must be inside it: one that links out of it would stand for a
// package the directory does not hold.
async function readOwnPackageJSON(
  packageDirReal: string,
): Promise<PackageJSON> {
  let manifestReal: string;
  try {
    manifestReal = await fs.realpath(path.join(packageDirReal, "package.json"));
  } catch (cause) {
    throw new Error(
      `cannot read package.json for package at ${packageDirReal}`,
      { cause },
    );
  }
  if (!isInsideDirectory(packageDirReal, manifestReal)) {
    throw new Error(
      `package.json for package at ${packageDirReal} links out of the package directory to ${manifestReal}`,
    );
  }
  return readPackageJSON(manifestReal, packageDirReal);
}

async function readPackageJSON(
  manifestPath: string,
  packageDir: string,
): Promise<PackageJSON> {
  let raw: string;
  try {
    raw = await fs.readFile(manifestPath, "utf8");
  } catch (cause) {
    throw new Error(`cannot read package.json for package at ${packageDir}`, {
      cause,
    });
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (cause) {
    throw new Error(`malformed package.json for package at ${packageDir}`, {
      cause,
    });
  }
  const validated = PackageJSON(parsed);
  if (validated instanceof type.errors) {
    throw new Error(
      `package.json for package at ${packageDir} failed validation: ${validated.summary}`,
    );
  }
  return validated;
}

/**
 * Resolve `entryRel` against `packageDirReal`, the package directory's real
 * path taken when the closure opened, and confine the result to it. Errors
 * name the package by `shownDir`. `entryRel` originates from the package's
 * `package.json` and crosses the trust boundary into the child process,
 * so an escape through a symlink in the closure's `node_modules` layout
 * would let a malicious package import any file the child can read. The
 * loader passes only canonical entries, which stay inside the package as
 * strings. The entry is realpath'd too, so the comparison holds even when
 * the closure lives under a symlinked temp root (macOS resolves `/tmp` to
 * `/private/tmp`).
 */
async function resolveContainedEntry(
  packageDirReal: string,
  shownDir: string,
  entryRel: string,
  fieldLabel: string,
): Promise<string> {
  const entryAbs = path.resolve(packageDirReal, entryRel);

  let realEntryAbs: string;
  try {
    realEntryAbs = await fs.realpath(entryAbs);
  } catch (cause) {
    throw new Error(
      `${fieldLabel} entry path ${JSON.stringify(entryRel)} for workflow package at ${shownDir} could not be resolved`,
      { cause },
    );
  }
  if (!isInsideDirectory(packageDirReal, realEntryAbs)) {
    throw new Error(
      `${fieldLabel} entry path ${JSON.stringify(entryRel)} for workflow package at ${shownDir} escapes the package directory via a symlink`,
    );
  }
  // A runtime can import a directory through its index file, and another
  // host refuses one, so only a file loads the same everywhere.
  const entryStat = await fs.stat(realEntryAbs);
  if (!entryStat.isFile()) {
    const kind = entryStat.isDirectory() ? "a directory" : "a non-file";
    throw new Error(
      `${fieldLabel} entry path ${JSON.stringify(entryRel)} for workflow package at ${shownDir} names ${kind}, not a module file`,
    );
  }
  return realEntryAbs;
}
