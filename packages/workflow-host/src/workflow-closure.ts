// The workflow's code closure as the definition loader sees it: the
// workflow package and the direct dependencies it names, each with its
// manifest and the modules its manifest points at. Where the closure lives
// -- a `node_modules/` tree on disk, a bundle, an isolate's module map -- is
// the host's choice; `openNodeWorkflowClosure` is the on-disk one.

import type { PackageJSON } from "@intx/types/package-json";

/** One module a package's manifest names, ready to evaluate. */
export interface ClosureEntry {
  /** Evaluate the module and return its namespace object. */
  import(): Promise<unknown>;
}

/** One package of a workflow closure. */
export interface ClosurePackage {
  /**
   * Identity of the package within the closure: two handles that reach the
   * same package carry the same key.
   */
  readonly key: string;
  /** Where the package lives, for error messages. */
  readonly location: string;
  /** The package's validated `package.json`. */
  readonly manifest: PackageJSON;
  /**
   * Resolve `entryRel`, a module path from this package's own manifest
   * field `fieldLabel`, in the canonical form of `canonicalEntryPath`. Its
   * segments may hold any character but NUL, `?` and `\`, so a closure
   * that builds a URL from it encodes each segment. This rejects a path that still leads outside the
   * package through the closure's layout, such as a symlink, so a manifest
   * cannot name a module the closure does not contain, and one that names a
   * directory, which one host imports through its index and another refuses.
   */
  resolveEntry(entryRel: string, fieldLabel: string): Promise<ClosureEntry>;
}

/**
 * The workflow package's manifest as the closure read it. It keeps
 * `dependencies` and `optionalDependencies` as the package declares them:
 * the loader reaches only the packages they name, and checks them itself.
 */
export type WorkflowRootManifest = PackageJSON & {
  readonly dependencies?: unknown;
  readonly optionalDependencies?: unknown;
};

/** The workflow package of a closure and the dependencies it can reach. */
export interface WorkflowClosure {
  readonly root: ClosurePackage & { readonly manifest: WorkflowRootManifest };
  /**
   * The package the closure holds as the workflow package's direct
   * dependency `name`, or `undefined` when it holds none under that name.
   * `name` is a legal npm package name the workflow package's manifest
   * declares as a dependency; the caller checks that the returned manifest
   * names it. Throws `UnreadableClosureDependencyError` when the
   * closure holds something under `name` whose manifest it cannot read, and
   * any other error when the lookup itself fails, the manifest it read is
   * malformed, or what it holds under `name` is a copy the workflow package
   * bundled rather than a package the closure pinned.
   */
  dependency(name: string): Promise<ClosurePackage | undefined>;
}

/**
 * Open the closure a host's materializer produced. `closureRef` is opaque to
 * everything between the two: the materializer mints it and the opener reads
 * it. `openNodeWorkflowClosure` takes a package directory.
 */
export type WorkflowClosureOpener = (
  closureRef: string,
) => Promise<WorkflowClosure>;

/** A dependency slot exists but cannot be read as a package. */
export class UnreadableClosureDependencyError extends Error {
  constructor(
    readonly dependencyName: string,
    options: { cause: unknown },
  ) {
    super(
      `dependency ${JSON.stringify(dependencyName)} of the workflow closure cannot be read as a package`,
      options,
    );
    this.name = "UnreadableClosureDependencyError";
  }
}
