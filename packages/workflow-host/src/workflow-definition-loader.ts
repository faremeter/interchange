// Workflow-definition loader: the code-evaluation step the sidecar
// child performs during probe and deploy.
//
// The closure-materialization machinery in `@intx/tool-packaging`
// fetches, verifies, extracts, and lays out an installed workflow
// package and its dependency closure. This module takes that closure as a
// `WorkflowClosure`, reads the workflow package's manifest, imports the
// module named by the `interchange.workflow` field, and evaluates it: the
// module's `defineWorkflow(...)` call produces a `WorkflowDefinition`,
// which is validated at this boundary before being returned.
//
// Materialization is deliberately NOT done here. `@intx/workflow-host`
// stays free of a `@intx/tool-packaging` dependency, so the caller runs
// the closure machinery and hands the resulting closure in. This module
// only performs the import + evaluate + validate step, which is the part
// that must run inside the child's address space because it evaluates
// author code. Where the closure lives is the `WorkflowClosure`'s concern;
// `openNodeWorkflowClosure` reads one laid out on disk.

import { type } from "arktype";
import { getLogger } from "@intx/log";
import {
  createWorkflowDirectorRegistry,
  isAnnotatedDirectorFactory,
  isAnnotatedPluginFactory,
  isOwnedDirectorId,
  UnknownDirectorIdError,
  validateNamespacedId,
  type AnnotatedDirectorFactory,
  type AnnotatedPluginFactory,
  type BaseEnv,
  type DirectorRegistry,
  type ToolDeclaration,
} from "@intx/agent/authoring";
import {
  canonicalEntryPath,
  declaredDependencyMap,
  isLegalPackageName,
  WorkflowPackageJSON,
} from "@intx/types/package-json";
import { workflowDefinitionEnvelopeSchema } from "@intx/types/workflow-definition";
import {
  EXECUTABLE_STEP_DESCENT,
  extractAgent,
  walkWorkflowSteps,
  type WorkflowDefinition,
} from "@intx/workflow/definition";
import {
  collectDeclaredPluginNames,
  projectLiveToInert,
  type InertWorkflowDefinition,
} from "@intx/workflow/projection";
import type { ActionHandler, LoopFn, LoopFnRegistry } from "@intx/workflow";

import {
  UnreadableClosureDependencyError,
  type ClosureEntry,
  type ClosurePackage,
  type WorkflowClosure,
} from "./workflow-closure";

const logger = getLogger(["workflow-host", "definition-loader"]);

export interface LoadWorkflowDefinitionFromClosureArgs {
  /** The materialized workflow closure. */
  readonly closure: WorkflowClosure;
}

/**
 * Import the `interchange.workflow` entry from a materialized workflow
 * package closure, evaluate it, and return the validated
 * `WorkflowDefinition` its `defineWorkflow(...)` call produced.
 *
 * @param args - the materialized workflow closure
 * @returns the validated `WorkflowDefinition`
 * @throws if the workflow package's manifest fails validation, the package
 *   declares no `interchange.workflow` entry, the entry is not a relative
 *   path to a file inside the package, the module cannot be imported, or
 *   its evaluation does not
 *   produce exactly one value that validates as a `WorkflowDefinition`
 */
export async function loadWorkflowDefinitionFromClosure(
  args: LoadWorkflowDefinitionFromClosureArgs,
): Promise<WorkflowDefinition> {
  const { root } = args.closure;
  // Checked before the entry runs, so a manifest that would fail a later
  // plugin or director lookup fails every probe and boot the same way.
  validatedRootManifest(args.closure);
  const entryRel = root.manifest.interchange?.workflow;
  if (entryRel === undefined) {
    throw new Error(
      `workflow package at ${root.location} has no "interchange.workflow" field in package.json`,
    );
  }

  const mod = await importManifestModule(
    root,
    entryRel,
    "interchange.workflow",
    `workflow package at ${root.location}`,
  );

  const definition = selectWorkflowDefinition(mod, root.location, entryRel);
  logger.debug`loaded workflow definition ${definition.id} from ${root.location}`;
  return definition;
}

export interface LoadWorkflowDirectorRegistryFromClosureArgs {
  /**
   * The materialized workflow closure -- the same closure
   * `loadWorkflowDefinitionFromClosure` reads. Both the approval-time probe
   * and the run-child call this over the SAME frozen closure, so the
   * director set they compose cannot drift.
   */
  readonly closure: WorkflowClosure;
  /**
   * The `WorkflowDefinition` whose director refs select which packages to
   * load: only the packages the referenced ids name are imported, so an
   * unreferenced dependency's directors module can neither fail nor slow
   * the deploy.
   */
  readonly definition: WorkflowDefinition;
}

/**
 * Compose the `DirectorRegistry` for a workflow closure: the built-in
 * default plus the `defineDirector` factories the definition's referenced
 * director ids resolve to. Resolution is by id prefix -- a director id is
 * `<package-name>/<local-name>`, so the prefix names the shipping package.
 * An id prefixed by the workflow package's own name resolves to its own
 * `interchange.directors` module; any other prefix names a direct
 * dependency of the workflow package, which the closure resolves
 * (`WorkflowClosure.dependency`). The dependency's `package.json` `name`
 * must equal that prefix. A prefix the workflow package does not declare,
 * the closure holds no readable package for, or whose manifest name does
 * not match, contributes nothing: the id stays unregistered and
 * `registry.resolve` reports it unknown, which the probe surfaces as the
 * "unresolvable director" deploy failure and `eagerlyResolveDirectors` as a
 * failed child boot. Every loaded package's exported ids must sit under its
 * own name, so the approved `director:<id>` grant names the package whose
 * code runs.
 *
 * @throws if the workflow package's dependency fields are malformed, the
 *   closure's `dependency` lookup fails with anything other than
 *   `UnreadableClosureDependencyError` (such as a bundled copy or a
 *   malformed manifest), a directors entry is not a relative path to a file
 *   inside its package, a module cannot be imported, it exports no
 *   `AnnotatedDirectorFactory` value, or an exported factory's id lies
 *   outside the package's own namespace
 */
export async function loadWorkflowDirectorRegistryFromClosure(
  args: LoadWorkflowDirectorRegistryFromClosureArgs,
): Promise<DirectorRegistry> {
  const visited = new Set<string>();
  const loaded: AnnotatedDirectorFactory<unknown, BaseEnv>[] = [];
  const declares = declaredDependencies(args.closure);
  for (const id of collectDirectorIds(args.definition)) {
    // The built-in default is always registered and `@intx/agent` is
    // platform code, not a closure package -- no prefix under that name
    // may route into the closure's `@intx/agent` slot. The package ships no
    // `interchange.directors`.
    const slash = id.lastIndexOf("/");
    if (slash > 0 && id.slice(0, slash) === "@intx/agent") continue;
    const pkg = await resolveDirectorPackage(args.closure, declares, id);
    if (pkg === undefined || visited.has(pkg.key)) continue;
    visited.add(pkg.key);
    loaded.push(...(await loadDirectorFactoriesFromPackage(pkg)));
  }
  logger.debug`loaded ${String(loaded.length)} custom director(s) for the closure at ${args.closure.root.location}`;
  return createWorkflowDirectorRegistry(loaded);
}

/** Where a director the definition names must come from, for the errors
 * that report one the closure does not provide. */
export const DIRECTOR_SOURCE =
  'a director comes from the interchange.directors module of the workflow package or of a package it lists in "dependencies" or "optionalDependencies", and that module must export it';

/**
 * Resolve each director id the definition's steps name against `directors`,
 * the registry `loadWorkflowDirectorRegistryFromClosure` loaded for it, so a
 * deployment whose closure does not provide one fails at boot rather than
 * when that step runs.
 *
 * @throws for the first id `directors` does not register
 */
export function eagerlyResolveDirectors(
  definition: WorkflowDefinition,
  directors: DirectorRegistry,
): void {
  for (const id of collectDirectorIds(definition)) {
    try {
      directors.resolve({ id, config: undefined });
    } catch (cause) {
      if (!(cause instanceof UnknownDirectorIdError)) throw cause;
      throw new Error(
        `the workflow names director ${JSON.stringify(id)}, which its closure does not provide; ${DIRECTOR_SOURCE}`,
        { cause },
      );
    }
  }
}

/**
 * The distinct director ids the definition's steps explicitly name, over the
 * same traversal the deploy-time capability walk uses
 * (`EXECUTABLE_STEP_DESCENT`: loop bodies, inline onTrigger sections, and
 * inline childWorkflow bodies), so the set loaded here covers every ref the
 * walk will resolve. Steps without a `director` field fall back to the
 * built-in default at resolve time and contribute no id.
 */
function collectDirectorIds(definition: WorkflowDefinition): string[] {
  const ids = new Set<string>();
  walkWorkflowSteps({
    definition,
    descent: EXECUTABLE_STEP_DESCENT,
    context: "director id collection: ",
    visit: ({ step }) => {
      const agent = extractAgent(step);
      if (agent?.director !== undefined) {
        ids.add(agent.director.id);
      }
    },
  });
  return [...ids];
}

/**
 * The package a director id routes to: the id's prefix (everything before
 * the last `/`) is the shipping package's name, gated as an npm package name
 * rather than taken as a path. A prefix equal to the workflow package's own
 * name resolves to the workflow package itself; any other prefix resolves
 * as a direct dependency of that name. `undefined` when the id fails
 * `validateNamespacedId`, carries no legal package prefix, names a package
 * the workflow package does not declare as a dependency, or the closure
 * holds no readable package of that name, or holds one whose manifest names
 * itself differently, so a mismatched slot cannot stand in for the named
 * package; the id then stays unregistered. Throws when the workflow
 * package's dependency fields are malformed, and passes on any error of the
 * closure's `dependency` lookup other than `UnreadableClosureDependencyError`.
 */
async function resolveDirectorPackage(
  closure: WorkflowClosure,
  declares: (name: string) => boolean,
  directorId: string,
): Promise<ClosurePackage | undefined> {
  try {
    validateNamespacedId(directorId);
  } catch {
    return undefined;
  }
  const slash = directorId.lastIndexOf("/");
  if (slash <= 0) return undefined;
  const packageName = directorId.slice(0, slash);
  if (!isLegalPackageName(packageName)) return undefined;
  if (packageName === closure.root.manifest.name) return closure.root;
  if (!declares(packageName)) return undefined;
  let pkg: ClosurePackage | undefined;
  try {
    pkg = await closure.dependency(packageName);
  } catch (cause) {
    // A slot the closure cannot read leaves the director unregistered, as a
    // missing one does; the probe then reports it unresolvable.
    if (cause instanceof UnreadableClosureDependencyError) return undefined;
    throw cause;
  }
  return pkg?.manifest.name === packageName ? pkg : undefined;
}

// The workflow package's manifest decides which packages are its direct
// dependencies: a closure can hold others, such as the packages a tarball's
// bundled `node_modules` brings along. The declaration is checked here, for
// every closure, rather than trusted to how the closure read the manifest:
// once per loader call, when its first lookup needs it.
function declaredDependencies(
  closure: WorkflowClosure,
): (name: string) => boolean {
  let manifest: WorkflowPackageJSON | undefined;
  return (name) => {
    manifest ??= validatedRootManifest(closure);
    return [manifest.dependencies, manifest.optionalDependencies].some(
      (field) => Object.hasOwn(declaredDependencyMap(field) ?? {}, name),
    );
  };
}

function validatedRootManifest(closure: WorkflowClosure): WorkflowPackageJSON {
  const manifest = WorkflowPackageJSON(closure.root.manifest);
  if (manifest instanceof type.errors) {
    throw new Error(
      `package.json for workflow package at ${closure.root.location} failed validation: ${manifest.summary}`,
    );
  }
  return manifest;
}

/**
 * Resolve the module a package's manifest field `fieldLabel` names. The
 * manifest crosses a trust boundary, so an entry that is not a canonical
 * module path inside the package is refused here for every closure; the
 * closure then refuses a path that leaves the package through its own
 * layout, such as a symlink on disk.
 */
async function resolveManifestEntry(
  pkg: ClosurePackage,
  entryRel: string,
  fieldLabel: string,
): Promise<ClosureEntry> {
  const canonical = canonicalEntryPath(entryRel);
  if (canonical === undefined) {
    throw new Error(
      `${fieldLabel} entry path ${JSON.stringify(entryRel)} is not a module path inside package ${pkg.manifest.name} at ${pkg.location}; an entry is a relative path to a file inside its package`,
    );
  }
  return pkg.resolveEntry(canonical, fieldLabel);
}

async function importManifestModule(
  pkg: ClosurePackage,
  entryRel: string,
  fieldLabel: string,
  packageLabel: string,
): Promise<object> {
  const entry = await resolveManifestEntry(pkg, entryRel, fieldLabel);
  let mod: unknown;
  try {
    mod = await entry.import();
  } catch (cause) {
    throw new Error(
      `failed to import ${fieldLabel} entry ${JSON.stringify(entryRel)} for ${packageLabel}`,
      { cause },
    );
  }
  if (mod === null || typeof mod !== "object") {
    throw new Error(
      `${fieldLabel} entry ${JSON.stringify(entryRel)} for ${packageLabel} did not evaluate to a module object`,
    );
  }
  return mod;
}

/**
 * Load the `AnnotatedDirectorFactory` exports of ONE package's
 * `interchange.directors` module. A package with no `interchange.directors`
 * field contributes an empty list.
 *
 * Every exported factory id must sit under the shipping package's own name
 * (`<pkgJson.name>/<suffix>`): the operator approves `director:<id>` only,
 * so the id prefix is the only thing that ties the approved grant to the
 * package whose code runs.
 *
 * @throws if the entry is not a relative path to a file inside the package,
 *   the module cannot be imported, it exports no `AnnotatedDirectorFactory`
 *   value, or an
 *   exported factory's id lies outside the package's own namespace
 */
async function loadDirectorFactoriesFromPackage(
  pkg: ClosurePackage,
): Promise<AnnotatedDirectorFactory<unknown, BaseEnv>[]> {
  const entryRel = pkg.manifest.interchange?.directors;
  if (entryRel === undefined) {
    return [];
  }

  const mod = await importManifestModule(
    pkg,
    entryRel,
    "interchange.directors",
    `package at ${pkg.location}`,
  );

  const loaded = Object.values(mod).filter(isAnnotatedDirectorFactory);
  if (loaded.length === 0) {
    throw new Error(
      `interchange.directors entry ${JSON.stringify(entryRel)} for package at ${pkg.location} exported no AnnotatedDirectorFactory values`,
    );
  }
  for (const factory of loaded) {
    if (!isOwnedDirectorId(factory.id, pkg.manifest.name)) {
      throw new Error(
        `interchange.directors entry ${JSON.stringify(entryRel)} for package at ${pkg.location} exports director ${JSON.stringify(factory.id)} outside the package's own namespace ${JSON.stringify(pkg.manifest.name)}`,
      );
    }
  }
  logger.debug`loaded ${String(loaded.length)} custom director(s) from ${pkg.location}`;
  return loaded;
}

/**
 * Resolve the workflow package's `interchange.directors`,
 * `interchange.loops` and `interchange.actions` entries without evaluating
 * them, as a child does before it imports one. A probe calls this so it
 * refuses an entry no child could open, whether or not the definition
 * reaches it: a child opens the loops and actions modules only at boot, and
 * the directors module only for a director the definition names.
 *
 * @throws if an entry is not a relative path to a file inside the package
 */
export async function resolveWorkflowModuleEntries(args: {
  readonly closure: WorkflowClosure;
}): Promise<void> {
  const { root } = args.closure;
  for (const field of ["directors", "loops", "actions"] as const) {
    const entryRel = root.manifest.interchange?.[field];
    if (entryRel === undefined) continue;
    await resolveManifestEntry(root, entryRel, `interchange.${field}`);
  }
}

export interface LoadWorkflowLoopFnsFromClosureArgs {
  /**
   * The materialized workflow closure -- the same closure
   * `loadWorkflowDefinitionFromClosure` reads.
   */
  readonly closure: WorkflowClosure;
}

/**
 * Compose the `LoopFnRegistry` for a workflow closure from the closure
 * package's OWN `interchange.loops` module. A `loop` primitive's `while` and
 * `carry` refs resolve by EXPORT NAME against that module's exports.
 *
 * Unlike directors there is NO built-in default: a package with no
 * `interchange.loops` field composes to an EMPTY registry that throws on any
 * ref lookup. A workflow that declares a `loop` but ships no loops module thus
 * fails closed when its refs are resolved (eagerly, at establish); a workflow
 * with no `loop` primitive never resolves a ref, so an absent field is valid
 * there. Loading OUTSIDE the definition-hash re-verify is safe: the approved
 * hash pins each ref string, and the closure's SRI pins the module bytes.
 *
 * @throws (from the returned registry) if a requested ref names no export, or
 *   names an export that is not a function.
 * @throws if the loops entry is not a relative path to a file inside the
 *   package or cannot be imported.
 */
export async function loadWorkflowLoopFnsFromClosure(
  args: LoadWorkflowLoopFnsFromClosureArgs,
): Promise<LoopFnRegistry> {
  const { root } = args.closure;
  const entryRel = root.manifest.interchange?.loops;
  if (entryRel === undefined) {
    // No loops module. A workflow with no loop primitive never calls this; one
    // that declares a loop fails closed here when its ref is resolved.
    return (ref: string): LoopFn => {
      throw new Error(
        `loop fn ${JSON.stringify(ref)} was requested, but the workflow package at ${root.location} declares no interchange.loops module`,
      );
    };
  }

  const mod = await importManifestModule(
    root,
    entryRel,
    "interchange.loops",
    `workflow package at ${root.location}`,
  );
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- module namespace object: loop fns resolve by export name
  const loopModule = mod as Record<string, unknown>;
  logger.debug`loaded interchange.loops module from ${root.location}`;
  return (ref: string): LoopFn => {
    const fn = moduleExport(loopModule, ref);
    if (typeof fn !== "function") {
      throw new Error(
        `interchange.loops entry ${JSON.stringify(entryRel)} for workflow package at ${root.location} exports no loop fn named ${JSON.stringify(ref)}`,
      );
    }
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- resolved by export name; the loop runtime applies it as a pure (childOutput, carryState) fn
    return fn as LoopFn;
  };
}

// A closure may hand back a plain object rather than a module namespace, and
// only its own properties are exports: `toString` is not one.
function moduleExport(mod: Record<string, unknown>, name: string): unknown {
  return Object.hasOwn(mod, name) ? mod[name] : undefined;
}

export interface LoadWorkflowActionHandlersFromClosureArgs {
  /** The materialized workflow closure. */
  readonly closure: WorkflowClosure;
}

/**
 * Compose the action-handler resolver for a workflow closure from the closure
 * package's OWN `interchange.actions` module. An `action` primitive's `handler`
 * ref resolves by EXPORT NAME against that module's exports.
 *
 * Mirrors {@link loadWorkflowLoopFnsFromClosure}: there is NO built-in default,
 * so a package with no `interchange.actions` field composes to a resolver that
 * throws on any lookup. A workflow that declares an `action` but ships no
 * actions module fails closed when its handler is resolved (eagerly, at
 * establish); a workflow with no `action` primitive never resolves a handler.
 * Loading OUTSIDE the definition-hash re-verify is safe: the approved hash pins
 * each handler ref string, and the closure's SRI pins the module bytes.
 *
 * @throws (from the returned resolver) if a requested ref names no export, or an
 *   export that is not a function.
 * @throws if the actions entry is not a relative path to a file inside the
 *   package or cannot be imported.
 */
export async function loadWorkflowActionHandlersFromClosure(
  args: LoadWorkflowActionHandlersFromClosureArgs,
): Promise<(ref: string) => ActionHandler> {
  const { root } = args.closure;
  const entryRel = root.manifest.interchange?.actions;
  if (entryRel === undefined) {
    return (ref: string): ActionHandler => {
      throw new Error(
        `action handler ${JSON.stringify(ref)} was requested, but the workflow package at ${root.location} declares no interchange.actions module`,
      );
    };
  }

  const mod = await importManifestModule(
    root,
    entryRel,
    "interchange.actions",
    `workflow package at ${root.location}`,
  );
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- module namespace object: action handlers resolve by export name
  const actionModule = mod as Record<string, unknown>;
  logger.debug`loaded interchange.actions module from ${root.location}`;
  return (ref: string): ActionHandler => {
    const fn = moduleExport(actionModule, ref);
    if (typeof fn !== "function") {
      throw new Error(
        `interchange.actions entry ${JSON.stringify(entryRel)} for workflow package at ${root.location} exports no action handler named ${JSON.stringify(ref)}`,
      );
    }
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- resolved by export name; invoked as an ActionHandler (input, ctx, signal) by createDefaultActionInvoker
    return fn as ActionHandler;
  };
}

export interface LoadWorkflowPluginsFromClosureArgs {
  /**
   * The materialized workflow closure -- the same closure
   * `loadWorkflowDefinitionFromClosure` reads. Each declared plugin package
   * resolves only as a dependency the workflow package's manifest declares.
   */
  readonly closure: WorkflowClosure;
  /**
   * Plugin-package names the workflow's agents declare via
   * `AgentDefinition.plugins` (`["@intx/tools-lsp"]`). Each MUST be a
   * direct dependency of the workflow package. Empty is valid (no plugins).
   */
  readonly plugins: readonly string[];
}

/**
 * Import each declared plugin package's `interchange.tools` module from the
 * materialized workflow closure and collect the `AnnotatedPluginFactory`
 * values it exports. A source-ref workflow contributes no plugin factory
 * through its agent definition (a plugin has no agent slot), so the child
 * materializes the declared plugins straight from the already-laid-out closure
 * -- no re-download, no manifest -- and feeds them into the existing per-step
 * plugin chain. The closure bytes were SRI-verified when the deploy applied the
 * frozen closure, and resolution reaches the same dependencies the workflow
 * entry's imports use.
 *
 * @throws if a declared plugin package cannot be resolved, declares no
 *   `interchange.tools` entry, the entry is not a relative path to a file
 *   inside the package, cannot be imported, or exports no
 *   `AnnotatedPluginFactory` value
 */
export async function loadWorkflowPluginFactoriesFromClosure(
  args: LoadWorkflowPluginsFromClosureArgs,
): Promise<AnnotatedPluginFactory[]> {
  const out: AnnotatedPluginFactory[] = [];
  const declares = declaredDependencies(args.closure);
  for (const pluginName of args.plugins) {
    out.push(
      ...(await loadPluginPackageFactories(args.closure, declares, pluginName)),
    );
  }
  return out;
}

/**
 * Read the static tool `definitions` each declared plugin package
 * contributes, keyed by plugin-package name, WITHOUT retaining the plugin
 * factory (so the caller never instantiates a plugin, which for LSP would
 * start a subprocess). This is the probe/capability-walk counterpart to
 * `loadWorkflowPluginFactoriesFromClosure`: it loads the SAME plugin module
 * from the SAME frozen closure so the tool grant surface the walk approves
 * matches the plugin the run-child materializes.
 *
 * A plugin package that exports plugin factories but declares no tool
 * definitions (a middleware-only plugin) maps to an empty array -- valid,
 * it contributes no tool grant.
 *
 * @throws under the same conditions as `loadWorkflowPluginFactoriesFromClosure`
 */
export async function loadWorkflowPluginToolDefinitionsFromClosure(
  args: LoadWorkflowPluginsFromClosureArgs,
): Promise<Map<string, readonly ToolDeclaration[]>> {
  const byPackage = new Map<string, readonly ToolDeclaration[]>();
  const declares = declaredDependencies(args.closure);
  for (const pluginName of args.plugins) {
    const factories = await loadPluginPackageFactories(
      args.closure,
      declares,
      pluginName,
    );
    const definitions: ToolDeclaration[] = [];
    for (const factory of factories) {
      definitions.push(...factory.definitions);
    }
    byPackage.set(pluginName, definitions);
  }
  return byPackage;
}

/**
 * Project a definition evaluated from a materialized closure to its inert
 * wire form. The projection hashes each declared plugin's tools, which live
 * in the plugin package rather than the definition, so they are read from the
 * same closure.
 */
export async function projectWorkflowDefinitionFromClosure(args: {
  readonly closure: WorkflowClosure;
  readonly definition: WorkflowDefinition;
}): Promise<InertWorkflowDefinition> {
  const pluginTools = await loadWorkflowPluginToolDefinitionsFromClosure({
    closure: args.closure,
    plugins: collectDeclaredPluginNames(args.definition),
  });
  return projectLiveToInert(args.definition, pluginTools);
}

/**
 * The workflow package's direct dependency `pluginName`. The plugin name is
 * what the operator approves the plugin's tools under, so the package found
 * under it must name itself the same.
 *
 * @throws if `pluginName` is not a legal npm package name, the workflow
 *   package's dependency fields are malformed or do not declare it, the
 *   closure holds no readable package under it, or the package names itself
 *   differently;
 *   a malformed or invalid manifest throws the closure's own error, which
 *   names the problem
 */
async function resolvePluginPackage(
  closure: WorkflowClosure,
  declares: (name: string) => boolean,
  pluginName: string,
): Promise<ClosurePackage> {
  if (!isLegalPackageName(pluginName)) {
    throw new Error(
      `plugin package ${JSON.stringify(pluginName)} is not a legal npm package name, so it cannot name a dependency of the workflow package`,
    );
  }
  if (!declares(pluginName)) {
    throw new Error(
      `plugin package ${JSON.stringify(pluginName)} is not a direct dependency of the workflow package ${JSON.stringify(closure.root.manifest.name)}; a plugin must be declared in its "dependencies" or "optionalDependencies"`,
    );
  }
  let pkg: ClosurePackage | undefined;
  try {
    pkg = await closure.dependency(pluginName);
  } catch (cause) {
    if (cause instanceof UnreadableClosureDependencyError) {
      throw new Error(
        `plugin package ${JSON.stringify(pluginName)} could not be read from the workflow closure at ${closure.root.location}`,
        { cause },
      );
    }
    throw cause;
  }
  if (pkg === undefined) {
    throw new Error(
      `plugin package ${JSON.stringify(pluginName)} is a dependency of the workflow package, but the workflow closure at ${closure.root.location} holds no package under that name`,
    );
  }
  if (pkg.manifest.name !== pluginName) {
    throw new Error(
      `plugin package ${JSON.stringify(pluginName)} resolves to a package at ${pkg.location} whose package.json names it ${JSON.stringify(pkg.manifest.name)}; a plugin must be installed under its own name`,
    );
  }
  return pkg;
}

async function loadPluginPackageFactories(
  closure: WorkflowClosure,
  declares: (name: string) => boolean,
  pluginName: string,
): Promise<AnnotatedPluginFactory[]> {
  const pkg = await resolvePluginPackage(closure, declares, pluginName);

  const entryRel = pkg.manifest.interchange?.tools;
  if (entryRel === undefined) {
    throw new Error(
      `plugin package ${JSON.stringify(pluginName)} at ${pkg.location} declares no "interchange.tools" entry; it is not a tool package`,
    );
  }

  const mod = await importManifestModule(
    pkg,
    entryRel,
    "interchange.tools",
    `plugin package ${JSON.stringify(pluginName)} at ${pkg.location}`,
  );

  const factories = Object.values(mod).filter(isAnnotatedPluginFactory);
  if (factories.length === 0) {
    throw new Error(
      `interchange.tools entry ${JSON.stringify(entryRel)} for plugin package ${JSON.stringify(pluginName)} at ${pkg.location} exported no AnnotatedPluginFactory values; a package named in an agent's plugins list must export a definePlugin factory`,
    );
  }
  logger.debug`loaded ${String(factories.length)} plugin factory(ies) from ${pluginName} at ${pkg.location}`;
  return factories;
}

/**
 * Pick the single `WorkflowDefinition` the entry module produces. A
 * workflow package's entry evaluates one `defineWorkflow(...)` call and
 * exposes its result as an export (by convention `export default`, but a
 * named export is accepted too). Every export is validated against the
 * envelope schema; exactly one must pass. Zero or more than one is a
 * malformed workflow package and fails loudly rather than guessing.
 */
function selectWorkflowDefinition(
  mod: object,
  location: string,
  entryRel: string,
): WorkflowDefinition {
  const matches: WorkflowDefinition[] = [];
  for (const value of Object.values(mod)) {
    const validated = workflowDefinitionEnvelopeSchema(value);
    if (validated instanceof type.errors) {
      continue;
    }
    // The envelope schema enforces the cross-cutting structural shape
    // (`id`, `triggers`, `steps`, `stepOrder`); the per-primitive narrow
    // lives downstream in the runtime that hydrates the definition. This
    // mirrors the boundary the repo's other `WorkflowDefinition` readers
    // use (see `run-child.ts`, `spawn-child.ts`).
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- envelope schema enforces structural shape; primitive narrows live downstream in the runtime body
    matches.push(validated as unknown as WorkflowDefinition);
  }

  if (matches.length === 0) {
    throw new Error(
      `interchange.workflow entry ${JSON.stringify(entryRel)} for workflow package at ${location} exported no value that validates as a WorkflowDefinition`,
    );
  }
  if (matches.length > 1) {
    throw new Error(
      `interchange.workflow entry ${JSON.stringify(entryRel)} for workflow package at ${location} exported ${String(matches.length)} WorkflowDefinition values; the entry must produce exactly one`,
    );
  }
  const [definition] = matches;
  if (definition === undefined) {
    throw new Error(
      `interchange.workflow entry ${JSON.stringify(entryRel)} for workflow package at ${location} produced no WorkflowDefinition`,
    );
  }
  return definition;
}
