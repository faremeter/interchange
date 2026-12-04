import { readFileSync } from "node:fs";
import { builtinModules } from "node:module";
import { dirname, extname, join } from "node:path";

// The module graph an entry loads when it is evaluated unbundled. The walk
// follows every import a module makes -- static, re-exported, `require`d
// and literal dynamic -- through workspace and third-party packages alike;
// a bundler would drop some of these edges, such as a barrel's unused
// re-exports, a module evaluator does not. Packages resolve under this
// process's conditions, which include `node`, so a package that ships a
// separate Node build is walked in that build.

const repoRoot = join(import.meta.dir, "..", "..");
const NODE_BUILTINS = new Set(builtinModules);
const NODE_GLOBALS = [
  "process",
  "Bun",
  "Buffer",
  "global",
  "__dirname",
  "__filename",
];

/** A Node builtin or Node global one module or package uses. */
export interface NodeUse {
  /** The package, or the repo path of a workspace module. */
  readonly owner: string;
  readonly use: string;
}

export interface ModuleGraph {
  /** Every module the entry loads, by repo path. */
  readonly modules: ReadonlySet<string>;
  /**
   * Every Node builtin a module imports, every native addon it loads, and
   * every Node global a workspace module reads. Third-party modules are not
   * checked for globals, since their `process.env.NODE_ENV` checks are
   * ubiquitous and harmless.
   */
  readonly nodeUses: readonly NodeUse[];
}

function isBuiltin(specifier: string): boolean {
  if (specifier.startsWith("node:") || specifier.startsWith("bun:")) {
    return true;
  }
  const [root = specifier] = specifier.split("/");
  return specifier === "bun" || NODE_BUILTINS.has(root);
}

function repoPath(file: string): string {
  return file.replace(`${repoRoot}/`, "");
}

const PACKAGES_MARKER = "/node_modules/";

// Workspace packages resolve to their real paths, outside `node_modules/`.
function isThirdParty(file: string): boolean {
  return file.includes(PACKAGES_MARKER);
}

function ownerOf(file: string): string {
  const at = file.lastIndexOf(PACKAGES_MARKER);
  if (at < 0) return repoPath(file);
  const [scope = "", name = ""] = file
    .slice(at + PACKAGES_MARKER.length)
    .split("/");
  return scope.startsWith("@") ? `${scope}/${name}` : scope;
}

function loaderOf(file: string): "ts" | "tsx" | "js" {
  const ext = extname(file);
  if (ext === ".ts" || ext === ".mts" || ext === ".cts") return "ts";
  return ext === ".tsx" ? "tsx" : "js";
}

// The names a host gives its global object. Only a plain `.name` read through
// one says which global it reads; any other use -- a computed key,
// destructuring, the object handed on -- may reach a Node global, so the walk
// reports that use itself.
const GLOBAL_OBJECTS = ["globalThis", "self", "window"];

// `define` renames only references to the global itself, not a property, a
// string or a local of the same name, so each marker left in the output is
// one read of the global.
const GLOBAL_MARKER = "__nodeGlobal_";
// A marker, the member read on it, and whatever reads past that.
const MARKED_USE = new RegExp(
  `(typeof\\s+)?${GLOBAL_MARKER}(\\w+?)__(\\s*\\??\\.\\s*\\w+)?(\\s*\\??\\.\\s*\\w+|\\s*(?:\\?\\.)?\\s*\\[)?`,
  "g",
);

function marker(name: string): string {
  return `${GLOBAL_MARKER}${name}__`;
}

const GLOBAL_DEFINES = Object.fromEntries([
  ...NODE_GLOBALS.flatMap((name) => [
    [name, marker(name)],
    ...GLOBAL_OBJECTS.map((object) => [`${object}.${name}`, marker(name)]),
  ]),
  ...GLOBAL_OBJECTS.map((object) => [object, marker(object)]),
]);

function memberRead(text: string | undefined): string {
  return text === undefined || text.includes("[")
    ? ""
    : text.replace(/[\s?]/g, "");
}

// `typeof` alone only asks whether the host has the global; one with a read
// past the global dereferences it, so it counts as that read.
function describeUse(
  typeOf: string | undefined,
  name: string,
  member: string | undefined,
  past: string | undefined,
): string | null {
  const read = memberRead(member);
  const probe = typeOf !== undefined && past === undefined;
  if (!GLOBAL_OBJECTS.includes(name)) {
    return probe && read === ""
      ? `global typeof ${name}`
      : `global ${name}${read}`;
  }
  if (read !== "") {
    const property = read.slice(1);
    if (GLOBAL_OBJECTS.includes(property)) return `global ${property}`;
    if (!NODE_GLOBALS.includes(property)) return null;
    return probe
      ? `global typeof ${property}`
      : `global ${property}${memberRead(past)}`;
  }
  return probe ? null : `global ${name}`;
}

/** The Node globals a module's source reads, as the walk reports them. */
export function nodeGlobalsRead(file: string, source: string): string[] {
  const transpiler = new Bun.Transpiler({
    loader: loaderOf(file),
    define: GLOBAL_DEFINES,
  });
  return [...transpiler.transformSync(source).matchAll(MARKED_USE)].flatMap(
    ([, typeOf, name = "", member, past]) => {
      const use = describeUse(typeOf, name, member, past);
      return use === null ? [] : [use];
    },
  );
}

/**
 * Walk the module graph from `entry`, a repo path. A workspace module's
 * import that does not resolve throws, so no part of the graph goes
 * unwalked.
 */
export function moduleGraph(entry: string): ModuleGraph {
  const seen = new Set<string>();
  const nodeUses: NodeUse[] = [];
  const queue = [join(repoRoot, entry)];
  for (let file = queue.pop(); file !== undefined; file = queue.pop()) {
    if (seen.has(file)) continue;
    seen.add(file);
    const owner = ownerOf(file);
    const ext = extname(file);
    if (ext === ".node") {
      nodeUses.push({ owner, use: "native addon" });
      continue;
    }
    if (ext === ".json" || ext === ".wasm") continue;
    const source = readFileSync(file, "utf8");
    const transpiler = new Bun.Transpiler({ loader: loaderOf(file) });
    for (const { path } of transpiler.scanImports(source)) {
      if (isBuiltin(path)) {
        nodeUses.push({ owner, use: path.replace(/^node:/, "") });
        continue;
      }
      try {
        queue.push(Bun.resolveSync(path, dirname(file)));
      } catch (cause) {
        // An import of an optional peer the install lacks cannot load at
        // run time either, so it adds nothing to the graph.
        if (!isThirdParty(file)) throw cause;
      }
    }
    if (isThirdParty(file)) continue;
    for (const use of nodeGlobalsRead(file, source))
      nodeUses.push({ owner, use });
  }
  return { modules: new Set([...seen].map(repoPath)), nodeUses };
}
