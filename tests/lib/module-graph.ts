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

export interface ModuleGraph {
  /** Every module the entry loads, by repo path. */
  readonly modules: ReadonlySet<string>;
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

function loaderOf(file: string): "ts" | "tsx" | "js" {
  const ext = extname(file);
  if (ext === ".ts" || ext === ".mts" || ext === ".cts") return "ts";
  return ext === ".tsx" ? "tsx" : "js";
}

/**
 * Walk the module graph from `entry`, a repo path. A workspace module's
 * import that does not resolve throws, so no part of the graph goes
 * unwalked.
 */
export function moduleGraph(entry: string): ModuleGraph {
  const seen = new Set<string>();
  const queue = [join(repoRoot, entry)];
  for (let file = queue.pop(); file !== undefined; file = queue.pop()) {
    if (seen.has(file)) continue;
    seen.add(file);
    const ext = extname(file);
    if (ext === ".node" || ext === ".json" || ext === ".wasm") continue;
    const source = readFileSync(file, "utf8");
    const transpiler = new Bun.Transpiler({ loader: loaderOf(file) });
    for (const { path } of transpiler.scanImports(source)) {
      if (isBuiltin(path)) continue;
      try {
        queue.push(Bun.resolveSync(path, dirname(file)));
      } catch (cause) {
        // An import of an optional peer the install lacks cannot load at
        // run time either, so it adds nothing to the graph.
        if (!isThirdParty(file)) throw cause;
      }
    }
  }
  return { modules: new Set([...seen].map(repoPath)) };
}
