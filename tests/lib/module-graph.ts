import { readFileSync } from "node:fs";
import { builtinModules } from "node:module";
import { dirname, extname, join } from "node:path";

// The module graph an entry loads when it is evaluated unbundled. The walk
// follows every import a module makes -- static, re-exported, `require`d
// and literal dynamic -- through workspace and third-party packages alike;
// a bundler would drop some of these edges, such as a barrel's unused
// re-exports, a module evaluator does not. Packages resolve under this
// process's conditions, which include `node`, so a package that ships a
// separate Node build is walked in that build. An `import()` or `require()`
// whose specifier is computed names no module to follow, so a workspace
// module that makes one is reported for review instead.

const repoRoot = join(import.meta.dir, "..", "..");
const NODE_BUILTINS = new Set(builtinModules);
const NODE_GLOBALS = [
  "process",
  "Bun",
  "Buffer",
  "global",
  "require",
  "module",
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
   * every Node global a workspace module reads, plus every computed
   * `import()` or `require()` a workspace module makes, as
   * `computed import` or `computed require`: the walk cannot see what one
   * loads. Third-party modules are checked for neither, since their
   * `process.env.NODE_ENV` checks are ubiquitous and harmless and their
   * computed loads are their own packages' business.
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

// `require` is renamed as the globals above are, so a local function of the
// same name is not taken for it.
const REQUIRE_MARKER = "__computedLoad_require__";

const JS_TRANSPILER = new Bun.Transpiler({ loader: "js" });
const SOURCE_TRANSPILERS: Record<"ts" | "tsx" | "js", Bun.Transpiler> = {
  ts: new Bun.Transpiler({ loader: "ts" }),
  tsx: new Bun.Transpiler({ loader: "tsx" }),
  js: JS_TRANSPILER,
};
const JS_GLOBAL_TRANSPILER = new Bun.Transpiler({
  loader: "js",
  define: GLOBAL_DEFINES,
});
const JS_REQUIRE_TRANSPILER = new Bun.Transpiler({
  loader: "js",
  define: { require: REQUIRE_MARKER },
});

function transpileToJs(file: string, source: string): string {
  return SOURCE_TRANSPILERS[loaderOf(file)].transformSync(source);
}

function nodeGlobalsReadFromJs(js: string): string[] {
  return [
    ...JS_GLOBAL_TRANSPILER.transformSync(js).matchAll(MARKED_USE),
  ].flatMap(([, typeOf, name = "", member, past]) => {
    const use = describeUse(typeOf, name, member, past);
    return use === null ? [] : [use];
  });
}

/** The Node globals a module's source reads, as the walk reports them. */
export function nodeGlobalsRead(file: string, source: string): string[] {
  return nodeGlobalsReadFromJs(transpileToJs(file, source));
}

// What the scan below reads in transpiled code: a string, a regex or a
// comment, whose text is not code; a backtick or a brace, which open and
// close a template and its holes; and a load.
const LOAD_TOKEN = new RegExp(
  [
    String.raw`"(?:[^"\\\n]|\\[^])*"`,
    String.raw`'(?:[^'\\\n]|\\[^])*'`,
    String.raw`\/\/[^\n]*`,
    String.raw`\/\*[^]*?\*\/`,
    // A slash opens a regex after an operator or a keyword, and divides
    // after a value.
    String.raw`(?:(?<=\b(?:return|typeof|case|do|else|in|of|void|delete|throw|new|instanceof|yield|await)\s*)|(?<![\w$.)\]}]\s*))\/(?![/*])(?:[^/\\\n[]|\\.|\[(?:[^\]\\\n]|\\.)*\])+\/[\w$]*`,
    "[`{}]",
    String.raw`(?<![\w$.])import\s*\(\s*`,
    String.raw`${REQUIRE_MARKER}(?:\s*\(\s*)?`,
  ].join("|"),
  "g",
);
// A lone string argument, as a literal specifier prints once transpiled.
const LONE_STRING = /^(?:"(?:[^"\\\n]|\\[^])*"|'(?:[^'\\\n]|\\[^])*')\s*[,)]/;

function computedLoadsFromJs(js: string): string[] {
  // First pass already lowered `module.require(...)` into `require(...)`;
  // second pass renames free `require` references without touching locals.
  const code = JS_REQUIRE_TRANSPILER.transformSync(js);
  const found: string[] = [];
  // The brace depth to return to at the end of each template hole the scan
  // is inside, and the depth within the innermost one.
  const holes: number[] = [];
  let depth = 0;
  // Where code resumes after the template text that starts at `from`: past
  // its closing backtick, or inside its next hole.
  const afterTemplateText = (from: number): number => {
    let at = from;
    while (at < code.length) {
      const char = code[at];
      if (char === "\\") at += 2;
      else if (char === "`") return at + 1;
      else if (char === "$" && code[at + 1] === "{") {
        holes.push(depth);
        depth = 0;
        return at + 2;
      } else at += 1;
    }
    return at;
  };
  LOAD_TOKEN.lastIndex = 0;
  for (
    let match = LOAD_TOKEN.exec(code);
    match !== null;
    match = LOAD_TOKEN.exec(code)
  ) {
    const [token] = match;
    if (token === "`") {
      LOAD_TOKEN.lastIndex = afterTemplateText(LOAD_TOKEN.lastIndex);
    } else if (token === "{") {
      depth += 1;
    } else if (token === "}") {
      if (depth > 0) {
        depth -= 1;
        continue;
      }
      const outer = holes.pop();
      if (outer === undefined) continue;
      depth = outer;
      LOAD_TOKEN.lastIndex = afterTemplateText(LOAD_TOKEN.lastIndex);
    } else if (token.startsWith("import") || token.startsWith(REQUIRE_MARKER)) {
      const literalCall =
        /\(\s*$/.test(token) &&
        LONE_STRING.test(code.slice(LOAD_TOKEN.lastIndex));
      if (literalCall) continue;
      found.push(
        token.startsWith("import") ? "computed import" : "computed require",
      );
    }
  }
  return found;
}

/**
 * The computed loads a module's source makes, as the walk reports them:
 * `computed import` for each `import()` whose specifier is not a lone
 * string, and `computed require` for each use of the global `require` other
 * than a call with one. The source is transpiled first, which drops types
 * and comments and prints a template with no hole as a string.
 */
export function computedLoads(file: string, source: string): string[] {
  return computedLoadsFromJs(transpileToJs(file, source));
}

/**
 * Specifiers loaded by `source` after transpilation, so constant-folded
 * dynamic imports (`import("node:" + "fs")`) and lowered `module.require`
 * calls are visible to the walk.
 */
export function scanTranspiledImports(file: string, source: string): string[] {
  return JS_TRANSPILER.scanImports(transpileToJs(file, source)).map(
    ({ path }) => path,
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
    const js = transpileToJs(file, readFileSync(file, "utf8"));
    for (const { path } of JS_TRANSPILER.scanImports(js)) {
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
    for (const use of nodeGlobalsReadFromJs(js)) nodeUses.push({ owner, use });
    for (const use of computedLoadsFromJs(js)) nodeUses.push({ owner, use });
  }
  return { modules: new Set([...seen].map(repoPath)), nodeUses };
}
