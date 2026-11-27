import { readFileSync } from "node:fs";
import { builtinModules } from "node:module";
import { dirname, extname, join } from "node:path";
import ts from "typescript";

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
  "setImmediate",
  "clearImmediate",
];
// Bun declares `var __dirname` and `var __filename` in the output of a module
// that reads them, which a later pass would take for locals.
const DECLARED_GLOBALS = ["__dirname", "__filename"];
// The `import.meta` properties the HTML spec defines, which every host gives.
const PORTABLE_IMPORT_META = new Set(["url", "resolve"]);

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
   * every Node global a workspace module reads, with each `import.meta`
   * property it reads beyond `url` and `resolve`, plus every computed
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

// The pass that strips types renames the globals Bun would declare, so their
// reads reach the global scan.
const DECLARED_GLOBAL_DEFINES = Object.fromEntries(
  DECLARED_GLOBALS.map((name) => [name, marker(name)]),
);
const JS_TRANSPILER = new Bun.Transpiler({
  loader: "js",
  define: DECLARED_GLOBAL_DEFINES,
});
const SOURCE_TRANSPILERS: Record<"ts" | "tsx" | "js", Bun.Transpiler> = {
  ts: new Bun.Transpiler({ loader: "ts", define: DECLARED_GLOBAL_DEFINES }),
  tsx: new Bun.Transpiler({ loader: "tsx", define: DECLARED_GLOBAL_DEFINES }),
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

/**
 * The Node globals a module's source reads, as the walk reports them, with
 * each `import.meta` property it reads beyond `url` and `resolve`.
 */
export function nodeGlobalsRead(file: string, source: string): string[] {
  const js = transpileToJs(file, source);
  return [...nodeGlobalsReadFromJs(js), ...syntaxUsesFromJs(file, js).globals];
}

// Bun's scan records an `import()` whose first argument is a string, and a
// `require` call whose one argument is; the walk follows only those.
function hasStringSpecifier(call: ts.CallExpression): boolean {
  const [specifier] = call.arguments;
  return specifier !== undefined && ts.isStringLiteralLike(specifier);
}

function isLiteralRequire(marker: ts.Identifier): boolean {
  const call = marker.parent;
  return (
    ts.isCallExpression(call) &&
    call.expression === marker &&
    call.arguments.length === 1 &&
    hasStringSpecifier(call)
  );
}

// The `import.meta` property `meta` reads, when the read names one.
function importMetaRead(meta: ts.MetaProperty): string | undefined {
  const read = meta.parent;
  if (ts.isPropertyAccessExpression(read)) return read.name.text;
  if (
    ts.isElementAccessExpression(read) &&
    read.expression === meta &&
    ts.isStringLiteralLike(read.argumentExpression)
  ) {
    return read.argumentExpression.text;
  }
  return undefined;
}

function computedLoadOf(node: ts.Node): string | null {
  if (
    ts.isCallExpression(node) &&
    node.expression.kind === ts.SyntaxKind.ImportKeyword
  ) {
    return hasStringSpecifier(node) ? null : "computed import";
  }
  if (ts.isIdentifier(node) && node.text === REQUIRE_MARKER) {
    return isLiteralRequire(node) ? null : "computed require";
  }
  if (
    ts.isMetaProperty(node) &&
    node.keywordToken === ts.SyntaxKind.ImportKeyword &&
    importMetaRead(node) === "require"
  ) {
    return "import.meta.require";
  }
  return null;
}

function importMetaGlobalOf(node: ts.Node): string | null {
  if (
    !ts.isMetaProperty(node) ||
    node.keywordToken !== ts.SyntaxKind.ImportKeyword
  ) {
    return null;
  }
  const read = importMetaRead(node);
  // Handed on as a value, `import.meta` can reach any of its properties, as
  // the global object can reach any global.
  if (read === undefined) return "import.meta";
  return read === "require" || PORTABLE_IMPORT_META.has(read)
    ? null
    : `import.meta.${read}`;
}

// An identifier `module` that can name a variable: not a member name, a
// binding key, a label, or another module's export name, which `noResolve`
// leaves unbound.
function isModuleName(node: ts.Node): node is ts.Identifier {
  if (!ts.isIdentifier(node) || node.text !== "module") return false;
  const parent = node.parent;
  return !(
    (ts.isPropertyAccessExpression(parent) && parent.name === node) ||
    (ts.isBindingElement(parent) && parent.propertyName === node) ||
    (ts.isImportSpecifier(parent) && parent.propertyName === node) ||
    (ts.isExportSpecifier(parent) &&
      parent.parent.parent.moduleSpecifier !== undefined) ||
    ts.isLabeledStatement(parent) ||
    ts.isBreakOrContinueStatement(parent)
  );
}

function describeModuleRead(name: ts.Identifier): string {
  const parent = name.parent;
  if (ts.isTypeOfExpression(parent)) return "global typeof module";
  return ts.isPropertyAccessExpression(parent) && parent.expression === name
    ? `global module.${parent.name.text}`
    : "global module";
}

// `define` cannot rename `module`, so the checker tells the CommonJS global
// from a binding of that name: with no lib loaded, it resolves only the
// bindings the file makes.
function unboundModuleReads(
  tree: ts.SourceFile,
  names: readonly ts.Identifier[],
): string[] {
  if (names.length === 0) return [];
  const options: ts.CompilerOptions = {
    allowJs: true,
    noLib: true,
    noResolve: true,
    types: [],
  };
  const host = ts.createCompilerHost(options);
  host.getSourceFile = (fileName) =>
    fileName === tree.fileName ? tree : undefined;
  const checker = ts
    .createProgram([tree.fileName], options, host)
    .getTypeChecker();
  return names
    .filter((name) => {
      const symbol = ts.isShorthandPropertyAssignment(name.parent)
        ? checker.getShorthandAssignmentValueSymbol(name.parent)
        : checker.getSymbolAtLocation(name);
      return symbol === undefined;
    })
    .map(describeModuleRead);
}

interface SyntaxUses {
  readonly computedLoads: string[];
  readonly globals: string[];
}

function syntaxUsesFromJs(file: string, js: string): SyntaxUses {
  // First pass already lowered `module.require(...)` into `require(...)`;
  // second pass renames free `require` references without touching locals.
  const code = JS_REQUIRE_TRANSPILER.transformSync(js);
  const tree = ts.createSourceFile(
    file,
    code,
    ts.ScriptTarget.Latest,
    true,
    ts.ScriptKind.JS,
  );
  const computed: string[] = [];
  const importMeta: string[] = [];
  const moduleNames: ts.Identifier[] = [];
  const visit = (node: ts.Node): void => {
    // A tree TypeScript had to recover is not the code Bun printed.
    if (node.flags & ts.NodeFlags.ThisNodeHasError) {
      throw new Error(`${repoPath(file)}: cannot parse its transpiled code`);
    }
    const load = computedLoadOf(node);
    if (load !== null) computed.push(load);
    const meta = importMetaGlobalOf(node);
    if (meta !== null) importMeta.push(meta);
    if (isModuleName(node)) moduleNames.push(node);
    ts.forEachChild(node, visit);
  };
  visit(tree);
  return {
    computedLoads: computed,
    globals: [...importMeta, ...unboundModuleReads(tree, moduleNames)],
  };
}

/**
 * The computed loads a module's source makes, as the walk reports them:
 * `computed import` for each `import()` whose specifier is not a string,
 * `computed require` for each use of the global `require` other than a call
 * with one string argument, and `import.meta.require` for each read of it.
 * The source is transpiled first, so a specifier Bun folds into a string
 * counts as one, as it does for the walk.
 */
export function computedLoads(file: string, source: string): string[] {
  return syntaxUsesFromJs(file, transpileToJs(file, source)).computedLoads;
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
    const syntax = syntaxUsesFromJs(file, js);
    for (const use of [
      ...nodeGlobalsReadFromJs(js),
      ...syntax.globals,
      ...syntax.computedLoads,
    ]) {
      nodeUses.push({ owner, use });
    }
  }
  return { modules: new Set([...seen].map(repoPath)), nodeUses };
}
