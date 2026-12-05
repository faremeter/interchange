import { describe, expect, test } from "bun:test";
import { existsSync, readFileSync } from "node:fs";
import { dirname, join, relative } from "node:path";

// The substrate entry promises consumers a module graph that never reaches
// `@intx/db` or the websocket layer. A type-only import still puts the
// imported module's own imports into the type graph that `tsc` loads, so the
// walk follows type-only imports too.

const SRC_DIR = import.meta.dir;

const ALLOWED_INTX_PACKAGES: ReadonlySet<string> = new Set([
  "@intx/crypto",
  "@intx/hub-common",
  "@intx/log",
  "@intx/storage-isogit",
  "@intx/tool-packaging",
  "@intx/types",
  "@intx/workflow",
]);

// Every static `import`/`export ... from`, every side-effect `import "x"` and
// every `import("x")`, type-only forms included. A match in a comment only
// adds a specifier, so it can make the test stricter but never weaker.
const SPECIFIER_RE =
  /^\s*(?:import|export)\b[^;]*?\bfrom\s*["']([^"']+)["']|^\s*import\s*["']([^"']+)["']|\bimport\(\s*["']([^"']+)["']\s*\)/gm;

// Bun's transpiler drops type-only imports, so what it reports is what the
// module loads at run time.
const transpiler = new Bun.Transpiler({ loader: "ts" });

type ModuleImports = {
  file: string;
  all: ReadonlySet<string>;
  values: ReadonlySet<string>;
};

function readModuleImports(file: string): ModuleImports {
  const code = readFileSync(file, "utf8");
  const all = new Set<string>();
  for (const match of code.matchAll(SPECIFIER_RE)) {
    const specifier = match[1] ?? match[2] ?? match[3];
    if (specifier === undefined)
      throw new Error(`${file}: specifier pattern matched without a capture`);
    all.add(specifier);
  }
  const values = new Set(transpiler.scanImports(code).map((i) => i.path));
  return { file, all, values };
}

function resolveRelative(from: string, specifier: string): string {
  const base = join(dirname(from), specifier);
  const resolved = [`${base}.ts`, join(base, "index.ts")].find((candidate) =>
    existsSync(candidate),
  );
  if (resolved === undefined)
    throw new Error(`${from}: cannot resolve "${specifier}"`);
  return resolved;
}

function substrateClosure(): ModuleImports[] {
  const seen = new Map<string, ModuleImports>();
  const pending = [join(SRC_DIR, "substrate.ts")];
  for (let file = pending.pop(); file !== undefined; file = pending.pop()) {
    if (seen.has(file)) continue;
    const imports = readModuleImports(file);
    seen.set(file, imports);
    for (const specifier of imports.all) {
      if (specifier.startsWith(".")) {
        pending.push(resolveRelative(file, specifier));
      }
    }
  }
  return [...seen.values()];
}

function intxPackageOf(specifier: string): string | null {
  if (!specifier.startsWith("@intx/")) return null;
  return specifier.split("/").slice(0, 2).join("/");
}

describe("substrate module closure", () => {
  const closure = substrateClosure();
  const rel = (file: string) => relative(SRC_DIR, file);

  test("the specifier pattern finds every import the transpiler finds", () => {
    const missed = closure.flatMap(({ file, all, values }) =>
      [...values]
        .filter((specifier) => !all.has(specifier))
        .map((specifier) => `${rel(file)}: ${specifier}`),
    );
    expect(missed).toEqual([]);
  });

  test("reaches the layout and repo-store modules", () => {
    const files = closure.map(({ file }) => rel(file));
    expect(files).toContain("workflow-run-layout.ts");
    expect(files).toContain("repo-store/store.ts");
  });

  test("imports no @intx/db module", () => {
    const offenders = closure.flatMap(({ file, all }) =>
      [...all]
        .filter((specifier) => intxPackageOf(specifier) === "@intx/db")
        .map((specifier) => `${rel(file)}: ${specifier}`),
    );
    expect(offenders).toEqual([]);
  });

  test("reaches no module under ws/", () => {
    const offenders = closure
      .map(({ file }) => rel(file))
      .filter((file) => file.startsWith("ws/"));
    expect(offenders).toEqual([]);
  });

  test("loads no value from the bare @intx/workflow entry", () => {
    const offenders = closure
      .filter(({ values }) => values.has("@intx/workflow"))
      .map(({ file }) => rel(file));
    expect(offenders).toEqual([]);
  });

  test("imports only allowed @intx packages", () => {
    const offenders = closure.flatMap(({ file, all }) =>
      [...all]
        .filter((specifier) => {
          const pkg = intxPackageOf(specifier);
          return pkg !== null && !ALLOWED_INTX_PACKAGES.has(pkg);
        })
        .map((specifier) => `${rel(file)}: ${specifier}`),
    );
    expect(offenders).toEqual([]);
  });
});
