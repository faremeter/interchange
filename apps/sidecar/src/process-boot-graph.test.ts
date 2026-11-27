import { describe, test, expect } from "bun:test";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";

// Boot-graph guards for the sidecar and its workflow and probe children.
//
// Each child evaluates its whole module graph on every cold start. It must
// never pull the control-plane database layer (`@intx/db` / `drizzle`) or the
// sidecar orchestrator (`@intx/hub-agent`) into that graph: the child never
// executes either, the database dependency is a layering violation, and
// importing the orchestrator that spawns the child is a backwards dependency.
// The db-free substrate is reachable via `@intx/hub-sessions/substrate`; the
// package barrels are not.
// The sidecar loads its orchestrator but excludes Hub services, agent execution,
// broad helper barrels, and the eager combined control-payload schema.
//
// This walks each process's VALUE-import graph and fails if any forbidden module
// is reachable. `Bun.build` erases `import type` and type-only specifiers
// before resolution (the project's `verbatimModuleSyntax` + `isolatedModules`
// guarantee every value-syntax import that survives is a real runtime import),
// so the captured graph contains the statically resolvable value imports
// before tree shaking. Literal dynamic `import()` edges are included too;
// workflow packages loaded from runtime paths are outside this boot graph.
// npm and `node:` packages are recorded but not
// traversed; workspace (`@intx/*`) packages are resolved to their real source
// (honoring `exports` subpaths) and walked through.

const repoRoot = process.cwd();

// The binaries the sidecar spawns. The graph walk derives its entrypoints
// from each file's actual imports, so anything the binary loads -- in any
// import form -- is part of the checked graph.
const CHILD_BINARY = "apps/sidecar/bin/workflow-child";
const PROBE_BINARY = "apps/sidecar/bin/workflow-probe-child";

// The roots each binary is expected to import. The drift guard asserts the
// binary imports exactly these; a new root trips it so a human confirms the
// addition (and the walk covers the new root regardless). The probe's roots
// are its own list.
const EXPECTED_CHILD_ROOTS = ["@intx/workflow-host/child"];
const EXPECTED_PROBE_ROOTS = [
  "@intx/workflow-deploy/capabilities",
  "@intx/workflow-host/probe/child",
];

// The module specifiers the binary VALUE-imports, in every runtime form
// (static `from`, side-effect `import`, dynamic `import()`, `require`). Bun's
// transpiler is the same machinery the bundler uses, so it ignores comments,
// strings, and member expressions like `Array.from(...)`, and -- crucially --
// erases `import type` / type-only specifiers, keeping this list aligned with
// the runtime value graph the walk below captures.
function binaryImportSpecifiers(binary: string): string[] {
  const raw = readFileSync(join(repoRoot, binary), "utf8");
  // The transpiler does not accept the binary's
  // `#!/usr/bin/env -S bun --conditions=intx-src` shebang.
  const source = raw.replace(/^#![^\n]*\n/, "");
  const transpiler = new Bun.Transpiler({ loader: "ts" });
  const specs = new Set(transpiler.scanImports(source).map((i) => i.path));
  return [...specs].sort();
}

// Resolve the binary's imports to real entrypoint files. A root that cannot
// resolve throws here and fails the test loudly rather than yielding a graph
// built from an incomplete root set.
function binaryEntrypoints(binary: string): string[] {
  const binDir = dirname(join(repoRoot, binary));
  return binaryImportSpecifiers(binary).map((spec) =>
    Bun.resolveSync(spec, binDir),
  );
}

/**
 * Returns the package reason if a value-import specifier is forbidden in the
 * child boot graph, or null otherwise. `@intx/db` / `drizzle-orm` and
 * `@intx/hub-agent`, every entry of it, are banned entirely; the
 * `@intx/hub-sessions` *barrel* is banned (its `/substrate` subpath is the
 * supported db-free door).
 */
function forbiddenReason(spec: string): string | null {
  if (spec === "@intx/db" || spec.startsWith("@intx/db/")) {
    return "control-plane database layer";
  }
  if (spec === "drizzle-orm" || spec.startsWith("drizzle-orm/")) {
    return "database ORM";
  }
  if (spec === "@intx/hub-sessions") {
    return "control-plane barrel; import @intx/hub-sessions/substrate instead";
  }
  if (spec === "@intx/hub-agent" || spec.startsWith("@intx/hub-agent/")) {
    return "sidecar orchestrator package";
  }
  return null;
}

async function valueImportGraph(entrypoints: string[]): Promise<{
  importers: Map<string, Set<string>>;
  modules: Set<string>;
  resolveFailures: string[];
}> {
  const importers = new Map<string, Set<string>>();
  const modules = new Set<string>();
  const resolveFailures: string[] = [];
  const relativize = (p: string) => p.replace(`${repoRoot}/`, "");

  const result = await Bun.build({
    entrypoints,
    target: "bun",
    throw: false,
    plugins: [
      {
        name: "track-value-imports",
        setup(build) {
          build.onResolve({ filter: /.*/ }, (args) => {
            const spec = args.path;
            const from = args.importer ? relativize(args.importer) : "entry";
            const seenFrom = importers.get(spec) ?? new Set<string>();
            seenFrom.add(from);
            importers.set(spec, seenFrom);

            if (spec.startsWith("/")) {
              modules.add(relativize(spec));
              return undefined;
            }
            if (spec.startsWith(".")) {
              const path = Bun.resolveSync(spec, dirname(args.importer));
              modules.add(relativize(path));
              return { path };
            }
            // Leaves we record but do not walk into.
            if (spec.startsWith("node:")) return { path: spec, external: true };
            if (!spec.startsWith("@intx/")) {
              return { path: spec, external: true };
            }
            // Workspace packages: resolve to real source so traversal continues
            // through them (honoring `exports` subpaths like `/substrate`). A
            // failure here would silently leave the subtree unwalked, so record
            // it -- the test asserts there are none.
            const fromDir = args.importer ? dirname(args.importer) : repoRoot;
            try {
              const path = Bun.resolveSync(spec, fromDir);
              modules.add(relativize(path));
              return { path };
            } catch {
              resolveFailures.push(`${spec} (from ${from})`);
              return { path: spec, external: true };
            }
          });
        },
      },
    ],
  });

  if (!result.success) {
    throw new AggregateError(
      result.logs,
      "Process import graph failed to build",
    );
  }
  return { importers, modules, resolveFailures };
}

async function expectCleanBootGraph(binary: string): Promise<void> {
  const { importers, resolveFailures } = await valueImportGraph(
    binaryEntrypoints(binary),
  );

  // A workspace specifier that fails to resolve would drop its subtree from
  // the walk while the build still succeeds; surface it rather than silently
  // un-guarding that subtree.
  expect(resolveFailures).toEqual([]);

  const reached = new Set(importers.keys());
  expect(reached).toContain(
    binary === PROBE_BINARY ? "@intx/workflow/projection" : "@intx/workflow",
  );

  const violations = [...reached]
    .map((spec) => ({ spec, reason: forbiddenReason(spec) }))
    .filter((v): v is { spec: string; reason: string } => v.reason !== null);

  if (violations.length > 0) {
    const detail = violations
      .map((v) => {
        const from = [...(importers.get(v.spec) ?? new Set())].join("\n      ");
        return `  ${v.spec} -- ${v.reason}\n    imported by:\n      ${from}`;
      })
      .join("\n");
    throw new Error(
      `The workflow-child boot graph reached forbidden modules:\n${detail}\n\n` +
        "The spawned child must not evaluate the control-plane database or the " +
        "sidecar orchestrator at boot. Use @intx/hub-sessions/substrate for the " +
        "db-free repo/substrate symbols.",
    );
  }
}

describe("workflow-child boot graph", () => {
  test("the child binary imports only the two known roots", () => {
    expect(binaryImportSpecifiers(CHILD_BINARY)).toEqual(
      [...EXPECTED_CHILD_ROOTS].sort(),
    );
  });

  test("never value-imports the control-plane database or the orchestrator", async () => {
    await expectCleanBootGraph(CHILD_BINARY);
  });

  test("excludes supervisor orchestration and parent-only wire schemas", async () => {
    const { modules } = await valueImportGraph(binaryEntrypoints(CHILD_BINARY));
    const forbiddenModules = [
      "packages/types/src/index.ts",
      "packages/types/src/inference-events.ts",
      "packages/types/src/sidecar.ts",
      "packages/workflow-deploy/src/index.ts",
      "packages/workflow-host/src/index.ts",
      "packages/workflow-host/src/ipc/index.ts",
      "packages/workflow-host/src/ipc/control-channel.ts",
      "packages/workflow-host/src/ipc/event-channel.ts",
    ];
    expect(forbiddenModules.filter((module) => modules.has(module))).toEqual(
      [],
    );
    // The child reads credential snapshots; all other supervisor modules
    // belong to the parent process.
    expect(
      [...modules].filter(
        (module) =>
          module.startsWith("packages/workflow-host/src/supervisor/") &&
          module !== "packages/workflow-host/src/supervisor/credentials.ts",
      ),
    ).toEqual([]);
  });
});

describe("workflow-probe-child boot graph", () => {
  test("the probe binary imports only the probe entry and the capability walk", () => {
    expect(binaryImportSpecifiers(PROBE_BINARY)).toEqual(
      [...EXPECTED_PROBE_ROOTS].sort(),
    );
  });

  test("never value-imports the control-plane database or the orchestrator", async () => {
    await expectCleanBootGraph(PROBE_BINARY);
  });
});

test("probe and authoring imports exclude unused host and execution schemas", async () => {
  const { importers, modules, resolveFailures } = await valueImportGraph([
    ...binaryEntrypoints(PROBE_BINARY),
    Bun.resolveSync("@intx/agent/authoring", repoRoot),
    Bun.resolveSync("@intx/workflow/definition", repoRoot),
  ]);
  expect(resolveFailures).toEqual([]);
  expect(modules).toContain("packages/workflow-host/src/probe/child.ts");
  expect(modules).toContain("packages/types/src/workflow-definition.ts");

  const forbiddenPackages = [
    "@intx/hub-sessions",
    "@intx/hub-agent",
    "@intx/tool-packaging",
    "isomorphic-git",
    "tar",
  ];
  expect(
    [...importers.keys()].filter((specifier) =>
      forbiddenPackages.some(
        (name) => specifier === name || specifier.startsWith(`${name}/`),
      ),
    ),
  ).toEqual([]);

  const forbiddenModules = [
    "packages/agent/src/agent.ts",
    "packages/inference/src/harness.ts",
    "packages/types/src/index.ts",
    "packages/types/src/key-pair.ts",
    "packages/types/src/mail-transport.ts",
    "packages/types/src/tool-execution.ts",
    "packages/types/src/conversation.ts",
    "packages/types/src/reactor.ts",
    "packages/types/src/context-strategy.ts",
    "packages/types/src/context-store.ts",
    "packages/types/src/blob-reader.ts",
    "packages/types/src/inference-config.ts",
    "packages/types/src/inference-events.ts",
    "packages/types/src/sidecar.ts",
    "packages/workflow/src/runtime/",
    "packages/workflow/src/ontrigger-bodies.ts",
    "packages/workflow-host/src/probe/index.ts",
    "packages/workflow-host/src/probe/protocol.ts",
    "packages/workflow-host/src/supervisor/",
    "packages/workflow-host/src/ipc/control-channel.ts",
    "packages/workflow-host/src/ipc/event-channel.ts",
  ];
  expect(
    [...modules].filter((module) =>
      forbiddenModules.some((path) => module.startsWith(path)),
    ),
  ).toEqual([]);
});

test("sidecar boot respects process boundaries", async () => {
  const { importers, modules, resolveFailures } = await valueImportGraph([
    join(repoRoot, "apps/sidecar/src/index.ts"),
  ]);
  expect(resolveFailures).toEqual([]);
  expect(modules).toContain(
    "packages/workflow-host/src/deploy/workflow-host-wiring.ts",
  );
  expect(importers.has("@intx/hub-sessions/substrate")).toBe(true);
  expect(
    [...importers.keys()].filter(
      (specifier) =>
        specifier === "@intx/hub-sessions" ||
        specifier === "@intx/db" ||
        specifier.startsWith("@intx/db/") ||
        specifier === "drizzle-orm" ||
        specifier.startsWith("drizzle-orm/"),
    ),
  ).toEqual([]);
  const forbiddenModules = [
    "packages/types/src/index.ts",
    "packages/inference/src/index.ts",
    "packages/agent/src/agent.ts",
    "packages/workflow-host/src/ipc/control-channel.ts",
  ];
  expect(forbiddenModules.filter((module) => modules.has(module))).toEqual([]);
});
