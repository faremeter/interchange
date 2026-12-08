import { expect, test } from "bun:test";

import {
  computedLoads,
  moduleGraph,
  nodeGlobalsRead,
  scanTranspiledImports,
} from "@intx/test-harness/module-graph";

// Code that takes its host's pieces injected, so that a host without Node
// can run it, must not reach a Node builtin or Node global anywhere in its
// module graph. A workspace module's computed `import()` or `require()` is
// reviewed the same way, since the walk cannot follow one to what it loads.

// Node uses the walk accepts, each reviewed, by the module or package that
// makes them. `safe-buffer` and `inherits` arrive through `sha.js` under
// isomorphic-git; the browser bundle test allows the same pair, which
// browsers polyfill and workerd's nodejs_compat serves.
const ALLOWED: readonly { owner: string; use: string }[] = [
  // `#util` maps to its Node file only under the `node` and `bun` conditions.
  { owner: "@logtape/logtape", use: "util" },
  // Only its Node build (`index.cjs`) requires crypto.
  { owner: "isomorphic-git", use: "crypto" },
  { owner: "safe-buffer", use: "buffer" },
  // Its browser field swaps in a file without util.
  { owner: "inherits", use: "util" },
  // `@better-auth/telemetry` and `@better-auth/utils/password` load these only
  // under their `node` export condition. `@better-auth/core` imports
  // `node:async_hooks` dynamically and falls back to `globalThis.AsyncLocalStorage`
  // (on workerd, `nodejs_als` or `nodejs_compat` supplies it).
  { owner: "@better-auth/core", use: "async_hooks" },
  { owner: "@better-auth/telemetry", use: "fs" },
  { owner: "@better-auth/telemetry", use: "fs/promises" },
  { owner: "@better-auth/telemetry", use: "os" },
  { owner: "@better-auth/telemetry", use: "path" },
  { owner: "@better-auth/utils", use: "crypto" },
  // Guarded: a host without `process` reads as development.
  { owner: "packages/log/src/node-env.ts", use: "global process.env" },
  // Guarded: a host without `process.cwd` refuses a relative workdir.
  { owner: "packages/agent/src/lock.ts", use: "global globalThis" },
  // Hands the global object only to `fetch`, as its receiver.
  { owner: "packages/inference/src/harness.ts", use: "global globalThis" },
  // Loads the adapter modules an adapter manifest names, through an importer
  // its caller can replace: what loads is the manifest's choice, not a module
  // of this graph.
  { owner: "packages/inference/src/manifest.ts", use: "computed import" },
];

// Every Node use the graph from `entry` makes, as `owner: use`, leaving out
// the reviewed ones.
function unreviewedNodeUses(entry: string): string[] {
  const found = moduleGraph(entry)
    .nodeUses.filter(
      ({ owner, use }) =>
        !ALLOWED.some((entry) => entry.owner === owner && entry.use === use),
    )
    .map(({ owner, use }) => `${owner}: ${use}`);
  return [...new Set(found)].sort();
}

test("the workflow definition loader makes no unreviewed Node use", () => {
  expect(
    unreviewedNodeUses(
      "packages/workflow-host/src/workflow-definition-loader.ts",
    ),
  ).toEqual([]);
});

test("the probe child core makes no unreviewed Node use", () => {
  expect(
    unreviewedNodeUses("packages/workflow-host/src/probe/child-core.ts"),
  ).toEqual([]);
});

test("the probe executor makes no unreviewed Node use", () => {
  expect(
    unreviewedNodeUses("packages/workflow-host/src/probe/index.ts"),
  ).toEqual([]);
});

test("the workflow child core makes no unreviewed Node use", () => {
  expect(
    unreviewedNodeUses("packages/workflow-host/src/child/core.ts"),
  ).toEqual([]);
});

test("the spawn entry makes no unreviewed Node use", () => {
  expect(unreviewedNodeUses("packages/workflow-host/src/spawn.ts")).toEqual([]);
});

test("the deploy program makes no unreviewed Node use", () => {
  expect(
    unreviewedNodeUses("packages/workflow-host/src/deploy/index.ts"),
  ).toEqual([]);
});

test("the sidecar orchestrator's package root makes no unreviewed Node use", () => {
  expect(unreviewedNodeUses("packages/hub-agent/src/index.ts")).toEqual([]);
});

test("the workflow-host package root makes no unreviewed Node use", () => {
  expect(unreviewedNodeUses("packages/workflow-host/src/index.ts")).toEqual([]);
});

test("the workflow child substrate factory makes no unreviewed Node use", () => {
  expect(
    unreviewedNodeUses("packages/workflow-host/src/child/substrate-factory.ts"),
  ).toEqual([]);
});

test("the workflow-deploy package root makes no unreviewed Node use", () => {
  expect(unreviewedNodeUses("packages/workflow-deploy/src/index.ts")).toEqual(
    [],
  );
});

test("the storage-isogit package root makes no unreviewed Node use", () => {
  expect(unreviewedNodeUses("packages/storage-isogit/src/index.ts")).toEqual(
    [],
  );
});

test("the tool-packaging resolver entry makes no unreviewed Node use", () => {
  expect(unreviewedNodeUses("packages/tool-packaging/src/resolve.ts")).toEqual(
    [],
  );
});

test("the db package root makes no unreviewed Node use", () => {
  expect(unreviewedNodeUses("packages/db/src/index.ts")).toEqual([]);
});

test("the hub-sessions entries make no unreviewed Node use", () => {
  expect(unreviewedNodeUses("packages/hub-sessions/src/substrate.ts")).toEqual(
    [],
  );
  expect(unreviewedNodeUses("packages/hub-sessions/src/index.ts")).toEqual([]);
});

test("the hub-api package root makes no unreviewed Node use", () => {
  expect(unreviewedNodeUses("packages/hub-api/src/index.ts")).toEqual([]);
});

test("the mime package root makes no unreviewed Node use", () => {
  expect(unreviewedNodeUses("packages/mime/src/index.ts")).toEqual([]);
});

test("the walk sees a workspace module's node:fs import", () => {
  expect(
    unreviewedNodeUses("packages/workflow-host/src/node-workflow-closure.ts"),
  ).toContain("packages/workflow-host/src/node-workflow-closure.ts: fs");
});

test("the walk follows third-party packages and their unprefixed builtins", () => {
  expect(unreviewedNodeUses("packages/tool-packaging/src/cache.ts")).toContain(
    "ssri: crypto",
  );
});

test("the walk sees a workspace module read a Node global", () => {
  expect(
    unreviewedNodeUses("packages/workflow-host/src/child/from-process-env.ts"),
  ).toEqual(
    expect.arrayContaining([
      "packages/workflow-host/src/child/from-process-env.ts: global process.env",
      "packages/workflow-host/src/child/from-process-env.ts: global process.pid",
    ]),
  );
});

test("the walk reports a workspace module's computed import", () => {
  expect(
    unreviewedNodeUses("packages/workflow-host/src/node-workflow-closure.ts"),
  ).toContain(
    "packages/workflow-host/src/node-workflow-closure.ts: computed import",
  );
});

test("the walk tells a computed load from a literal one and from text", () => {
  const source = `
    // import(commented)
    /* require(alsoCommented) */
    export const text = "import(inString)";
    export const pattern = (t: string) => { return /"import(/.test(t); };
    export const literal = () => import("./literal");
    export const plain = () => import(\`./plain.ts\`);
    export const required = require("./required");
    export function local() {
      function require(uid: number) { return uid; }
      return require(3);
    }
    export const quoted = (n: string) => \`\${n} import(text) \${"import(x)"}\`;
    export const named = (u: string) => import(u);
    export const adapter = () =>
      import(new URL("./node.ts", import.meta.url).href);
    export const joined = (n: string) => import("./a" + n);
    export const held = (n: string) => import(\`./\${n}.ts\`);
    export const inHole = (n: string) => \`\${{ a: import(n) }.a} import(t)\`;
    export const dynamic = (n: string) => require(n);
    export const resolved = require.resolve("x");
    export const metaLiteral = () => import.meta.require("node:fs");
    export const metaComputed = (n: string) => import.meta.require(n);
    export const metaBracket = () => import.meta["require"]("node:fs");
  `;
  expect(computedLoads("module.ts", source)).toEqual([
    "computed import",
    "computed import",
    "computed import",
    "computed import",
    "computed import",
    "computed require",
    "computed require",
    "import.meta.require",
    "import.meta.require",
    "import.meta.require",
  ]);
});

test("the walk reads a slash after a value as a division", () => {
  const source = `
    export const a = (n: number, m: number, s: string) => [n++ / m, import(s), m / 2];
    export const b = (n: number, m: number, s: string) => [n-- / m, import(s), m / 2];
    export const c = (m: number, s: string) => ["x" / m, import(s), m / 2];
    export const d = (m: number, s: string) => [\`x\` / m, import(s), m / 2];
    export const e = (m: number, s: string) => [\`\${m}\` / m, import(s), m / 2];
  `;
  expect(computedLoads("module.ts", source)).toEqual([
    "computed import",
    "computed import",
    "computed import",
    "computed import",
    "computed import",
  ]);
});

test("the walk reads a slash that opens a statement as a regex", () => {
  const source = `
    export function a(s: string) { if (s) /import(x)/.test(s); }
    export function b(s: string) { function c() {} /import(x)/.test(s); }
  `;
  expect(computedLoads("module.ts", source)).toEqual([]);
});

test("the walk reports a require call it does not follow", () => {
  const source = `
    export const a = require("./a", 1);
    export const b = new require("./b");
    export const c = require("./c");
  `;
  expect(computedLoads("module.ts", source)).toEqual([
    "computed require",
    "computed require",
  ]);
});

test("the walk sees a read through the global object it cannot name", () => {
  const source = `
    export const a = globalThis["process"];
    export const { Buffer: b } = globalThis;
    export const c = Reflect.get(self, "process");
    export const d = globalThis?.process;
    export const e = globalThis.process.env;
    export const f = globalThis.fetch;
    export const g = typeof globalThis;
    export const h = typeof globalThis?.["process"];
    export const k = globalThis.globalThis.process;
    export const m = typeof process.env;
    export const n = typeof process;
    export function q(globalThis: number) { return globalThis; }
  `;
  expect(nodeGlobalsRead("module.ts", source)).toEqual([
    "global globalThis",
    "global globalThis",
    "global self",
    "global process",
    "global process.env",
    "global globalThis",
    "global globalThis",
    "global process.env",
    "global typeof process",
  ]);
});

test("the walk sees the CommonJS and Bun module globals", () => {
  const source = `
    import { module as r } from "./r";
    export { module as s } from "./s";
    export const t = r;
    export const a = __dirname;
    export const b = __filename;
    export const c = module.id;
    export const d = typeof module;
    export const e = import.meta.dir;
    export const f = import.meta["filename"];
    export const g = setImmediate;
    export const h = import.meta.url;
    export const k = import.meta.resolve("./k");
    export function m(module: string, __dirname: string) {
      return [module, __dirname];
    }
    export const n = ({ module }: { module: string }) => module;
    export const p = { module: 1 }.module;
    export function q() {
      const module = 1;
      return { module };
    }
  `;
  expect(nodeGlobalsRead("module.ts", source)).toEqual([
    "global __dirname",
    "global __filename",
    "global setImmediate",
    "import.meta.dir",
    "import.meta.filename",
    "global module.id",
    "global typeof module",
  ]);
});

test("the walk sees import.meta handed on as a value", () => {
  const source = `
    export const { require: r } = import.meta;
    export const m = import.meta;
    export const f = (g: (m: object) => void) => g(import.meta);
    export const k = (key: string) => import.meta[key];
  `;
  expect(nodeGlobalsRead("module.ts", source)).toEqual([
    "import.meta",
    "import.meta",
    "import.meta",
    "import.meta",
  ]);
});

test("the walk sees folded dynamic imports, module.require, and globalThis.require", () => {
  expect(
    scanTranspiledImports(
      "module.ts",
      `
        export const a = () => import("node:" + "fs");
        export const b = () => import(\`\${"node:fs"}\`);
        export const c = () => module.require("node:fs");
      `,
    ),
  ).toEqual(["node:fs", "node:fs", "node:fs"]);
  expect(
    computedLoads(
      "module.ts",
      `export const dyn = (n: string) => module.require(n);`,
    ),
  ).toEqual(["computed require"]);
  expect(
    nodeGlobalsRead(
      "module.ts",
      `
        export const a = globalThis.require("node:fs");
        export const b = self.require("node:fs");
        export const c = module.require("node:fs");
      `,
    ),
  ).toEqual(["global require", "global require", "global require"]);
});
