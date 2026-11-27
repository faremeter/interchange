import { expect, test } from "bun:test";

import { moduleGraph, nodeGlobalsRead } from "@intx/test-harness/module-graph";

// Code that takes its host's pieces injected, so that a host without Node
// can run it, must not reach a Node builtin or Node global anywhere in its
// module graph.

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
  // Guarded: a host without `process` reads as development.
  { owner: "packages/log/src/node-env.ts", use: "global process.env" },
  // Guarded: a host without `process.cwd` refuses a relative workdir.
  { owner: "packages/agent/src/lock.ts", use: "global globalThis" },
  // Hands the global object only to `fetch`, as its receiver.
  { owner: "packages/inference/src/harness.ts", use: "global globalThis" },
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

test("the deploy program makes no unreviewed Node use", () => {
  expect(
    unreviewedNodeUses("packages/workflow-host/src/deploy/index.ts"),
  ).toEqual([]);
});

test("the sidecar orchestrator's package root makes no unreviewed Node use", () => {
  expect(unreviewedNodeUses("packages/hub-agent/src/index.ts")).toEqual([]);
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
  expect(
    unreviewedNodeUses("packages/tool-packaging/src/resolve.ts"),
  ).toContain("ssri: crypto");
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
