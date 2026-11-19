import { expect, test } from "bun:test";

import { moduleGraph } from "@intx/test-harness/module-graph";

// The Hub resolves closures but never materializes them, and migrations run
// before it boots. Loading either module would tie the Hub to a host disk.
test("the Hub server graph leaves out materializers and the migration runner", () => {
  const { modules } = moduleGraph("apps/hub/src/index.ts");
  expect(modules).toContain("packages/tool-packaging/src/resolve.ts");
  const forbidden = [
    "packages/tool-packaging/src/index.ts",
    "packages/tool-packaging/src/cache.ts",
    "packages/tool-packaging/src/git-materialize.ts",
    "packages/tool-packaging/src/store-layout.ts",
    "packages/tool-packaging/src/tarball-fetcher.ts",
    "packages/tool-packaging/src/workflow-closure-apply.ts",
    "packages/tool-packaging/src/workflow-closure-materialization.ts",
    "packages/db/src/migrate.ts",
  ];
  expect(forbidden.filter((m) => modules.has(m))).toEqual([]);
});
