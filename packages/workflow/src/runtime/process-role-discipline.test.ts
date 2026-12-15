// The runtime body must not branch on which host process it runs in. This
// grep over every runtime module keeps a refactor from quietly adding such a
// branch. Comments are stripped first, so a comment may name a forbidden
// identifier to explain why it is forbidden.

import { describe, test, expect } from "bun:test";

import { readdirSync, readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";

const here = dirname(fileURLToPath(import.meta.url));
const modules = readdirSync(here).filter(
  (name) => name.endsWith(".ts") && !name.includes(".test"),
);

function stripComments(source: string): string {
  return source
    .replace(/\/\*[\s\S]*?\*\//g, "")
    .replace(/(^|[^:])\/\/.*$/gm, "$1");
}

describe("source-level discipline grep (no behavioral assertions)", () => {
  test.each(modules)("%s names no process role in code", (name) => {
    const source = stripComments(readFileSync(join(here, name), "utf8"));
    expect(source).not.toMatch(/isChildProcess|processRole|runtimeMode/);
  });
});
