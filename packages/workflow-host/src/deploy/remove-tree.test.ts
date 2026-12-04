import { afterEach, expect, test } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { removeTree } from "./remove-tree";

const roots: string[] = [];

afterEach(async () => {
  for (const root of roots.splice(0)) {
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("removes a symlink named with a trailing slash, not the tree it points at", async () => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "remove-tree-"));
  roots.push(root);
  const target = path.join(root, "target");
  await fs.mkdir(target);
  await fs.writeFile(path.join(target, "kept.txt"), "kept");
  const link = path.join(root, "link");
  await fs.symlink(target, link);

  await removeTree(`${link}/`);

  await expect(fs.lstat(link)).rejects.toThrow();
  expect(await fs.readFile(path.join(target, "kept.txt"), "utf8")).toBe("kept");
});

test("refuses an empty path instead of removing the working directory", async () => {
  await expect(removeTree("")).rejects.toThrow("the path is empty");
});
