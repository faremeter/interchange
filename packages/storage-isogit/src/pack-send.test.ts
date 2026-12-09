import { describe, test, expect, afterEach } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import git from "isomorphic-git";
import { createDeployPack, createNegotiatedPack } from "./node";
import { collectReachableObjects } from "./node";
import { stagePack } from "./node";
import { initAgentRepo } from "./node";

const tempDirs: string[] = [];

async function tempDir(): Promise<string> {
  const d = await fs.promises.mkdtemp(
    path.join(os.tmpdir(), "interchange-test-"),
  );
  tempDirs.push(d);
  return d;
}

afterEach(async () => {
  const dirs = tempDirs.splice(0);
  await Promise.all(
    dirs.map((d) => fs.promises.rm(d, { recursive: true, force: true })),
  );
});

async function makeSourceRepo(): Promise<string> {
  const dir = await tempDir();
  await git.init({ fs, dir, defaultBranch: "main" });

  await fs.promises.mkdir(path.join(dir, "src"), { recursive: true });
  await fs.promises.writeFile(
    path.join(dir, "src", "prompt.txt"),
    "You are a helpful agent.",
  );
  await fs.promises.writeFile(
    path.join(dir, "src", "metadata.json"),
    JSON.stringify({ version: "1" }),
  );
  await git.add({ fs, dir, filepath: "src/prompt.txt" });
  await git.add({ fs, dir, filepath: "src/metadata.json" });
  await git.commit({
    fs,
    dir,
    message: "Initial tree",
    author: { name: "Hub", email: "hub@interchange.dev" },
  });

  return dir;
}

describe("createDeployPack", () => {
  test("produces a packfile from a repo", async () => {
    const sourceDir = await makeSourceRepo();
    const { pack, commitSha } = await createDeployPack(
      sourceDir,
      "refs/heads/main",
    );

    expect(pack.length).toBeGreaterThan(0);
    expect(commitSha.length).toBe(40);
  });

  test("produced pack can be staged into a fresh agent repo", async () => {
    const sourceDir = await makeSourceRepo();
    const { pack, commitSha } = await createDeployPack(
      sourceDir,
      "refs/heads/main",
    );

    const targetDir = await tempDir();
    await initAgentRepo(targetDir);

    const staged = await stagePack(targetDir, pack, "t1");
    await staged.publish();

    const { oid } = await git.readCommit({
      fs,
      dir: targetDir,
      oid: commitSha,
    });
    expect(oid).toBe(commitSha);
  });

  test("throws for a nonexistent ref", async () => {
    const dir = await makeSourceRepo();
    await expect(
      createDeployPack(dir, "refs/heads/nonexistent"),
    ).rejects.toThrow();
  });
});

const AUTHOR = { name: "Test", email: "test@test.dev" };

async function writeAndCommit(
  dir: string,
  files: { filepath: string; content: string }[],
  message: string,
): Promise<string> {
  for (const { filepath, content } of files) {
    const fullPath = path.join(dir, filepath);
    await fs.promises.mkdir(path.dirname(fullPath), { recursive: true });
    await fs.promises.writeFile(fullPath, content);
    await git.add({ fs, dir, filepath });
  }
  return git.commit({ fs, dir, message, author: AUTHOR });
}

async function makeLinearRepo(): Promise<{
  dir: string;
  c1: string;
  c2: string;
  c3: string;
}> {
  const dir = await tempDir();
  await git.init({ fs, dir, defaultBranch: "main" });

  const c1 = await writeAndCommit(
    dir,
    [{ filepath: "a.txt", content: "a-v1" }],
    "first",
  );
  const c2 = await writeAndCommit(
    dir,
    [{ filepath: "a.txt", content: "a-v2" }],
    "second",
  );
  const c3 = await writeAndCommit(
    dir,
    [{ filepath: "a.txt", content: "a-v3" }],
    "third",
  );

  return { dir, c1, c2, c3 };
}

async function makeForkedRepo(): Promise<{
  dir: string;
  base: string;
  branchA: string;
  branchB: string;
}> {
  const dir = await tempDir();
  await git.init({ fs, dir, defaultBranch: "main" });

  const base = await writeAndCommit(
    dir,
    [{ filepath: "base.txt", content: "base" }],
    "base",
  );

  const branchA = await writeAndCommit(
    dir,
    [{ filepath: "a.txt", content: "alpha" }],
    "branch A",
  );

  // Reset working tree by removing branch-A artifact, then commit branch B
  // on top of base. We use git.commit with explicit parent via writeCommit
  // semantics through a fresh branch.
  await git.writeRef({
    fs,
    dir,
    ref: "refs/heads/main",
    value: base,
    force: true,
  });
  await fs.promises.rm(path.join(dir, "a.txt"), { force: true });
  await git.remove({ fs, dir, filepath: "a.txt" }).catch(() => undefined);

  const branchB = await writeAndCommit(
    dir,
    [{ filepath: "b.txt", content: "bravo" }],
    "branch B",
  );

  // Restore branch A as a named ref so callers can reach it.
  await git.writeRef({
    fs,
    dir,
    ref: "refs/heads/branch-a",
    value: branchA,
    force: true,
  });
  await git.writeRef({
    fs,
    dir,
    ref: "refs/heads/branch-b",
    value: branchB,
    force: true,
  });

  return { dir, base, branchA, branchB };
}

describe("createNegotiatedPack", () => {
  test("single want, no haves: includes every reachable object", async () => {
    const { dir, c3 } = await makeLinearRepo();

    const result = await createNegotiatedPack(dir, [c3], []);
    if (result === null) throw new Error("expected a non-empty pack");

    expect(result.oids).toContain(c3);
    // Three commits, three trees, three blobs (a.txt v1/v2/v3).
    expect(result.oids.length).toBe(9);
  });

  test("single want with HEAD have: produces an empty (null) pack", async () => {
    const { dir, c3 } = await makeLinearRepo();

    const result = await createNegotiatedPack(dir, [c3], [c3]);
    expect(result).toBeNull();
  });

  test("single want with ancestor have: subtracts ancestor's objects", async () => {
    const { dir, c1, c3 } = await makeLinearRepo();

    const full = await createNegotiatedPack(dir, [c3], []);
    if (full === null) throw new Error("expected full pack");
    const negotiated = await createNegotiatedPack(dir, [c3], [c1]);
    if (negotiated === null) throw new Error("expected negotiated pack");

    expect(negotiated.oids.length).toBeLessThan(full.oids.length);
    expect(negotiated.oids).toContain(c3);
    expect(negotiated.oids).not.toContain(c1);
  });

  test("multi-want with overlapping haves: union of reachable minus union of have-reachable", async () => {
    const { dir, base, branchA, branchB } = await makeForkedRepo();

    const result = await createNegotiatedPack(dir, [branchA, branchB], [base]);
    if (result === null) throw new Error("expected a non-empty pack");

    expect(result.oids).toContain(branchA);
    expect(result.oids).toContain(branchB);
    expect(result.oids).not.toContain(base);
  });

  test("includeSha filter drops oids that the predicate rejects", async () => {
    const { dir, c3 } = await makeLinearRepo();

    const seen: string[] = [];
    const result = await createNegotiatedPack(dir, [c3], [], (oid) => {
      seen.push(oid);
      return oid !== c3;
    });
    if (result === null) throw new Error("expected pack");

    expect(seen.length).toBeGreaterThan(0);
    expect(result.oids).not.toContain(c3);
  });

  test("throws when wants is empty", async () => {
    const { dir } = await makeLinearRepo();
    await expect(createNegotiatedPack(dir, [], [])).rejects.toThrow(
      "wants must be non-empty",
    );
  });

  test("silently ignores unknown haves", async () => {
    const { dir, c3 } = await makeLinearRepo();
    const bogusHave = "0".repeat(40);

    const result = await createNegotiatedPack(dir, [c3], [bogusHave]);
    if (result === null) throw new Error("expected pack");

    expect(result.oids).toContain(c3);
  });

  test("precomputed wantedObjects matches the from-scratch path byte-for-byte", async () => {
    // Callers that pre-walk reachable-from-wants for their own
    // purposes can hand the set in via `options.wantedObjects`. The
    // result must be identical to letting `createNegotiatedPack`
    // recompute the set internally — same OIDs in the same order,
    // same pack bytes — so the optimization is invisible to
    // downstream consumers.
    const { dir, c1, c3 } = await makeLinearRepo();

    const fromScratch = await createNegotiatedPack(dir, [c3], [c1]);
    if (fromScratch === null) throw new Error("expected pack");

    // Walk reachable-from-wants ourselves to construct the
    // precomputed set the caller would hand in.
    // `collectReachableObjects` walks the same objects
    // `createNegotiatedPack` walks internally, which keeps the contract
    // obvious: precomputed must equal what the function would have
    // computed.
    const wantedObjects = new Set<string>();
    const chainHead = await git.readCommit({ fs, dir, oid: c3 });
    const queue: string[] = [c3];
    const seen = new Set<string>();
    while (queue.length > 0) {
      const oid = queue.shift();
      if (oid === undefined) break;
      if (seen.has(oid)) continue;
      seen.add(oid);
      const objs = await collectReachableObjects(dir, oid);
      for (const o of objs) wantedObjects.add(o);
      const c = oid === c3 ? chainHead : await git.readCommit({ fs, dir, oid });
      for (const p of c.commit.parent) {
        if (!seen.has(p)) queue.push(p);
      }
    }

    const precomputed = await createNegotiatedPack(dir, [c3], [c1], undefined, {
      wantedObjects,
    });
    if (precomputed === null) throw new Error("expected pack");

    expect(precomputed.oids).toEqual(fromScratch.oids);
    expect(precomputed.pack).toEqual(fromScratch.pack);
  });
});

describe("createNegotiatedPack over shared trees", () => {
  // Write `files` as nested trees and commit them on `parents`, so a test
  // can reuse a tree or subtree exactly.
  async function commitFiles(
    dir: string,
    files: Record<string, string>,
    parents: string[],
  ): Promise<string> {
    async function writeDir(entries: [string, string][]): Promise<string> {
      const children = new Map<string, [string, string][]>();
      const tree: {
        mode: string;
        path: string;
        oid: string;
        type: "blob" | "tree";
      }[] = [];
      for (const [filepath, content] of entries) {
        const slash = filepath.indexOf("/");
        if (slash === -1) {
          const oid = await git.writeBlob({
            fs,
            dir,
            blob: new TextEncoder().encode(content),
          });
          tree.push({ mode: "100644", path: filepath, oid, type: "blob" });
          continue;
        }
        const name = filepath.slice(0, slash);
        const rest: [string, string] = [filepath.slice(slash + 1), content];
        children.set(name, [...(children.get(name) ?? []), rest]);
      }
      for (const [name, nested] of children) {
        const oid = await writeDir(nested);
        tree.push({ mode: "040000", path: name, oid, type: "tree" });
      }
      return git.writeTree({ fs, dir, tree });
    }
    const tree = await writeDir(Object.entries(files));
    return git.commit({
      fs,
      dir,
      message: "commit",
      author: AUTHOR,
      tree,
      parent: parents,
      noUpdateBranch: true,
    });
  }

  // c4 reverts to c2's tree, c3 reuses c1's `a/` subtree at `b/`, and the
  // side branch shares `a/` with main.
  async function makeSharedTreeRepo() {
    const dir = await tempDir();
    await git.init({ fs, dir, defaultBranch: "main" });
    const c1Files = { "a/x.txt": "x1", "a/y.txt": "y1", "top.txt": "t1" };
    const c1 = await commitFiles(dir, c1Files, []);
    const c2Files = { ...c1Files, "top.txt": "t2" };
    const c2 = await commitFiles(dir, c2Files, [c1]);
    const c3 = await commitFiles(
      dir,
      { ...c2Files, "a/x.txt": "x3", "b/x.txt": "x1", "b/y.txt": "y1" },
      [c2],
    );
    const c4 = await commitFiles(dir, c2Files, [c3]);
    const side = await commitFiles(dir, { ...c2Files, "side.txt": "s1" }, [c2]);
    return { dir, c1, c2, c3, c4, side };
  }

  async function treeOf(dir: string, commit: string, filepath?: string) {
    const { oid } = await git.readTree({
      fs,
      dir,
      oid: commit,
      ...(filepath === undefined ? {} : { filepath }),
    });
    return oid;
  }

  // Every object reachable from `commits` and their ancestors, each commit
  // walked on its own.
  async function reachableOneByOne(
    dir: string,
    commits: readonly string[],
  ): Promise<Set<string>> {
    const out = new Set<string>();
    const queue = [...commits];
    const visited = new Set<string>();
    for (const oid of queue) {
      if (visited.has(oid)) continue;
      visited.add(oid);
      let parents: string[];
      try {
        parents = (await git.readCommit({ fs, dir, oid })).commit.parent;
      } catch {
        continue;
      }
      for (const o of await collectReachableObjects(dir, oid)) out.add(o);
      queue.push(...parents);
    }
    return out;
  }

  // Move every object into two packs, split at `splitAt`, and drop the
  // loose copies, so reads cross packs through the shared cache.
  async function packAll(dir: string, splitAt: string, tips: string[]) {
    const first = await reachableOneByOne(dir, [splitAt]);
    const rest = [...(await reachableOneByOne(dir, tips))].filter(
      (oid) => !first.has(oid),
    );
    const packDir = path.join(dir, ".git", "objects", "pack");
    await fs.promises.mkdir(packDir, { recursive: true });
    const packs: [string, string[]][] = [
      ["first", [...first]],
      ["rest", rest],
    ];
    for (const [name, oids] of packs) {
      const { packfile } = await git.packObjects({ fs, dir, oids });
      if (packfile === undefined)
        throw new Error("packObjects returned no pack");
      const filepath = path.join(
        ".git",
        "objects",
        "pack",
        `pack-${name}.pack`,
      );
      await fs.promises.writeFile(path.join(dir, filepath), packfile);
      await git.indexPack({ fs, dir, filepath });
    }
    const objectsDir = path.join(dir, ".git", "objects");
    for (const entry of await fs.promises.readdir(objectsDir)) {
      if (/^[0-9a-f]{2}$/.test(entry)) {
        await fs.promises.rm(path.join(objectsDir, entry), { recursive: true });
      }
    }
  }

  test.each(["loose", "packed"] as const)(
    "matches a separate walk of each commit (%s)",
    async (layout) => {
      const { dir, c1, c2, c3, c4, side } = await makeSharedTreeRepo();
      expect(await treeOf(dir, c4)).toBe(await treeOf(dir, c2));
      expect(await treeOf(dir, c3, "b")).toBe(await treeOf(dir, c1, "a"));
      expect(await treeOf(dir, side, "a")).toBe(await treeOf(dir, c2, "a"));
      if (layout === "packed") await packAll(dir, c2, [c4, side]);

      const unknown = "f".repeat(40);
      const cases: { name: string; wants: string[]; haves: string[] }[] = [
        { name: "revert, no haves", wants: [c4], haves: [] },
        { name: "revert, have the reverted-to tree", wants: [c4], haves: [c2] },
        { name: "moved subtree, have its source", wants: [c3], haves: [c1] },
        { name: "two wants, one old have", wants: [c4, side], haves: [c1] },
        { name: "side branch, have main", wants: [side], haves: [c4] },
        { name: "two wants, two haves", wants: [c4, side], haves: [c2, side] },
        { name: "unknown have", wants: [c3], haves: [unknown] },
      ];
      for (const { name, wants, haves } of cases) {
        const wanted = await reachableOneByOne(dir, wants);
        const had = await reachableOneByOne(dir, haves);
        const expected = [...wanted].filter((oid) => !had.has(oid)).sort();
        const result = await createNegotiatedPack(dir, wants, haves);
        const actual = result === null ? [] : [...result.oids].sort();
        expect({ name, oids: actual }).toEqual({ name, oids: expected });
      }
    },
  );
});
