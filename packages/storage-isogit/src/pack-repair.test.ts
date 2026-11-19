import { afterEach, describe, expect, test } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import git from "isomorphic-git";

import { createNodeStorageRuntime } from "./node-runtime";
import { repairDamagedPacks } from "./pack-repair";
import { normalizeRuntime } from "./runtime";

const runtime = normalizeRuntime(createNodeStorageRuntime());
const tempDirs: string[] = [];

async function tempRepo(): Promise<string> {
  const dir = await fs.promises.mkdtemp(path.join(os.tmpdir(), "pack-repair-"));
  tempDirs.push(dir);
  await git.init({ fs, dir, defaultBranch: "main" });
  return dir;
}

afterEach(async () => {
  const dirs = tempDirs.splice(0);
  await Promise.all(
    dirs.map((d) => fs.promises.rm(d, { recursive: true, force: true })),
  );
});

const packDirOf = (dir: string) => path.join(dir, ".git", "objects", "pack");
const damagedDirOf = (dir: string) => path.join(dir, ".git", "damaged-packs");

// Pack blobs written in a scratch repo into `dir`, so `dir` holds them
// only in a pack and never loose.
async function packInto(dir: string, name: string, count: number) {
  const scratch = await tempRepo();
  const oids: string[] = [];
  for (let i = 0; i < count; i++) {
    oids.push(
      await git.writeBlob({
        fs,
        dir: scratch,
        blob: new TextEncoder().encode(`${name} ${String(i)}`),
      }),
    );
  }
  const { packfile } = await git.packObjects({ fs, dir: scratch, oids });
  if (packfile === undefined) throw new Error("packObjects returned no pack");
  const filepath = path.join(".git", "objects", "pack", `pack-${name}.pack`);
  await fs.promises.mkdir(packDirOf(dir), { recursive: true });
  await fs.promises.writeFile(path.join(dir, filepath), packfile);
  await git.indexPack({ fs, dir, filepath });
  return oids;
}

// What a crash can leave of an index renamed before it was synced: a whole
// header over a tail the disk never got.
async function tearIndex(dir: string, name: string) {
  const index = path.join(packDirOf(dir), `pack-${name}.idx`);
  const bytes = await fs.promises.readFile(index);
  bytes.fill(0, Math.floor(bytes.byteLength / 2));
  await fs.promises.writeFile(index, bytes);
}

async function expectEachReads(dir: string, oids: readonly string[]) {
  for (const oid of oids) {
    expect((await git.readObject({ fs, dir, oid })).oid).toBe(oid);
  }
}

describe("repairDamagedPacks", () => {
  test("receives again each pack whose index is torn or emptied but whose own bytes are whole, and keeps a whole one", async () => {
    const dir = await tempRepo();
    const whole = await packInto(dir, "whole", 300);
    const torn = await packInto(dir, "0-torn", 300);
    const small = await packInto(dir, "0-small", 5);
    await tearIndex(dir, "0-torn");
    await fs.promises.writeFile(
      path.join(packDirOf(dir), "pack-0-small.idx"),
      "",
    );
    // Each damaged index sorts before the whole one, so a read of an
    // object the whole pack holds reaches it first.
    await expect(
      git.readObject({ fs, dir, oid: whole[0] ?? "" }),
    ).rejects.toThrow();

    expect(await repairDamagedPacks(runtime, dir)).toEqual({
      recovered: [
        path.join(damagedDirOf(dir), "pack-0-small.pack"),
        path.join(damagedDirOf(dir), "pack-0-torn.pack"),
      ],
      setAside: [],
      lostIndexes: [],
    });

    expect(await fs.promises.readdir(damagedDirOf(dir))).toEqual([]);
    const packs = await fs.promises.readdir(packDirOf(dir));
    // The large pack lands as a pack again, the small one as loose objects.
    expect(
      packs.filter((name) => !name.startsWith("pack-recv-repair-")).sort(),
    ).toEqual(["pack-whole.idx", "pack-whole.pack"]);
    expect(packs).toHaveLength(4);
    await expectEachReads(dir, [...whole, ...torn, ...small]);
  });

  test("sets aside a pack torn behind its index, and removes an index whose pack is gone", async () => {
    const dir = await tempRepo();
    const whole = await packInto(dir, "whole", 300);
    const gone = await packInto(dir, "0-gone", 300);
    await fs.promises.writeFile(
      path.join(packDirOf(dir), "pack-0-short.idx"),
      new Uint8Array(64),
    );
    await fs.promises.writeFile(
      path.join(packDirOf(dir), "pack-0-short.pack"),
      new Uint8Array(64),
    );
    await tearIndex(dir, "0-gone");
    await fs.promises.rm(path.join(packDirOf(dir), "pack-0-gone.pack"));
    const short = {
      path: path.join(damagedDirOf(dir), "pack-0-short.pack"),
      reason: expect.stringContaining("torn"),
    };

    expect(await repairDamagedPacks(runtime, dir)).toEqual({
      recovered: [],
      setAside: [{ ...short, earlier: false }],
      lostIndexes: [path.join(packDirOf(dir), "pack-0-gone.idx")],
    });

    expect((await fs.promises.readdir(packDirOf(dir))).sort()).toEqual([
      "pack-whole.idx",
      "pack-whole.pack",
    ]);
    expect(await fs.promises.readdir(damagedDirOf(dir))).toEqual([
      "pack-0-short.pack",
    ]);
    await expectEachReads(dir, whole);
    await expect(
      git.readObject({ fs, dir, oid: gone[0] ?? "" }),
    ).rejects.toThrow(/Could not find/);

    // The next run tries the torn pack again and tells it was set aside
    // before.
    expect(await repairDamagedPacks(runtime, dir)).toEqual({
      recovered: [],
      setAside: [{ ...short, earlier: true }],
      lostIndexes: [],
    });
  });

  test("a run after a crash between a pack's move and its index's removal, or before a recovered pack is removed, finishes the repair", async () => {
    const dir = await tempRepo();
    const moved = await packInto(dir, "moved", 300);
    await fs.promises.writeFile(
      path.join(packDirOf(dir), "pack-moved.idx"),
      "",
    );
    // The pack went first, and the crash kept its damaged index here.
    await fs.promises.mkdir(damagedDirOf(dir));
    await fs.promises.rename(
      path.join(packDirOf(dir), "pack-moved.pack"),
      path.join(damagedDirOf(dir), "pack-moved.pack"),
    );

    expect(await repairDamagedPacks(runtime, dir)).toEqual({
      recovered: [path.join(damagedDirOf(dir), "pack-moved.pack")],
      setAside: [],
      lostIndexes: [],
    });
    expect(await fs.promises.readdir(damagedDirOf(dir))).toEqual([]);
    expect(fs.existsSync(path.join(packDirOf(dir), "pack-moved.idx"))).toBe(
      false,
    );
    await expectEachReads(dir, moved);

    // A crash came after the objects landed, before the pack was removed.
    const packs = await fs.promises.readdir(packDirOf(dir));
    const repaired = packs.find((name) => name.endsWith(".pack"));
    if (repaired === undefined) throw new Error("expected a repaired pack");
    await fs.promises.copyFile(
      path.join(packDirOf(dir), repaired),
      path.join(damagedDirOf(dir), "pack-moved.pack"),
    );

    expect((await repairDamagedPacks(runtime, dir)).recovered).toEqual([
      path.join(damagedDirOf(dir), "pack-moved.pack"),
    ]);
    expect((await fs.promises.readdir(packDirOf(dir))).sort()).toEqual(
      packs.sort(),
    );
    await expectEachReads(dir, moved);
  });

  test("moves nothing from a repository whose indexes are whole, or that has no pack directory", async () => {
    const dir = await tempRepo();
    await packInto(dir, "a", 300);
    const nothing = { recovered: [], setAside: [], lostIndexes: [] };

    expect(await repairDamagedPacks(runtime, dir)).toEqual(nothing);
    expect(fs.existsSync(damagedDirOf(dir))).toBe(false);

    await fs.promises.rm(packDirOf(dir), { recursive: true, force: true });
    expect(await repairDamagedPacks(runtime, dir)).toEqual(nothing);
  });
});
