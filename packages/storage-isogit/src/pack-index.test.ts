import { afterEach, describe, expect, test } from "bun:test";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import git from "isomorphic-git";

import { createNodeStorageRuntime } from "./node-runtime";
import {
  createObjectPresence,
  isWholePackIndex,
  packedObjectLookup,
} from "./pack-index";
import { normalizeRuntime } from "./runtime";

const runtime = normalizeRuntime(createNodeStorageRuntime());
const tempDirs: string[] = [];

async function tempRepo(): Promise<string> {
  const dir = await fs.promises.mkdtemp(path.join(os.tmpdir(), "pack-index-"));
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

async function writeBlobs(dir: string, prefix: string, count: number) {
  const oids: string[] = [];
  for (let i = 0; i < count; i++) {
    oids.push(
      await git.writeBlob({
        fs,
        dir,
        blob: new TextEncoder().encode(`${prefix} ${String(i)}`),
      }),
    );
  }
  return oids;
}

// Pack blobs written in a scratch repo into `dir`, so `dir` holds them
// only in a pack and never loose.
async function packInto(dir: string, name: string, prefix: string) {
  const scratch = await tempRepo();
  const oids = await writeBlobs(scratch, prefix, 300);
  const { packfile } = await git.packObjects({ fs, dir: scratch, oids });
  if (packfile === undefined) throw new Error("packObjects returned no pack");
  const filepath = path.join(".git", "objects", "pack", `pack-${name}.pack`);
  await fs.promises.mkdir(path.join(dir, ".git", "objects", "pack"), {
    recursive: true,
  });
  await fs.promises.writeFile(path.join(dir, filepath), packfile);
  await git.indexPack({ fs, dir, filepath });
  return oids;
}

const packDirOf = (dir: string) => path.join(dir, ".git", "objects", "pack");

async function lookup(dir: string) {
  const packDir = packDirOf(dir);
  return packedObjectLookup(
    runtime,
    packDir,
    await fs.promises.readdir(packDir),
  );
}

describe("packedObjectLookup", () => {
  test("names the pack that holds each object, and none for others", async () => {
    const dir = await tempRepo();
    const first = await packInto(dir, "a", "first");
    const second = await packInto(dir, "b", "second");
    const absent = await writeBlobs(await tempRepo(), "absent", 300);

    const holding = await lookup(dir);
    for (const oid of first) expect(holding(oid)).toBe("pack-a.idx");
    for (const oid of second) expect(holding(oid)).toBe("pack-b.idx");
    for (const oid of absent) expect(holding(oid)).toBeUndefined();
  });

  test("does not count a loose object as packed", async () => {
    const dir = await tempRepo();
    await packInto(dir, "a", "packed");
    const [loose] = await writeBlobs(dir, "loose", 1);
    if (loose === undefined) throw new Error("no blob written");

    expect((await lookup(dir))(loose)).toBeUndefined();
  });

  test("throws at a file that is not a whole version 2 pack index, as isomorphic-git's reads do", async () => {
    const dir = await tempRepo();
    await packInto(dir, "a", "packed");
    await fs.promises.writeFile(
      path.join(packDirOf(dir), "pack-bad.idx"),
      "not an index",
    );

    await expect(lookup(dir)).rejects.toThrow(
      "pack-bad.idx is not a whole version 2 pack index",
    );
  });

  // git writes an offset past 2 GiB as a 64-bit entry. An index made with
  // `--index-version=2,0x20` holds every offset past 32 bytes that way, so a
  // small pack covers that layout.
  test("names every object of an index that holds its offsets as 64-bit entries", async () => {
    const dir = await tempRepo();
    const oids = await packInto(dir, "a", "packed");
    const index = path.join(packDirOf(dir), "pack-a.idx");
    await fs.promises.rm(index);
    // Inherited from a parent git process, `GIT_DIR` and its kin would
    // point the command at that repository.
    execFileSync(
      "git",
      [
        "index-pack",
        "--index-version=2,0x20",
        "-o",
        index,
        path.join(packDirOf(dir), "pack-a.pack"),
      ],
      {
        env: Object.fromEntries(
          Object.entries(process.env).filter(
            ([key]) => !key.startsWith("GIT_"),
          ),
        ),
        stdio: ["ignore", "pipe", "pipe"],
      },
    );
    const bytes = new Uint8Array(await fs.promises.readFile(index));

    // Past the header, fan-out, one id, CRC and 32-bit offset per object,
    // and the two checksums, it holds 64-bit offsets.
    expect(bytes.byteLength).toBeGreaterThan(1032 + oids.length * 28 + 40);
    expect(await isWholePackIndex(bytes)).toBe(true);
    const found = await lookup(dir);
    for (const oid of oids) expect(found(oid)).toBe("pack-a.idx");
    expect(found("0".repeat(40))).toBeUndefined();
  });
});

describe("createObjectPresence", () => {
  test("tells an object held loose or in a pack from one held nowhere", async () => {
    const dir = await tempRepo();
    const [loose] = await writeBlobs(dir, "loose", 1);
    const [packed] = await packInto(dir, "a", "packed");
    const [absent] = await writeBlobs(await tempRepo(), "absent", 1);
    if (loose === undefined || packed === undefined || absent === undefined)
      throw new Error("expected blobs");
    const present = createObjectPresence(runtime, dir);

    expect(await present(loose)).toBe(true);
    expect(await present(packed)).toBe(true);
    expect(await present(absent)).toBe(false);
  });

  test("a repository with no pack directory holds only its loose objects", async () => {
    const dir = await tempRepo();
    await fs.promises.rm(packDirOf(dir), { recursive: true, force: true });
    const [absent] = await writeBlobs(await tempRepo(), "absent", 1);
    if (absent === undefined) throw new Error("expected a blob");

    expect(await createObjectPresence(runtime, dir)(absent)).toBe(false);
  });
});
