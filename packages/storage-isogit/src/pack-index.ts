import { hasCode } from "@intx/types/has-code";
import { hexDecode } from "@intx/types/hex";

import { pathExists, type NormalizedStorageRuntime } from "./runtime";

// Version 2 pack index layout: magic, version, a 256-entry fanout of
// cumulative object counts by first byte, the sorted object names, a CRC
// and a 4-byte offset per object, 8 bytes per offset past 2 GiB, then the
// pack's SHA-1 and the index's own.
const INDEX_MAGIC = [0xff, 0x74, 0x4f, 0x63];
const FANOUT_OFFSET = 8;
const NAMES_OFFSET = FANOUT_OFFSET + 256 * 4;
const NAME_BYTES = 20;
const PER_OBJECT_BYTES = NAME_BYTES + 4 + 4;
const LARGE_OFFSET_BYTES = 8;

type PackIndexNames = {
  readonly name: string;
  readonly bytes: Uint8Array;
  readonly view: DataView;
};

// The object count of a version 2 index whose tables fit its size, or
// undefined for any other file.
function packIndexCount(bytes: Uint8Array): number | undefined {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (
    bytes.byteLength < NAMES_OFFSET ||
    INDEX_MAGIC.some((byte, i) => view.getUint8(i) !== byte) ||
    view.getUint32(4) !== 2
  ) {
    return undefined;
  }
  const count = view.getUint32(FANOUT_OFFSET + 255 * 4);
  const largeOffsetBytes =
    bytes.byteLength - NAMES_OFFSET - count * PER_OBJECT_BYTES - 2 * NAME_BYTES;
  return largeOffsetBytes >= 0 &&
    largeOffsetBytes % LARGE_OFFSET_BYTES === 0 &&
    largeOffsetBytes <= count * LARGE_OFFSET_BYTES
    ? count
    : undefined;
}

function readPackIndexNames(
  name: string,
  bytes: Uint8Array,
  filepath: string,
): PackIndexNames {
  if (packIndexCount(bytes) === undefined) {
    throw new Error(`${filepath} is not a whole version 2 pack index`);
  }
  return {
    name,
    bytes,
    view: new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength),
  };
}

/**
 * Whether the SHA-1 that ends `bytes` is the SHA-1 of the rest, as git
 * ends every pack and pack index. A crash that tore the file leaves it
 * unmatched.
 */
export async function trailerMatches(bytes: Uint8Array): Promise<boolean> {
  if (bytes.byteLength < NAME_BYTES) return false;
  const body = bytes.subarray(0, bytes.byteLength - NAME_BYTES);
  const digest = new Uint8Array(
    await crypto.subtle.digest(
      "SHA-1",
      // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- Web Crypto's BufferSource type rejects Uint8Array<ArrayBufferLike> under TS 5.9 (microsoft/TypeScript#62240); the digest only reads the bytes, so a view hashes the pack without a copy
      body as Uint8Array<ArrayBuffer>,
    ),
  );
  const trailer = bytes.subarray(bytes.byteLength - NAME_BYTES);
  return digest.every((byte, i) => byte === trailer[i]);
}

/** Whether `bytes` is a whole version 2 pack index. */
export async function isWholePackIndex(bytes: Uint8Array): Promise<boolean> {
  return packIndexCount(bytes) !== undefined && (await trailerMatches(bytes));
}

function compareName(
  bytes: Uint8Array,
  offset: number,
  name: Uint8Array,
): number {
  for (let i = 0; i < NAME_BYTES; i++) {
    const diff = (bytes[offset + i] ?? 0) - (name[i] ?? 0);
    if (diff !== 0) return diff;
  }
  return 0;
}

function indexHolds({ bytes, view }: PackIndexNames, name: Uint8Array) {
  const first = name[0] ?? 0;
  let low = first === 0 ? 0 : view.getUint32(FANOUT_OFFSET + (first - 1) * 4);
  let high = view.getUint32(FANOUT_OFFSET + first * 4);
  while (low < high) {
    const mid = (low + high) >>> 1;
    const order = compareName(bytes, NAMES_OFFSET + mid * NAME_BYTES, name);
    if (order === 0) return true;
    if (order < 0) low = mid + 1;
    else high = mid;
  }
  return false;
}

/**
 * The index file, in `packDir`, of a pack that holds an object, or
 * undefined when no pack does, found by a binary search of the index of
 * each pack `entries` lists, without reading the object. Each index is
 * read once per call. An index whose tables do not fit its size throws, as
 * it fails isomorphic-git's reads; `repairDamagedPacks` moves such packs
 * away first.
 */
export async function packedObjectLookup(
  runtime: NormalizedStorageRuntime,
  packDir: string,
  entries: readonly string[],
): Promise<(oid: string) => string | undefined> {
  const indexes: PackIndexNames[] = [];
  for (const name of entries) {
    if (!name.endsWith(".idx")) continue;
    const filepath = runtime.path.join(packDir, name);
    indexes.push(
      readPackIndexNames(name, await runtime.fs.readFile(filepath), filepath),
    );
  }
  return (oid) => {
    const name = hexDecode(oid);
    return indexes.find((index) => indexHolds(index, name))?.name;
  };
}

/**
 * Whether the repository at `dir` holds an object, told without reading
 * it: loose by its path, or packed by the names a pack index lists. The
 * pack directory is listed, and its indexes read, once, at the first
 * object no loose file holds, so a pack published after that counts as
 * holding nothing.
 */
export function createObjectPresence(
  runtime: NormalizedStorageRuntime,
  dir: string,
): (oid: string) => Promise<boolean> {
  const objectsDir = runtime.path.join(dir, ".git", "objects");
  const packDir = runtime.path.join(objectsDir, "pack");
  let packed: Promise<(oid: string) => string | undefined> | undefined;
  async function lookUpPacks() {
    let entries: string[];
    try {
      entries = await runtime.fs.readdir(packDir);
    } catch (cause) {
      if (hasCode(cause) && cause.code === "ENOENT") return () => undefined;
      throw cause;
    }
    return packedObjectLookup(runtime, packDir, entries);
  }
  return async (oid) => {
    const loose = runtime.path.join(objectsDir, oid.slice(0, 2), oid.slice(2));
    if (await pathExists(runtime, loose)) return true;
    packed ??= lookUpPacks();
    return (await packed)(oid) !== undefined;
  };
}
