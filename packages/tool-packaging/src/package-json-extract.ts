// Single source of truth for "open an npm-style tarball, find the
// package/package.json entry, parse it as JSON, hand the parsed value
// back". Used by the hub-side resolver (`AssetRegistrySource` builds
// packuments from asset-stored tarballs) and the hub-sessions package
// (the `package-registry` kind handler validates uploads before the
// commit is accepted).
//
// Uses Web `DecompressionStream("gzip")` and a streaming ustar/PAX/GNU tar
// block reader so it runs without Node APIs (including Cloudflare Workers).

import { type } from "arktype";

import { PackageJSON } from "@intx/types/package-json";

const TAR_BLOCK_BYTES = 512;
const MAX_METADATA_ENTRY_BYTES = 1024 * 1024;
const MAX_PACKAGE_JSON_BYTES = 16 * 1024 * 1024;
// Bounds total uncompressed archive bytes read (including skipped entries and
// trailing drains) so a small gzipped upload cannot expand unboundedly.
const DEFAULT_MAX_DECOMPRESSED_BYTES = 128 * 1024 * 1024;

export interface ExtractTarballPackageJSONOpts {
  readonly maxDecompressedBytes?: number;
}

const utf8Decoder = new TextDecoder();

/**
 * Outcome of extracting the top-level `package.json` entry from an
 * npm-style tarball.
 *
 * `kind: "ok"` carries a value already validated against `PackageJSON`;
 * `kind: "shape-invalid"` distinguishes "JSON parsed cleanly but did
 * not match the expected schema" from "the JSON itself was malformed"
 * (`kind: "json-error"`). Callers that ship their own domain error type
 * can map the rejected outcomes onto whatever shape they raise.
 */
export type ExtractPackageJSONOutcome =
  | { kind: "ok"; parsed: PackageJSON; raw: unknown }
  | { kind: "missing-entry" }
  | { kind: "multiple-entries"; paths: string[] }
  | { kind: "parse-error"; message: string }
  | { kind: "json-error"; message: string }
  | { kind: "shape-invalid"; message: string; raw: unknown };

function isGzip(bytes: Uint8Array): boolean {
  return bytes.length >= 2 && bytes[0] === 0x1f && bytes[1] === 0x8b;
}

function isZeroBlock(block: Uint8Array): boolean {
  for (const byte of block) {
    if (byte !== 0) return false;
  }
  return true;
}

function readCString(block: Uint8Array, start: number, length: number): string {
  let end = start;
  const limit = start + length;
  while (end < limit && block[end] !== 0) {
    end += 1;
  }
  return utf8Decoder.decode(block.subarray(start, end));
}

function parseOctal(block: Uint8Array, start: number, length: number): number {
  const text = readCString(block, start, length).trim();
  if (text.length === 0) return 0;
  if (!/^[0-7]+$/.test(text)) {
    throw new Error(
      `invalid octal field in tar header: ${JSON.stringify(text)}`,
    );
  }
  return Number.parseInt(text, 8);
}

function parseTarSize(block: Uint8Array): number {
  const first = block[124];
  if (first !== undefined && (first & 0x80) !== 0) {
    // GNU/POSIX base-256 encoding: bit 7 of the first byte marks the format,
    // bit 6 is the sign bit (negative sizes are rejected).
    if ((first & 0x40) !== 0) {
      throw new Error("negative base-256 size in tar header");
    }
    let value = first & 0x3f;
    for (let i = 125; i < 136; i += 1) {
      value = value * 256 + (block[i] ?? 0);
      if (!Number.isSafeInteger(value)) {
        throw new Error("tar entry size exceeds safe integer range");
      }
    }
    return value;
  }
  return parseOctal(block, 124, 12);
}

function verifyTarChecksum(block: Uint8Array): void {
  const stored = parseOctal(block, 148, 8);
  let unsignedSum = 0;
  let signedSum = 0;
  for (let i = 0; i < TAR_BLOCK_BYTES; i += 1) {
    const byte = i >= 148 && i < 156 ? 0x20 : (block[i] ?? 0);
    unsignedSum += byte;
    signedSum += byte > 127 ? byte - 256 : byte;
  }
  if (stored !== unsignedSum && stored !== signedSum) {
    throw new Error("invalid tar header checksum");
  }
}

function ustarPath(block: Uint8Array): string {
  const name = readCString(block, 0, 100);
  // Only POSIX ustar (`"ustar\0"` + `"00"`) stores a path prefix at offset 345;
  // old GNU tar (`"ustar  \0"`) uses those bytes for atime/ctime/sparse fields.
  const isPosixUstar =
    block[262] === 0 &&
    readCString(block, 257, 6) === "ustar" &&
    block[263] === 0x30 &&
    block[264] === 0x30;
  if (isPosixUstar) {
    const prefix = readCString(block, 345, 155);
    if (prefix.length > 0) {
      return `${prefix}/${name}`;
    }
  }
  return name;
}

interface PaxOverrides {
  path?: string;
  linkpath?: string;
  size?: number;
}

function parsePaxRecords(data: Uint8Array): PaxOverrides {
  const overrides: PaxOverrides = {};
  let offset = 0;
  while (offset < data.length) {
    let spaceIdx = offset;
    while (spaceIdx < data.length && data[spaceIdx] !== 0x20) {
      spaceIdx += 1;
    }
    if (spaceIdx >= data.length) {
      throw new Error("malformed PAX extended header");
    }
    const lenText = utf8Decoder.decode(data.subarray(offset, spaceIdx));
    if (!/^[0-9]+$/.test(lenText)) {
      throw new Error("invalid PAX extended header record length");
    }
    const recordLen = Number.parseInt(lenText, 10);
    if (
      !Number.isSafeInteger(recordLen) ||
      recordLen <= spaceIdx - offset + 1 ||
      offset + recordLen > data.length
    ) {
      throw new Error("invalid PAX extended header record length");
    }
    const bodyEnd = offset + recordLen;
    if (data[bodyEnd - 1] !== 0x0a) {
      throw new Error("PAX extended header record missing newline terminator");
    }
    const record = utf8Decoder.decode(data.subarray(spaceIdx + 1, bodyEnd - 1));
    const eqIdx = record.indexOf("=");
    if (eqIdx > 0) {
      const key = record.slice(0, eqIdx);
      const value = record.slice(eqIdx + 1);
      if (key === "path") {
        overrides.path = value;
      } else if (key === "linkpath") {
        overrides.linkpath = value;
      } else if (key === "size") {
        if (!/^[0-9]+$/.test(value)) {
          throw new Error(`invalid PAX size: ${JSON.stringify(value)}`);
        }
        const parsedSize = Number.parseInt(value, 10);
        if (!Number.isSafeInteger(parsedSize) || parsedSize < 0) {
          throw new Error(`invalid PAX size: ${JSON.stringify(value)}`);
        }
        overrides.size = parsedSize;
      }
    }
    offset = bodyEnd;
  }
  return overrides;
}

interface ByteReader {
  readBlockOrEof(length: number): Promise<Uint8Array | null>;
  readExact(length: number): Promise<Uint8Array>;
  skip(length: number): Promise<void>;
  drain(): Promise<void>;
  close(): Promise<void>;
}

function createStreamByteReader(
  stream: ReadableStream<Uint8Array>,
  maxDecompressedBytes: number,
): ByteReader {
  const reader = stream.getReader();
  let current: Uint8Array = new Uint8Array(0);
  let pos = 0;
  let eof = false;
  let totalBytesRead = 0;

  async function refill(): Promise<boolean> {
    if (eof) return false;
    while (pos >= current.length) {
      const { value, done } = await reader.read();
      if (done) {
        eof = true;
        current = new Uint8Array(0);
        pos = 0;
        return false;
      }
      if (value.length > 0) {
        totalBytesRead += value.length;
        if (totalBytesRead > maxDecompressedBytes) {
          throw new Error(
            `tar archive exceeds maximum decompressed size of ${String(maxDecompressedBytes)} bytes`,
          );
        }
        current = value;
        pos = 0;
        return true;
      }
    }
    return true;
  }

  async function readBytes(length: number): Promise<Uint8Array> {
    const available = current.length - pos;
    if (available >= length) {
      const slice = current.slice(pos, pos + length);
      pos += length;
      return slice;
    }
    const out = new Uint8Array(length);
    let written = 0;
    while (written < length) {
      if (!(await refill())) {
        throw new Error("unexpected end of tar archive");
      }
      const take = Math.min(length - written, current.length - pos);
      out.set(current.subarray(pos, pos + take), written);
      pos += take;
      written += take;
    }
    return out;
  }

  return {
    async readBlockOrEof(length: number): Promise<Uint8Array | null> {
      if (length === 0) return new Uint8Array(0);
      if (!(await refill())) return null;
      return readBytes(length);
    },

    async readExact(length: number): Promise<Uint8Array> {
      if (length === 0) return new Uint8Array(0);
      if (!(await refill())) {
        throw new Error("unexpected end of tar archive");
      }
      return readBytes(length);
    },

    async skip(length: number): Promise<void> {
      let remaining = length;
      while (remaining > 0) {
        if (!(await refill())) {
          throw new Error("unexpected end of tar archive");
        }
        const take = Math.min(remaining, current.length - pos);
        pos += take;
        remaining -= take;
      }
    },

    async drain(): Promise<void> {
      while (!eof) {
        pos = current.length;
        await refill();
      }
    },

    async close(): Promise<void> {
      try {
        await reader.cancel();
      } catch {
        // Ignore secondary cancel error when tearing down after a parse fault.
      } finally {
        reader.releaseLock();
      }
    },
  };
}

function openTarStream(bytes: Uint8Array): ReadableStream<Uint8Array> {
  // Avoid copying the tarball buffer when already backed by an ArrayBuffer;
  // narrow to `Uint8Array<ArrayBuffer>` so `DecompressionStream` accepts it.
  const chunk: Uint8Array<ArrayBuffer> =
    bytes.buffer instanceof ArrayBuffer
      ? new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength)
      : new Uint8Array(bytes);
  const source = new ReadableStream<Uint8Array<ArrayBuffer>>({
    start(controller) {
      controller.enqueue(chunk);
      controller.close();
    },
  });
  return isGzip(bytes)
    ? source.pipeThrough(new DecompressionStream("gzip"))
    : source;
}

function tarPadding(size: number): number {
  const rem = size % TAR_BLOCK_BYTES;
  return rem === 0 ? 0 : TAR_BLOCK_BYTES - rem;
}

/**
 * Stream the tarball bytes through a tar parser, drain only the top-
 * level `package.json` member, JSON.parse the collected bytes, run them
 * through `PackageJSON`, and return a discriminated outcome. The bytes
 * argument may be any Uint8Array (tarball or gzipped tarball —
 * gzip is auto-detected from the magic header).
 *
 * The tar entry is matched by its tail (`<segment>/package.json` with
 * exactly two segments) rather than the literal `package/package.json`
 * path because the sidecar's tarball extractor uses `strip:1` and
 * therefore accepts any first segment. Matching by tail here keeps the
 * hub's validation aligned with the sidecar's runtime contract — a
 * tarball whose top-level directory is not literally `package/` will
 * load identically in both places.
 *
 * The raw parsed JSON is surfaced alongside the validated descriptor on
 * success so callers that need fields outside `PackageJSON`'s minimum
 * schema (the resolver's asset registry passes on `dependencies`,
 * `optionalDependencies` and the other fields its walk reads) can read them
 * without re-extracting.
 */
export async function extractTarballPackageJSON(
  bytes: Uint8Array,
  opts?: ExtractTarballPackageJSONOpts,
): Promise<ExtractPackageJSONOutcome> {
  const maxDecompressedBytes =
    opts?.maxDecompressedBytes ?? DEFAULT_MAX_DECOMPRESSED_BYTES;
  const reader = createStreamByteReader(
    openTarStream(bytes),
    maxDecompressedBytes,
  );
  let pkgJsonBuf: Uint8Array | null = null;
  // Capture every top-level `<seg>/package.json` path we see during
  // the walk so the kind handler can reject ambiguous archives.
  const topLevelPackageJSONPaths: string[] = [];

  try {
    // Matches node-tar: global PAX ('g') applies size but ignores path;
    // per-entry overrides from 'x'/'X' and 'L'/'N' merge in stream order
    // (last wins), and 'K' (GNU LongLink) consumes its payload without
    // clearing pending overrides.
    let globalPaxSize: number | undefined;
    let nextPax: PaxOverrides | null = null;
    let sawNullBlock = false;

    const readMetadataPayload = async (
      size: number,
      label: string,
    ): Promise<Uint8Array> => {
      if (size > MAX_METADATA_ENTRY_BYTES) {
        throw new Error(`${label} exceeds maximum size`);
      }
      const data = await reader.readExact(size);
      const pad = tarPadding(size);
      if (pad > 0) await reader.skip(pad);
      return data;
    };

    for (;;) {
      const header = await reader.readBlockOrEof(TAR_BLOCK_BYTES);
      if (header === null) break;
      if (isZeroBlock(header)) {
        // POSIX tar and node-tar terminate only on two consecutive zero blocks;
        // a single zero block is skipped so trailing entries cannot hide behind it.
        if (sawNullBlock) {
          // Drain to EOF so any corrupt gzip trailer still surfaces as parse-error.
          await reader.drain();
          break;
        }
        sawNullBlock = true;
        continue;
      }
      sawNullBlock = false;

      verifyTarChecksum(header);
      const headerSize = parseTarSize(header);
      const typeflag = header[156] ?? 0;

      // PAX per-entry ('x'), Solaris old extended ('X'), or global ('g') headers.
      if (typeflag === 0x78 || typeflag === 0x58 || typeflag === 0x67) {
        const data = await readMetadataPayload(
          headerSize,
          "PAX extended header",
        );
        const parsed = parsePaxRecords(data);
        if (typeflag === 0x67) {
          if (parsed.size !== undefined) {
            globalPaxSize = parsed.size;
          }
        } else {
          nextPax = { ...(nextPax ?? {}), ...parsed };
        }
        continue;
      }

      // GNU LongName ('L') or OldGnuLongPath ('N') header for the next entry.
      if (typeflag === 0x4c || typeflag === 0x4e) {
        const data = await readMetadataPayload(
          headerSize,
          "GNU longname header",
        );
        nextPax = {
          ...(nextPax ?? {}),
          path: readCString(data, 0, data.length),
        };
        continue;
      }

      // GNU LongLink ('K') metadata header: capture linkpath without clearing
      // pending path/size overrides for the upcoming entry.
      if (typeflag === 0x4b) {
        const data = await readMetadataPayload(
          headerSize,
          "GNU longlink header",
        );
        nextPax = {
          ...(nextPax ?? {}),
          linkpath: readCString(data, 0, data.length),
        };
        continue;
      }

      const entryPath = nextPax?.path ?? ustarPath(header);
      const linkpath = nextPax?.linkpath ?? readCString(header, 157, 100);
      const normalizedType = typeflag === 0x00 ? 0x30 : typeflag;
      const isLink = normalizedType === 0x31 || normalizedType === 0x32;
      // node-tar rejects these three invalid-header cases without consuming
      // body bytes; fail closed here so a crafted header with non-zero size
      // cannot desync the two parsers and hide a trailing package.json.
      if (entryPath === "") {
        throw new Error("tar entry has empty path");
      }
      if (isLink && linkpath === "") {
        throw new Error(
          `tar link entry ${JSON.stringify(entryPath)} missing linkpath`,
        );
      }
      if (!isLink && linkpath !== "") {
        throw new Error(
          `tar non-link entry ${JSON.stringify(entryPath)} carries unexpected linkpath`,
        );
      }
      // node-tar treats '0'/'\0' entries ending with '/' as directories and
      // forces directory size to 0 regardless of the header size field.
      const isDirectory =
        normalizedType === 0x35 ||
        (normalizedType === 0x30 && entryPath.endsWith("/"));
      const effectiveSize = isDirectory
        ? 0
        : (nextPax?.size ?? globalPaxSize ?? headerSize);
      nextPax = null;

      const segments = entryPath.split("/");
      const isTopLevelPackageJSON =
        segments.length === 2 && segments[1] === "package.json";
      if (isTopLevelPackageJSON) {
        const isRegularFile =
          !isDirectory && (normalizedType === 0x30 || normalizedType === 0x37);
        if (!isRegularFile) {
          throw new Error(
            `top-level package.json entry ${JSON.stringify(entryPath)} is not a regular file`,
          );
        }
        topLevelPackageJSONPaths.push(entryPath);
      }

      const entryPad = tarPadding(effectiveSize);
      if (isTopLevelPackageJSON && pkgJsonBuf === null) {
        if (effectiveSize > MAX_PACKAGE_JSON_BYTES) {
          throw new Error("package.json entry exceeds maximum size");
        }
        pkgJsonBuf = await reader.readExact(effectiveSize);
        if (entryPad > 0) await reader.skip(entryPad);
      } else {
        if (effectiveSize + entryPad > 0) {
          await reader.skip(effectiveSize + entryPad);
        }
      }
    }
  } catch (cause) {
    return {
      kind: "parse-error",
      message: cause instanceof Error ? cause.message : String(cause),
    };
  } finally {
    await reader.close();
  }

  if (pkgJsonBuf === null) {
    return { kind: "missing-entry" };
  }
  if (topLevelPackageJSONPaths.length > 1) {
    return {
      kind: "multiple-entries",
      paths: topLevelPackageJSONPaths,
    };
  }

  let raw: unknown;
  try {
    raw = JSON.parse(utf8Decoder.decode(pkgJsonBuf));
  } catch (cause) {
    return {
      kind: "json-error",
      message: cause instanceof Error ? cause.message : String(cause),
    };
  }
  const validated = PackageJSON(raw);
  if (validated instanceof type.errors) {
    return { kind: "shape-invalid", message: validated.summary, raw };
  }
  return { kind: "ok", parsed: validated, raw };
}
