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
const utf8Encoder = new TextEncoder();

/**
 * Outcome of finding the top-level `package.json` entry in an npm-style
 * tarball: its raw bytes, or why the archive has no single such entry.
 */
export type ExtractPackageJSONBytesOutcome =
  | { kind: "ok"; bytes: Uint8Array }
  | { kind: "missing-entry" }
  | { kind: "multiple-entries"; paths: string[] }
  | { kind: "parse-error"; message: string };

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
  // node-tar's decNumber reads past offset 156 if bytes 148..155 lack a NUL or
  // space terminator, and only accepts unsigned checksums.
  const rawChecksum = utf8Decoder.decode(block.subarray(148, 156));
  if (!/^ *[0-7]+[\0 ]/.test(rawChecksum)) {
    throw new Error("invalid tar header checksum field");
  }
  const stored = parseOctal(block, 148, 8);
  let unsignedSum = 0;
  for (let i = 0; i < TAR_BLOCK_BYTES; i += 1) {
    unsignedSum += i >= 148 && i < 156 ? 0x20 : (block[i] ?? 0);
  }
  if (stored !== unsignedSum) {
    throw new Error("invalid tar header checksum");
  }
}

// node-tar drops a header string's bytes from its first NUL only up to a
// newline, so the bytes after one can reach its paths, NULs included.
function readNulTerminated(data: Uint8Array, label: string): string {
  const nulIdx = data.indexOf(0);
  if (nulIdx !== -1) {
    for (let i = nulIdx + 1; i < data.length; i += 1) {
      if (data[i] !== 0) {
        throw new Error(`${label} contains non-NUL bytes after NUL terminator`);
      }
    }
    return utf8Decoder.decode(data.subarray(0, nulIdx));
  }
  return utf8Decoder.decode(data);
}

function ustarPath(block: Uint8Array): string {
  const name = readNulTerminated(block.subarray(0, 100), "tar header name");
  // Only POSIX ustar (`"ustar\0"` + `"00"`) stores a path prefix at offset 345;
  // old GNU tar (`"ustar  \0"`) uses those bytes for atime/ctime/sparse fields.
  const isPosixUstar =
    block[262] === 0 &&
    readCString(block, 257, 6) === "ustar" &&
    block[263] === 0x30 &&
    block[264] === 0x30;
  if (isPosixUstar) {
    // node-tar keeps a file's atime and ctime in the prefix field's last 24
    // bytes, and reads a 130-byte prefix, when byte 475 is NUL.
    const prefix = readNulTerminated(
      block.subarray(345, block[475] === 0 ? 475 : 500),
      "tar header prefix",
    );
    if (prefix.length > 0) {
      if (name.length === 0) {
        throw new Error("tar header has empty name with ustar prefix");
      }
      return `${prefix}/${name}`;
    }
  }
  return name;
}

// Compute the path `tar.extract({ strip: 1 })` writes relative to cwd, or null
// when `node-tar` drops or skips the entry.
function extractedEntryPath(entryPath: string): string | null {
  const parts = entryPath.split("/");
  if (parts.length < 2) return null;
  const stripped = parts.slice(1).join("/").replace(/^\/+/, "");
  const normalized: string[] = [];
  for (const segment of stripped.split("/")) {
    if (segment === "..") return null;
    if (segment === "" || segment === ".") continue;
    normalized.push(segment);
  }
  return normalized.join("/");
}

interface PaxOverrides {
  path?: string;
  linkpath?: string;
  size?: number;
}

const PAX_TIME_KEY = /^([A-Z]+\.)?([mac]|birth|creation)time$/;
const PAX_NUMBER_KEYS = new Set(["size", "uid", "gid", "dev", "ino", "nlink"]);
const PAX_TEXT_KEYS = new Set([
  "uname",
  "gname",
  "charset",
  "hdrcharset",
  "comment",
]);

// node-tar copies every PAX key onto its header and entry objects, so a key
// such as `typeKey` makes it drop the header. It turns an all-digit value into
// a number and a time into a Date, and a numeric path or an invalid date then
// throws inside its unpack, where the extract cannot catch it. Allow only the
// keys node-tar reads safely, in the forms it reads them, and vendor keys,
// which hold a dot.
function checkPaxRecord(key: string, value: string): void {
  // node-tar renames these SCHILY keys before it reads them, with no end anchor.
  const readKey = key.replace(/^SCHILY\.(dev|ino|nlink)/, "$1");
  if (PAX_TIME_KEY.test(readKey)) {
    if (
      !/^-?[0-9]+(\.[0-9]+)?$/.test(value) ||
      Number.isNaN(new Date(Number(value) * 1000).getTime())
    ) {
      throw new Error(
        `invalid PAX ${readKey}: ${JSON.stringify(value)} is not a time`,
      );
    }
    return;
  }
  if (readKey.includes(".")) return;
  if (readKey === "path" || readKey === "linkpath") {
    if (/^[0-9]+$/.test(value)) {
      throw new Error(
        `PAX ${readKey} ${JSON.stringify(value)} is all digits, which node-tar reads as a number`,
      );
    }
    return;
  }
  if (PAX_NUMBER_KEYS.has(readKey)) {
    if (!/^[0-9]+$/.test(value)) {
      throw new Error(`invalid PAX ${readKey}: ${JSON.stringify(value)}`);
    }
    return;
  }
  if (PAX_TEXT_KEYS.has(readKey)) return;
  throw new Error(`unsupported PAX key ${JSON.stringify(key)}`);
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
    // node-tar skips the record's length prefix by the length of the parsed
    // number, so a leading zero would shift where it reads the key.
    if (!/^[1-9][0-9]*$/.test(lenText)) {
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
    const raw = data.subarray(spaceIdx + 1, bodyEnd - 1);
    const record = utf8Decoder.decode(raw);
    if (record.includes("\n")) {
      throw new Error("PAX extended header record value contains newline");
    }
    const eqIdx = record.indexOf("=");
    const key = eqIdx < 0 ? record : record.slice(0, eqIdx);
    // node-tar decodes with replacement characters and skips a record whose
    // length then no longer matches, such as a binary xattr from macOS tar.
    if (utf8Encoder.encode(record).length !== raw.length) {
      if (!key.includes(".")) {
        throw new Error(`PAX ${JSON.stringify(key)} is not valid UTF-8`);
      }
      offset = bodyEnd;
      continue;
    }
    // node-tar reads a record with no `=` as its key with an empty value.
    if (eqIdx <= 0) {
      throw new Error(
        `PAX extended header record ${JSON.stringify(record)} has no key`,
      );
    }
    const value = record.slice(eqIdx + 1);
    checkPaxRecord(key, value);
    if (key === "path") {
      // The fallback check reads one path per header.
      if (overrides.path !== undefined) {
        throw new Error("PAX extended header sets path twice");
      }
      overrides.path = value;
    } else if (key === "linkpath") {
      overrides.linkpath = value;
    } else if (key === "size") {
      const parsedSize = Number.parseInt(value, 10);
      if (!Number.isSafeInteger(parsedSize)) {
        throw new Error(`invalid PAX size: ${JSON.stringify(value)}`);
      }
      overrides.size = parsedSize;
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
 * Stream the tarball bytes through the tar parser and return the raw bytes of
 * the unique top-level `package.json` entry (matching `tar.extract({ strip: 1 })`).
 * Shared by `extractTarballPackageJSON` on the Hub and the sidecar's tarball
 * cache, which refuses an archive this reader refuses before node-tar unpacks
 * it.
 */
export async function extractTarballPackageJSONBytes(
  bytes: Uint8Array,
  opts?: ExtractTarballPackageJSONOpts,
): Promise<ExtractPackageJSONBytesOutcome> {
  const maxDecompressedBytes =
    opts?.maxDecompressedBytes ?? DEFAULT_MAX_DECOMPRESSED_BYTES;
  if (!Number.isFinite(maxDecompressedBytes) || maxDecompressedBytes <= 0) {
    throw new Error(
      `extractTarballPackageJSON: maxDecompressedBytes must be a positive finite number; got ${String(maxDecompressedBytes)}`,
    );
  }
  const reader = createStreamByteReader(
    openTarStream(bytes),
    maxDecompressedBytes,
  );
  let pkgJsonBuf: Uint8Array | null = null;
  // Capture every top-level `<seg>/package.json` path we see during
  // the walk so the kind handler can reject ambiguous archives.
  const topLevelPackageJSONPaths: string[] = [];

  try {
    // Matches node-tar: global PAX ('g') applies size but ignores path and
    // linkpath; per-entry overrides from 'x'/'X' and 'L'/'N' merge in stream
    // order (last wins), and 'K' (GNU LongLink) consumes its payload without
    // clearing pending overrides.
    let globalPaxSize: number | undefined;
    let nextPax: PaxOverrides | null = null;
    // The paths node-tar keeps for the next entry if it drops its PAX path
    // record, `null` being the ustar name. node-tar decodes a PAX header one
    // decompressed chunk at a time and drops a record whose length a split
    // character then changes, which only a non-ASCII record can suffer.
    let pathFallbacks: (string | null)[] = [];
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
      const ustarLinkname = readNulTerminated(
        header.subarray(157, 257),
        "tar header linkname",
      );
      const isMetadata =
        typeflag === 0x78 ||
        typeflag === 0x58 ||
        typeflag === 0x67 ||
        typeflag === 0x4c ||
        typeflag === 0x4e ||
        typeflag === 0x4b;

      if (isMetadata) {
        // node-tar drops metadata headers with an empty path or non-empty
        // ustar linkname without consuming their payload.
        if (ustarPath(header) === "") {
          throw new Error("tar metadata header has empty path");
        }
        if (ustarLinkname !== "") {
          throw new Error("tar metadata header carries unexpected linkpath");
        }
      }

      // PAX per-entry ('x'), Solaris old extended ('X'), or global ('g') headers.
      if (typeflag === 0x78 || typeflag === 0x58 || typeflag === 0x67) {
        const data = await readMetadataPayload(
          headerSize,
          "PAX extended header",
        );
        const parsed = parsePaxRecords(data);
        if (typeflag === 0x67) {
          // node-tar's header ignores a global linkpath, but its entry then
          // links to it.
          if (parsed.linkpath !== undefined) {
            throw new Error("global PAX header carries a linkpath");
          }
          if (parsed.size !== undefined) {
            globalPaxSize = parsed.size;
          }
        } else {
          if (parsed.path !== undefined) {
            if (/[\u0080-\uffff]/.test(parsed.path)) {
              pathFallbacks.push(nextPax?.path ?? null);
            } else {
              pathFallbacks = [];
            }
          }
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
          path: readNulTerminated(data, "GNU longname header"),
        };
        pathFallbacks = [];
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
          linkpath: readNulTerminated(data, "GNU longlink header"),
        };
        continue;
      }

      const normalizedType = typeflag === 0x00 ? 0x30 : typeflag;
      // Only standard POSIX filesystem entry types ('0'..'7') take PAX/global
      // overrides in node-tar; fail closed on non-filesystem or unknown types.
      if (normalizedType < 0x30 || normalizedType > 0x37) {
        throw new Error(
          `unsupported tar entry typeflag 0x${typeflag.toString(16)}`,
        );
      }

      const entryPath = nextPax?.path ?? ustarPath(header);
      const linkpath = nextPax?.linkpath ?? ustarLinkname;
      const isLink = normalizedType === 0x31 || normalizedType === 0x32;
      // node-tar drops an invalid header without consuming its body, reads
      // that body as headers and keeps the pending PAX overrides for them.
      // Refuse every header it drops.
      if (entryPath === "") {
        throw new Error("tar entry has empty path");
      }
      for (const fallback of pathFallbacks) {
        const fallbackPath = fallback ?? ustarPath(header);
        if (
          fallbackPath === "" ||
          (extractedEntryPath(fallbackPath) === "package.json") !==
            (extractedEntryPath(entryPath) === "package.json") ||
          (normalizedType === 0x30 &&
            fallbackPath.endsWith("/") !== entryPath.endsWith("/"))
        ) {
          throw new Error(
            `tar entry ${JSON.stringify(entryPath)} reads differently from ${JSON.stringify(fallbackPath)}, which node-tar takes if it drops the PAX path`,
          );
        }
      }
      // node-tar keeps a NUL a PAX record carries, and its fs calls then
      // throw where the extract cannot catch them.
      if (entryPath.includes("\0") || linkpath.includes("\0")) {
        throw new Error(
          `tar entry ${JSON.stringify(entryPath)} has a NUL in its path or linkpath`,
        );
      }
      // node-tar checks a link's ustar linkname before PAX or a GNU long link
      // overrides it.
      if (isLink && (ustarLinkname === "" || linkpath === "")) {
        throw new Error(
          `tar link entry ${JSON.stringify(entryPath)} missing linkpath`,
        );
      }
      if (!isLink && (ustarLinkname !== "" || linkpath !== "")) {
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
      if (isLink && effectiveSize > 0) {
        throw new Error(
          `tar link entry ${JSON.stringify(entryPath)} carries non-zero body size`,
        );
      }
      nextPax = null;
      pathFallbacks = [];

      const isTopLevelPackageJSON =
        extractedEntryPath(entryPath) === "package.json";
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
  return { kind: "ok", bytes: pkgJsonBuf };
}

/**
 * Stream the tarball bytes through a tar parser, drain only the top-
 * level `package.json` member, JSON.parse the collected bytes, run them
 * through `PackageJSON`, and return a discriminated outcome. The bytes
 * argument may be any Uint8Array (tarball or gzipped tarball —
 * gzip is auto-detected from the magic header).
 *
 * The entry is matched by the path `tar.extract({ strip: 1 })` writes it to,
 * not by the literal `package/package.json`: the sidecar drops any first
 * segment and skips `.` and empty ones, so the Hub validates the file the
 * sidecar loads. node-tar rewrites a few paths further, such as a drive
 * letter, so the sidecar also compares the file it unpacked with this one.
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
  const extracted = await extractTarballPackageJSONBytes(bytes, opts);
  if (extracted.kind !== "ok") {
    return extracted;
  }

  let raw: unknown;
  try {
    raw = JSON.parse(utf8Decoder.decode(extracted.bytes));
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
