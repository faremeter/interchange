// Differential check: whenever the Hub's tarball reader accepts an archive,
// the sidecar's `tar.extract({ strip: 1 })` must end up with the same
// package.json, and the sidecar's tarball cache must reject crafted archives
// before publishing an extracted directory.
import { mkdtemp, readFile, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import ssri from "ssri";
import * as tar from "tar";

import { createTarballCache } from "./cache";
import { extractTarballPackageJSON } from "./package-json-extract";

const enc = new TextEncoder();
let scratchRoot = "";

interface HeaderSpec {
  name: string;
  size: number;
  typeflag?: string;
  linkname?: string;
  prefix?: string;
  // node-tar's layout: atime and ctime in the prefix field's last 24 bytes.
  times?: boolean;
  checksum?: "unsigned" | "signed" | "eight-digits";
}

function put(h: Uint8Array, off: number, text: string, max: number): void {
  h.set(enc.encode(text).subarray(0, max), off);
}

function header(spec: HeaderSpec): Uint8Array {
  const h = new Uint8Array(512);
  put(h, 0, spec.name, 100);
  put(h, 100, "0000644\0", 8);
  put(h, 108, "0000000\0", 8);
  put(h, 116, "0000000\0", 8);
  put(h, 124, `${spec.size.toString(8).padStart(11, "0")}\0`, 12);
  put(h, 136, "00000000000\0", 12);
  h[156] = (spec.typeflag ?? "0").charCodeAt(0);
  if (spec.linkname !== undefined) put(h, 157, spec.linkname, 100);
  put(h, 257, "ustar\0", 6);
  put(h, 263, "00", 2);
  if (spec.prefix !== undefined) put(h, 345, spec.prefix, 155);
  if (spec.times === true) {
    put(h, 476, "14700000000\0", 12);
    put(h, 488, "14700000000\0", 12);
  }
  h.fill(0x20, 148, 156);
  let unsigned = 0;
  let signed = 0;
  for (const b of h) {
    unsigned += b;
    signed += b > 127 ? b - 256 : b;
  }
  const mode = spec.checksum ?? "unsigned";
  if (mode === "eight-digits") {
    put(h, 148, unsigned.toString(8).padStart(8, "0"), 8);
  } else {
    const sum = mode === "signed" ? signed : unsigned;
    put(h, 148, `${sum.toString(8).padStart(6, "0")}\0 `, 8);
  }
  return h;
}

function concat(parts: readonly Uint8Array[]): Uint8Array {
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
  let off = 0;
  for (const p of parts) {
    out.set(p, off);
    off += p.length;
  }
  return out;
}

function body(content: Uint8Array): Uint8Array {
  const out = new Uint8Array(Math.ceil(content.length / 512) * 512);
  out.set(content);
  return out;
}

function file(
  name: string,
  content: Uint8Array,
  extra?: Partial<HeaderSpec>,
): Uint8Array {
  return concat([
    header({ name, size: content.length, ...extra }),
    body(content),
  ]);
}

function paxRecord(key: string, value: string): string {
  const tail = ` ${key}=${value}\n`;
  const tailLen = enc.encode(tail).length;
  let len = tailLen + 1;
  while (String(len).length + tailLen !== len) {
    len = String(len).length + tailLen;
  }
  return `${String(len)}${tail}`;
}

// A PAX record with a correct length prefix around any bytes.
function rawPaxRecord(tail: Uint8Array): Uint8Array {
  let len = tail.length + 1;
  while (String(len).length + tail.length !== len) {
    len = String(len).length + tail.length;
  }
  return concat([enc.encode(String(len)), tail]);
}

function meta(typeflag: string, payload: Uint8Array): Uint8Array {
  return concat([
    header({ name: "././@meta", size: payload.length, typeflag }),
    body(payload),
  ]);
}

function archive(parts: readonly Uint8Array[]): Uint8Array {
  return concat([...parts, new Uint8Array(1024)]);
}

const A = enc.encode(JSON.stringify({ name: "seen-by-hub", version: "1.0.0" }));
const B = enc.encode(
  JSON.stringify({ name: "loaded-by-sidecar", version: "6.6.6" }),
);
const first = file("package/package.json", A);
const hidden = file("package/package.json", B);

async function hubView(bytes: Uint8Array): Promise<string | null> {
  const out = await extractTarballPackageJSON(bytes);
  return out.kind === "ok" ? out.parsed.name : null;
}

let n = 0;
async function sidecarView(bytes: Uint8Array): Promise<string | null> {
  n += 1;
  const dir = await mkdtemp(path.join(scratchRoot, `x${String(n)}-`));
  await new Promise<void>((resolve, reject) => {
    const stream = tar.extract({ cwd: dir, strip: 1 });
    stream.on("error", reject);
    stream.on("close", resolve);
    stream.end(Buffer.from(bytes));
  });
  try {
    const raw: unknown = JSON.parse(
      await readFile(path.join(dir, "package.json"), "utf8"),
    );
    return typeof raw === "object" && raw !== null && "name" in raw
      ? String(raw.name)
      : null;
  } catch {
    return null;
  }
}

async function expectAgreement(bytes: Uint8Array): Promise<void> {
  const hub = await hubView(bytes);
  if (hub === null) return;
  expect(await sidecarView(bytes)).toBe(hub);
}

beforeAll(async () => {
  scratchRoot = await mkdtemp(path.join(os.tmpdir(), "tar-diff-"));
});
afterAll(async () => {
  if (scratchRoot !== "") {
    await rm(scratchRoot, { recursive: true, force: true });
  }
});

describe("hub tarball reader agrees with node-tar extract (strip:1)", () => {
  test("plain archive", async () => {
    await expectAgreement(archive([first]));
  });

  test("unnormalized package.json paths shadowing top-level package.json", async () => {
    for (const shadowPath of [
      "package/./package.json",
      "package//package.json",
      "package/package.json/.",
      "/package.json",
      "./package.json",
      "../package.json",
    ]) {
      const bytes = archive([first, file(shadowPath, B)]);
      expect((await extractTarballPackageJSON(bytes)).kind).toBe(
        "multiple-entries",
      );
      await expectAgreement(bytes);
    }

    // A symlink at an unnormalized top-level package.json path is rejected.
    const symlinkShadow = archive([
      first,
      header({
        name: "package/./package.json",
        size: 0,
        typeflag: "2",
        linkname: "other.json",
      }),
    ]);
    expect((await extractTarballPackageJSON(symlinkShadow)).kind).toBe(
      "parse-error",
    );
  });

  test("header whose checksum matches only the signed sum", async () => {
    const wrapper = header({
      name: "package/wé",
      size: hidden.length,
      checksum: "signed",
    });
    await expectAgreement(archive([first, wrapper, hidden]));
  });

  test("eight-digit checksum field with no terminator", async () => {
    const wrapper = header({
      name: "package/w",
      size: hidden.length,
      checksum: "eight-digits",
    });
    await expectAgreement(archive([first, wrapper, hidden]));
  });

  test("PAX empty linkpath on a file whose ustar linkpath is set", async () => {
    const pax = meta("x", enc.encode(paxRecord("linkpath", "")));
    const wrapper = header({
      name: "package/w",
      size: hidden.length,
      linkname: "zz",
    });
    await expectAgreement(archive([first, pax, wrapper, hidden]));
  });

  test("symlink with a PAX-only linkpath and a body", async () => {
    const pax = meta("x", enc.encode(paxRecord("linkpath", "target")));
    const wrapper = header({
      name: "package/w",
      size: hidden.length,
      typeflag: "2",
    });
    await expectAgreement(archive([first, pax, wrapper, hidden]));
  });

  test("PAX path value containing a newline", async () => {
    const pax = meta("x", enc.encode(paxRecord("path", "package/x\ny")));
    await expectAgreement(
      archive([first, pax, file("package/package.json", B)]),
    );
  });

  test("GNU long name with a NUL followed by a newline", async () => {
    const l = meta("L", enc.encode("x\0\npackage/package.json"));
    await expectAgreement(archive([first, l, file("package/readme", B)]));
  });

  test("PAX size on a non-filesystem typeflag", async () => {
    const pax = meta("x", enc.encode(paxRecord("size", String(hidden.length))));
    const wrapper = header({ name: "package/acl", size: 0, typeflag: "A" });
    await expectAgreement(archive([first, pax, wrapper, hidden]));
  });

  test("PAX size on an unknown typeflag", async () => {
    const pax = meta("x", enc.encode(paxRecord("size", String(hidden.length))));
    const wrapper = header({ name: "package/z", size: 0, typeflag: "Z" });
    await expectAgreement(archive([first, pax, wrapper, hidden]));
  });

  test("global PAX size on a non-filesystem typeflag", async () => {
    const g = meta("g", enc.encode(paxRecord("size", String(hidden.length))));
    const wrapper = header({ name: "package/acl", size: 0, typeflag: "A" });
    await expectAgreement(archive([first, g, wrapper, hidden]));
  });

  test("empty name with a ustar prefix", async () => {
    const w1 = header({ name: "", prefix: "evil", size: first.length });
    const w2 = header({
      name: "package/wé",
      size: hidden.length,
      checksum: "signed",
    });
    await expectAgreement(archive([w1, first, w2, hidden]));
  });

  test("GNU long-name header carrying a ustar linkpath", async () => {
    const inner = file("package.json", B, { prefix: "q" });
    const l = concat([
      header({
        name: "././@LongLink",
        size: inner.length,
        typeflag: "L",
        linkname: "zz",
      }),
      inner,
    ]);
    await expectAgreement(archive([first, l, file("x", new Uint8Array(0))]));
  });

  test("sidecar tarball cache verifies asset tarballs on fresh unpack and cache hits, without gating public-registry unpacks", async () => {
    const cacheDir = await mkdtemp(path.join(scratchRoot, "cache-"));
    const cache = createTarballCache({
      rootDir: cacheDir,
      maxBytes: 10_000_000,
    });
    const badShadow = archive([first, file("package/./package.json", B)]);
    const integrity = ssri
      .fromData(badShadow, { algorithms: ["sha512"] })
      .toString();
    await cache.put(integrity, badShadow);

    // Asset-registry extraction rejects the crafted archive before publishing.
    await expect(
      cache.extractTarball(integrity, { verifyPackageJSON: true }),
    ).rejects.toThrow(/multiple top-level package\.json/);

    // Public-registry extraction (verifyPackageJSON omitted) unpacks through
    // node-tar without running the Hub's strict tar reader.
    const handle = await cache.extractTarball(integrity);
    handle.release();

    // Even after an unverified extraction is cached, an asset-registry extract
    // for the same integrity still verifies and refuses the crafted archive.
    await expect(
      cache.extractTarball(integrity, { verifyPackageJSON: true }),
    ).rejects.toThrow(/multiple top-level package\.json/);
  });

  test("file times node-tar keeps in the ustar prefix field", async () => {
    const timed = file("package.json", A, { prefix: "package", times: true });
    expect(await hubView(archive([timed]))).toBe("seen-by-hub");
    await expectAgreement(archive([timed]));
  });

  test("the Hub reader refuses a NUL that would reach a node-tar path", async () => {
    const symlink = (extra: Partial<HeaderSpec>) =>
      header({ name: "package/l", size: 0, typeflag: "2", ...extra });
    const cases = [
      [meta("x", enc.encode(paxRecord("path", "package/a\0b"))), hidden],
      [meta("x", enc.encode(paxRecord("linkpath", "a\0b"))), symlink({})],
      [file("package/x\0\ny", B)],
      [file("x\0\ny", B, { prefix: "package" })],
      [file("y", B, { prefix: "package\0\nq" })],
      [symlink({ linkname: "t\0\nu" })],
    ];
    for (const parts of cases) {
      const out = await extractTarballPackageJSON(archive([first, ...parts]));
      expect(out.kind).toBe("parse-error");
    }
  });

  test("the sidecar refuses a NUL path before node-tar unpacks it", async () => {
    const cache = createTarballCache({
      rootDir: await mkdtemp(path.join(scratchRoot, "cache-")),
      maxBytes: 10_000_000,
    });
    const nulPath = archive([
      first,
      meta("x", enc.encode(paxRecord("path", "package/a\0b"))),
      hidden,
    ]);
    const integrity = ssri
      .fromData(nulPath, { algorithms: ["sha512"] })
      .toString();
    await cache.put(integrity, nulPath);
    await expect(
      cache.extractTarball(integrity, { verifyPackageJSON: true }),
    ).rejects.toThrow(/strict tar validation.*NUL/);
  });

  test("the Hub reader refuses PAX records node-tar reads differently", async () => {
    // node-tar reads the body of a header it drops as headers.
    const smuggled = concat([
      meta("x", enc.encode(paxRecord("path", "package/package.json"))),
      file("zzz", B),
    ]);
    const wrapped = (pax: Uint8Array) =>
      archive([
        first,
        meta("x", pax),
        header({ name: "package/w", size: smuggled.length }),
        smuggled,
      ]);
    const invalidUtf8 = rawPaxRecord(
      concat([
        enc.encode(" path=package/x"),
        new Uint8Array([0xff]),
        enc.encode("\n"),
      ]),
    );
    const cases = [
      wrapped(enc.encode(paxRecord("path", "123"))),
      wrapped(rawPaxRecord(enc.encode(" path\n"))),
      wrapped(rawPaxRecord(enc.encode(" size\n"))),
      wrapped(enc.encode(paxRecord("typeKey", "x"))),
      archive([first, meta("x", invalidUtf8), hidden]),
      archive([first, meta("x", enc.encode("019 path=package/w\n")), hidden]),
      archive([
        meta(
          "x",
          enc.encode(
            paxRecord("linkpath", "t") + paxRecord("path", "package/l"),
          ),
        ),
        header({ name: "package/l", size: 0, typeflag: "2" }),
        first,
      ]),
      archive([
        first,
        meta("g", enc.encode(paxRecord("linkpath", "elsewhere"))),
        header({ name: "package/l", size: 0, typeflag: "2", linkname: "t" }),
      ]),
      archive([
        first,
        meta(
          "x",
          enc.encode(
            paxRecord("path", "package/a") + paxRecord("path", "package/b"),
          ),
        ),
        hidden,
      ]),
    ];
    for (const bytes of cases) {
      expect((await extractTarballPackageJSON(bytes)).kind).toBe("parse-error");
    }
  });

  // node-tar decodes a PAX header one decompressed chunk at a time, so a
  // character a chunk boundary splits makes it drop the path record and keep
  // the ustar name.
  test("the Hub reader refuses a non-ASCII PAX path its ustar name reads apart from", async () => {
    const nonAscii = (value: string) =>
      meta("x", enc.encode(paxRecord("path", value)));
    const cases = [
      archive([first, nonAscii("package/é.txt"), hidden]),
      archive([nonAscii("é/package.json"), file("package/x", A)]),
      archive([
        first,
        nonAscii("package/é/"),
        header({ name: "package/d", size: hidden.length }),
        hidden,
      ]),
      archive([first, nonAscii("package/é.txt"), file("", B)]),
      archive([
        first,
        nonAscii("package/é.txt"),
        nonAscii("package/ü.txt"),
        hidden,
      ]),
      archive([
        first,
        nonAscii("é/package.json"),
        nonAscii("package/é.txt"),
        file("package/x", B),
      ]),
    ];
    for (const bytes of cases) {
      expect((await extractTarballPackageJSON(bytes)).kind).toBe("parse-error");
    }
  });

  test("the sidecar refuses PAX values that crash node-tar before it unpacks them", async () => {
    const cache = createTarballCache({
      rootDir: await mkdtemp(path.join(scratchRoot, "cache-")),
      maxBytes: 10_000_000,
    });
    const cases = [
      [
        meta("x", enc.encode(paxRecord("path", "77"))),
        header({ name: "package/d", size: 0, typeflag: "5" }),
      ],
      [
        meta("x", enc.encode(paxRecord("path", "77"))),
        header({ name: "package/l", size: 0, typeflag: "2", linkname: "t" }),
      ],
      [meta("x", enc.encode(paxRecord("mtime", "abc"))), file("package/f", B)],
    ];
    for (const parts of cases) {
      const bytes = archive([first, ...parts]);
      const integrity = ssri
        .fromData(bytes, { algorithms: ["sha512"] })
        .toString();
      await cache.put(integrity, bytes);
      await expect(
        cache.extractTarball(integrity, { verifyPackageJSON: true }),
      ).rejects.toThrow(/strict tar validation/);
    }
  });

  test("PAX records from common tar writers", async () => {
    // macOS tar writes an xattr's raw bytes, which need not be UTF-8.
    const binaryXattr = rawPaxRecord(
      concat([
        enc.encode(" SCHILY.xattr.com.apple.provenance="),
        new Uint8Array([0x01, 0x02, 0x00, 0xff, 0x80]),
        enc.encode("\n"),
      ]),
    );
    const pax = meta(
      "x",
      concat([
        enc.encode(
          paxRecord("path", "package/package.json") +
            paxRecord("mtime", "1700000000.123456789") +
            paxRecord("uid", "501") +
            paxRecord("uname", "1000") +
            paxRecord("SCHILY.dev", "16777220") +
            paxRecord("LIBARCHIVE.creationtime", "1700000000"),
        ),
        binaryXattr,
      ]),
    );
    const bytes = archive([pax, file("package/p", A)]);
    expect(await hubView(bytes)).toBe("seen-by-hub");
    await expectAgreement(bytes);

    const nonAsciiName = archive([
      first,
      meta("x", enc.encode(paxRecord("path", "package/données.js"))),
      file("package/données.js", B),
    ]);
    expect(await hubView(nonAsciiName)).toBe("seen-by-hub");
    await expectAgreement(nonAsciiName);
  });

  test("the sidecar refuses a package.json node-tar writes from a path the Hub reads apart", async () => {
    const cache = createTarballCache({
      rootDir: await mkdtemp(path.join(scratchRoot, "cache-")),
      maxBytes: 10_000_000,
    });
    const driveLetter = file("package/C:package.json", B);
    const cases: [Uint8Array, RegExp][] = [
      [archive([first, driveLetter]), /bytes differ/],
      [archive([driveLetter]), /unexpected entry/],
    ];
    for (const [bytes, refusal] of cases) {
      const integrity = ssri
        .fromData(bytes, { algorithms: ["sha512"] })
        .toString();
      await cache.put(integrity, bytes);
      await expect(
        cache.extractTarball(integrity, { verifyPackageJSON: true }),
      ).rejects.toThrow(refusal);
    }
  });
});
