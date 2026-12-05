import { describe, expect, test } from "bun:test";

import { extractTarballPackageJSON } from "./package-json-extract";

function writeAscii(
  target: Uint8Array,
  offset: number,
  text: string,
  maxLen: number,
): void {
  const bytes = new TextEncoder().encode(text);
  target.set(bytes.subarray(0, maxLen), offset);
}

function buildTarEntry(
  name: string,
  content: Uint8Array,
  typeflag = "0",
  linkname?: string,
): Uint8Array {
  const header = new Uint8Array(512);
  writeAscii(header, 0, name, 100);
  writeAscii(header, 100, "0000644\0", 8);
  writeAscii(header, 108, "0000000\0", 8);
  writeAscii(header, 116, "0000000\0", 8);
  writeAscii(
    header,
    124,
    `${content.length.toString(8).padStart(11, "0")}\0`,
    12,
  );
  writeAscii(header, 136, "00000000000\0", 12);
  header.fill(0x20, 148, 156);
  header[156] = typeflag.charCodeAt(0);
  if (linkname !== undefined) writeAscii(header, 157, linkname, 100);
  writeAscii(header, 257, "ustar\0", 6);
  writeAscii(header, 263, "00", 2);

  let sum = 0;
  for (const byte of header) sum += byte;
  writeAscii(header, 148, `${sum.toString(8).padStart(6, "0")}\0 `, 8);

  const paddedLen = Math.ceil(content.length / 512) * 512;
  const out = new Uint8Array(512 + paddedLen);
  out.set(header, 0);
  out.set(content, 512);
  return out;
}

function buildPaxRecord(key: string, value: string): Uint8Array {
  const body = ` ${key}=${value}\n`;
  const bodyBytes = new TextEncoder().encode(body).length;
  let len = bodyBytes + 1;
  while (String(len).length + bodyBytes !== len) {
    len = String(len).length + bodyBytes;
  }
  return new TextEncoder().encode(`${String(len)}${body}`);
}

function buildTar(entries: readonly Uint8Array[]): Uint8Array {
  const total = entries.reduce((sum, e) => sum + e.length, 0) + 1024;
  const out = new Uint8Array(total);
  let offset = 0;
  for (const entry of entries) {
    out.set(entry, offset);
    offset += entry.length;
  }
  return out;
}

async function gzip(bytes: Uint8Array): Promise<Uint8Array> {
  const stream = new Blob([new Uint8Array(bytes)])
    .stream()
    .pipeThrough(new CompressionStream("gzip"));
  return new Uint8Array(await new Response(stream).arrayBuffer());
}

describe("extractTarballPackageJSON", () => {
  test("extracts package.json from an uncompressed tar archive", async () => {
    const pkg = new TextEncoder().encode(
      JSON.stringify({ name: "plain-tar", version: "1.2.3" }),
    );
    const tar = buildTar([buildTarEntry("package/package.json", pkg)]);

    const outcome = await extractTarballPackageJSON(tar);
    expect(outcome.kind).toBe("ok");
    if (outcome.kind === "ok") {
      expect(outcome.parsed).toEqual({ name: "plain-tar", version: "1.2.3" });
    }
  });

  test("extracts package.json from a gzipped tar archive", async () => {
    const pkg = new TextEncoder().encode(
      JSON.stringify({ name: "gzip-tar", version: "2.0.0" }),
    );
    const tgz = await gzip(
      buildTar([
        buildTarEntry("pkg/README.md", new TextEncoder().encode("hi")),
        buildTarEntry("pkg/package.json", pkg),
      ]),
    );

    const outcome = await extractTarballPackageJSON(tgz);
    expect(outcome.kind).toBe("ok");
    if (outcome.kind === "ok") {
      expect(outcome.parsed).toEqual({ name: "gzip-tar", version: "2.0.0" });
    }
  });

  test("handles PAX extended path headers", async () => {
    const longDir = "p".repeat(120);
    const pkg = new TextEncoder().encode(
      JSON.stringify({ name: "pax-pkg", version: "1.0.0" }),
    );
    const tar = buildTar([
      buildTarEntry(
        "PaxHeader",
        buildPaxRecord("path", `${longDir}/package.json`),
        "x",
      ),
      buildTarEntry("truncated/package.json", pkg),
    ]);

    const outcome = await extractTarballPackageJSON(tar);
    expect(outcome.kind).toBe("ok");
    if (outcome.kind === "ok") {
      expect(outcome.parsed).toEqual({ name: "pax-pkg", version: "1.0.0" });
    }
  });

  test("handles GNU LongName headers", async () => {
    const longDir = "g".repeat(120);
    const pkg = new TextEncoder().encode(
      JSON.stringify({ name: "gnu-pkg", version: "1.0.0" }),
    );
    const tar = buildTar([
      buildTarEntry(
        "././@LongLink",
        new TextEncoder().encode(`${longDir}/package.json\0`),
        "L",
      ),
      buildTarEntry("short/name", pkg),
    ]);

    const outcome = await extractTarballPackageJSON(tar);
    expect(outcome.kind).toBe("ok");
    if (outcome.kind === "ok") {
      expect(outcome.parsed).toEqual({ name: "gnu-pkg", version: "1.0.0" });
    }
  });

  test("does not read offset 345 as a prefix on old GNU tar headers", async () => {
    const pkg = new TextEncoder().encode(
      JSON.stringify({ name: "gnu-magic", version: "1.0.0" }),
    );
    const header = new Uint8Array(512);
    writeAscii(header, 0, "package/package.json", 100);
    writeAscii(header, 100, "0000644\0", 8);
    writeAscii(header, 108, "0000000\0", 8);
    writeAscii(header, 116, "0000000\0", 8);
    writeAscii(
      header,
      124,
      `${pkg.length.toString(8).padStart(11, "0")}\0`,
      12,
    );
    writeAscii(header, 136, "00000000000\0", 12);
    header.fill(0x20, 148, 156);
    header[156] = "0".charCodeAt(0);
    // Old GNU tar magic `"ustar  \0"` with non-zero atime at offset 345.
    writeAscii(header, 257, "ustar  \0", 8);
    writeAscii(header, 345, "14700000000\0", 12);
    let sum = 0;
    for (const byte of header) sum += byte;
    writeAscii(header, 148, `${sum.toString(8).padStart(6, "0")}\0 `, 8);

    const entry = new Uint8Array(512 + Math.ceil(pkg.length / 512) * 512);
    entry.set(header, 0);
    entry.set(pkg, 512);

    const outcome = await extractTarballPackageJSON(buildTar([entry]));
    expect(outcome.kind).toBe("ok");
    if (outcome.kind === "ok") {
      expect(outcome.parsed).toEqual({ name: "gnu-magic", version: "1.0.0" });
    }
  });

  test("detects multiple top-level package.json entries", async () => {
    const pkg1 = new TextEncoder().encode(
      JSON.stringify({ name: "a", version: "1.0.0" }),
    );
    const pkg2 = new TextEncoder().encode(
      JSON.stringify({ name: "b", version: "1.0.0" }),
    );
    const tar = buildTar([
      buildTarEntry("first/package.json", pkg1),
      buildTarEntry("second/package.json", pkg2),
    ]);

    const outcome = await extractTarballPackageJSON(tar);
    expect(outcome).toEqual({
      kind: "multiple-entries",
      paths: ["first/package.json", "second/package.json"],
    });
  });

  test("returns missing-entry when no top-level package.json is present", async () => {
    const tar = buildTar([
      buildTarEntry(
        "package/nested/package.json",
        new TextEncoder().encode(
          JSON.stringify({ name: "n", version: "1.0.0" }),
        ),
      ),
    ]);

    expect(await extractTarballPackageJSON(tar)).toEqual({
      kind: "missing-entry",
    });
  });

  test("returns parse-error on corrupt tar bytes and corrupt gzip bytes", async () => {
    const garbage = new Uint8Array(512).fill(0x41);
    const tarOutcome = await extractTarballPackageJSON(garbage);
    expect(tarOutcome.kind).toBe("parse-error");

    const badGzip = new Uint8Array([0x1f, 0x8b, 0x08, 0x00, 0xff, 0xff]);
    const gzipOutcome = await extractTarballPackageJSON(badGzip);
    expect(gzipOutcome.kind).toBe("parse-error");
  });

  test("returns json-error and shape-invalid for malformed package.json", async () => {
    const badJson = buildTar([
      buildTarEntry("package/package.json", new TextEncoder().encode("{bad")),
    ]);
    expect((await extractTarballPackageJSON(badJson)).kind).toBe("json-error");

    const badShape = buildTar([
      buildTarEntry(
        "package/package.json",
        new TextEncoder().encode(JSON.stringify({ version: "1.0.0" })),
      ),
    ]);
    expect((await extractTarballPackageJSON(badShape)).kind).toBe(
      "shape-invalid",
    );
  });

  test("continues past a single zero block and detects trailing package.json", async () => {
    const pkg1 = new TextEncoder().encode(
      JSON.stringify({ name: "benign", version: "1.0.0" }),
    );
    const pkg2 = new TextEncoder().encode(
      JSON.stringify({ name: "smuggled", version: "1.0.0" }),
    );
    const singleZeroBlock = new Uint8Array(512);
    const tar = buildTar([
      buildTarEntry("package/package.json", pkg1),
      singleZeroBlock,
      buildTarEntry("package/package.json", pkg2),
    ]);

    expect(await extractTarballPackageJSON(tar)).toEqual({
      kind: "multiple-entries",
      paths: ["package/package.json", "package/package.json"],
    });
  });

  test("ignores path in global PAX ('g') headers like node-tar", async () => {
    const pkg = new TextEncoder().encode(
      JSON.stringify({ name: "global-pax", version: "1.0.0" }),
    );
    const tar = buildTar([
      buildTarEntry(
        "GlobalPaxHeader",
        buildPaxRecord("path", "decoy/other.txt"),
        "g",
      ),
      buildTarEntry("package/package.json", pkg),
    ]);

    const outcome = await extractTarballPackageJSON(tar);
    expect(outcome.kind).toBe("ok");
    if (outcome.kind === "ok") {
      expect(outcome.parsed).toEqual({ name: "global-pax", version: "1.0.0" });
    }
  });

  test("handles Solaris 'X', OldGnuLongPath 'N', and preserves pending path across GNU LongLink 'K'", async () => {
    const pkg1 = new TextEncoder().encode(
      JSON.stringify({ name: "solaris-x", version: "1.0.0" }),
    );
    const tarX = buildTar([
      buildTarEntry(
        "SolarisPax",
        buildPaxRecord("path", "pkg/package.json"),
        "X",
      ),
      buildTarEntry("short/name", pkg1),
    ]);
    const outX = await extractTarballPackageJSON(tarX);
    expect(outX.kind).toBe("ok");

    const pkg2 = new TextEncoder().encode(
      JSON.stringify({ name: "old-gnu-n", version: "1.0.0" }),
    );
    const tarN = buildTar([
      buildTarEntry(
        "OldLong",
        new TextEncoder().encode("pkg/package.json\0"),
        "N",
      ),
      buildTarEntry("short/name", pkg2),
    ]);
    const outN = await extractTarballPackageJSON(tarN);
    expect(outN.kind).toBe("ok");
    if (outN.kind === "ok") {
      expect(outN.parsed).toEqual({ name: "old-gnu-n", version: "1.0.0" });
    }

    // GNU LongLink ('K') applies to a symlink entry without clobbering its
    // pending 'L' path override. The entry keeps the truncated linkname GNU
    // tar writes, which node-tar requires.
    const tarLK = buildTar([
      buildTarEntry(
        "././@LongLink",
        new TextEncoder().encode("pkg/bin/cli\0"),
        "L",
      ),
      buildTarEntry(
        "././@LongLink",
        new TextEncoder().encode("target/link/path\0"),
        "K",
      ),
      buildTarEntry("short/link", new Uint8Array(0), "2", "target/link"),
      buildTarEntry("pkg/package.json", pkg2),
    ]);
    const outLK = await extractTarballPackageJSON(tarLK);
    expect(outLK.kind).toBe("ok");
    if (outLK.kind === "ok") {
      expect(outLK.parsed).toEqual({ name: "old-gnu-n", version: "1.0.0" });
    }
  });

  test("applies PAX 'x' and GNU 'L' path overrides in stream order (last wins)", async () => {
    const pkg = new TextEncoder().encode(
      JSON.stringify({ name: "order-test", version: "1.0.0" }),
    );
    // 'x' sets a non-package path, then 'L' overrides it to package/package.json.
    const xThenL = buildTar([
      buildTarEntry(
        "PaxHeader",
        buildPaxRecord("path", "package/decoy.txt"),
        "x",
      ),
      buildTarEntry(
        "././@LongLink",
        new TextEncoder().encode("package/package.json\0"),
        "L",
      ),
      buildTarEntry("short/name", pkg),
    ]);
    const out1 = await extractTarballPackageJSON(xThenL);
    expect(out1.kind).toBe("ok");

    // 'L' sets a non-package path, then 'x' overrides it to package/package.json.
    const lThenX = buildTar([
      buildTarEntry(
        "././@LongLink",
        new TextEncoder().encode("package/decoy.txt\0"),
        "L",
      ),
      buildTarEntry(
        "PaxHeader",
        buildPaxRecord("path", "package/package.json"),
        "x",
      ),
      buildTarEntry("short/name", pkg),
    ]);
    const out2 = await extractTarballPackageJSON(lThenX);
    expect(out2.kind).toBe("ok");
  });

  test("zeroes directory entry sizes so a directory header cannot skip a following package.json", async () => {
    const pkg = new TextEncoder().encode(
      JSON.stringify({ name: "after-dir", version: "1.0.0" }),
    );
    // Craft a directory header ('5') claiming size=1024 with NO body bytes
    // following it, directly followed by package/package.json.
    const dirHeader = new Uint8Array(512);
    writeAscii(dirHeader, 0, "package/", 100);
    writeAscii(dirHeader, 100, "0000755\0", 8);
    writeAscii(dirHeader, 108, "0000000\0", 8);
    writeAscii(dirHeader, 116, "0000000\0", 8);
    writeAscii(dirHeader, 124, `${(1024).toString(8).padStart(11, "0")}\0`, 12);
    writeAscii(dirHeader, 136, "00000000000\0", 12);
    dirHeader.fill(0x20, 148, 156);
    dirHeader[156] = "5".charCodeAt(0);
    writeAscii(dirHeader, 257, "ustar\0", 6);
    writeAscii(dirHeader, 263, "00", 2);
    let sum = 0;
    for (const byte of dirHeader) sum += byte;
    writeAscii(dirHeader, 148, `${sum.toString(8).padStart(6, "0")}\0 `, 8);

    const tar = buildTar([
      dirHeader,
      buildTarEntry("package/package.json", pkg),
    ]);
    const outcome = await extractTarballPackageJSON(tar);
    expect(outcome.kind).toBe("ok");
    if (outcome.kind === "ok") {
      expect(outcome.parsed).toEqual({ name: "after-dir", version: "1.0.0" });
    }
  });

  test("rejects non-regular typeflag entries named <seg>/package.json", async () => {
    const pkg = new TextEncoder().encode(
      JSON.stringify({ name: "symlink-pkg", version: "1.0.0" }),
    );
    const symlinkTar = buildTar([
      buildTarEntry("package/package.json", pkg, "2"),
    ]);
    expect((await extractTarballPackageJSON(symlinkTar)).kind).toBe(
      "parse-error",
    );

    const hardlinkTar = buildTar([
      buildTarEntry("package/package.json", pkg, "1"),
    ]);
    expect((await extractTarballPackageJSON(hardlinkTar)).kind).toBe(
      "parse-error",
    );
  });

  test("rejects malformed PAX record lengths, sizes, and missing newlines", async () => {
    const pkg = new TextEncoder().encode(
      JSON.stringify({ name: "bad-pax", version: "1.0.0" }),
    );
    const missingNewline = buildTar([
      buildTarEntry(
        "PaxHeader",
        new TextEncoder().encode("25 path=package/package.j"),
        "x",
      ),
      buildTarEntry("package/package.json", pkg),
    ]);
    expect((await extractTarballPackageJSON(missingNewline)).kind).toBe(
      "parse-error",
    );

    const nonDigitLen = buildTar([
      buildTarEntry(
        "PaxHeader",
        new TextEncoder().encode("28x path=package/package.json\n"),
        "x",
      ),
      buildTarEntry("package/package.json", pkg),
    ]);
    expect((await extractTarballPackageJSON(nonDigitLen)).kind).toBe(
      "parse-error",
    );

    const nonDigitSize = buildTar([
      buildTarEntry("PaxHeader", buildPaxRecord("size", "10abc"), "x"),
      buildTarEntry("package/package.json", pkg),
    ]);
    expect((await extractTarballPackageJSON(nonDigitSize)).kind).toBe(
      "parse-error",
    );
  });

  test("rejects invalid headers that node-tar rejects without consuming body bytes", async () => {
    const pkg = new TextEncoder().encode(
      JSON.stringify({ name: "decoy-after", version: "1.0.0" }),
    );
    const makeHeader = (opts: {
      name: string;
      typeflag: string;
      size: number;
      linkname?: string;
    }): Uint8Array => {
      const h = new Uint8Array(512);
      writeAscii(h, 0, opts.name, 100);
      writeAscii(h, 100, "0000644\0", 8);
      writeAscii(h, 108, "0000000\0", 8);
      writeAscii(h, 116, "0000000\0", 8);
      writeAscii(h, 124, `${opts.size.toString(8).padStart(11, "0")}\0`, 12);
      writeAscii(h, 136, "00000000000\0", 12);
      h.fill(0x20, 148, 156);
      h[156] = opts.typeflag.charCodeAt(0);
      if (opts.linkname !== undefined) {
        writeAscii(h, 157, opts.linkname, 100);
      }
      writeAscii(h, 257, "ustar\0", 6);
      writeAscii(h, 263, "00", 2);
      let sum = 0;
      for (const byte of h) sum += byte;
      writeAscii(h, 148, `${sum.toString(8).padStart(6, "0")}\0 `, 8);
      return h;
    };

    const emptyPath = buildTar([
      makeHeader({ name: "", typeflag: "0", size: 1024 }),
      buildTarEntry("package/package.json", pkg),
    ]);
    expect((await extractTarballPackageJSON(emptyPath)).kind).toBe(
      "parse-error",
    );

    const symlinkMissingLinkpath = buildTar([
      makeHeader({ name: "package/link", typeflag: "2", size: 1024 }),
      buildTarEntry("package/package.json", pkg),
    ]);
    expect((await extractTarballPackageJSON(symlinkMissingLinkpath)).kind).toBe(
      "parse-error",
    );

    const regularWithLinkname = buildTar([
      makeHeader({
        name: "package/file.txt",
        typeflag: "0",
        size: 1024,
        linkname: "unexpected",
      }),
      buildTarEntry("package/package.json", pkg),
    ]);
    expect((await extractTarballPackageJSON(regularWithLinkname)).kind).toBe(
      "parse-error",
    );
  });

  test("rejects gzip bombs exceeding maxDecompressedBytes", async () => {
    const bigPayload = new Uint8Array(256 * 1024);
    const tgz = await gzip(
      buildTar([
        buildTarEntry("package/blob.bin", bigPayload),
        buildTarEntry(
          "package/package.json",
          new TextEncoder().encode(
            JSON.stringify({ name: "bomb", version: "1.0.0" }),
          ),
        ),
      ]),
    );
    const outcome = await extractTarballPackageJSON(tgz, {
      maxDecompressedBytes: 64 * 1024,
    });
    expect(outcome.kind).toBe("parse-error");
    if (outcome.kind === "parse-error") {
      expect(outcome.message).toMatch(/maximum decompressed size/);
    }
  });

  test("rejects non-positive or non-finite maxDecompressedBytes", async () => {
    const tar = buildTar([
      buildTarEntry(
        "package/package.json",
        new TextEncoder().encode(
          JSON.stringify({ name: "valid", version: "1.0.0" }),
        ),
      ),
    ]);
    for (const bad of [Number.NaN, 0, -1, Number.POSITIVE_INFINITY]) {
      await expect(
        extractTarballPackageJSON(tar, { maxDecompressedBytes: bad }),
      ).rejects.toThrow(/maxDecompressedBytes must be a positive finite/);
    }
  });
});
