// Hex codec for byte strings, and the SHA-256 hex digest built on it.
//
// Used across the codebase for Ed25519 key and signature serialization on the
// wire and for content-addressed names. Centralizing here keeps the encoding
// stable and the error wording consistent.

export function hexEncode(bytes: Uint8Array): string {
  return Array.from(bytes)
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

export function hexDecode(hex: string): Uint8Array {
  if (hex.length % 2 !== 0) {
    throw new Error(`hexDecode: odd-length input (${hex.length} chars)`);
  }
  if (!/^[0-9a-fA-F]*$/.test(hex)) {
    throw new Error("hexDecode: input contains non-hex characters");
  }
  const bytes = new Uint8Array(hex.length / 2);
  for (let i = 0; i < bytes.length; i++) {
    bytes[i] = parseInt(hex.substring(i * 2, i * 2 + 2), 16);
  }
  return bytes;
}

/** The lowercase hex SHA-256 digest of `bytes`: 64 characters. */
export async function sha256Hex(bytes: Uint8Array): Promise<string> {
  const digest = await crypto.subtle.digest(
    "SHA-256",
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- Web Crypto's BufferSource type rejects Uint8Array<ArrayBufferLike> under TS 5.9 (microsoft/TypeScript#62240); the digest only reads the bytes
    bytes as Uint8Array<ArrayBuffer>,
  );
  return hexEncode(new Uint8Array(digest));
}
