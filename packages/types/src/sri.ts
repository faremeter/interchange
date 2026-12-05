// Subresource Integrity (SRI) digest formatting using Web Crypto.

import { base64Encode } from "./base64";

export async function sha512Integrity(bytes: Uint8Array): Promise<string> {
  // Copy into a `Uint8Array<ArrayBuffer>` so `BufferSource` accepts views
  // backed by `SharedArrayBuffer` under TypeScript 5.9.
  const digest = new Uint8Array(
    await crypto.subtle.digest("SHA-512", new Uint8Array(bytes)),
  );
  return `sha512-${base64Encode(digest)}`;
}
