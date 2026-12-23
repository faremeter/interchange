import { hexEncode } from "@intx/types";

export function randomSidecarId(): string {
  return `sc_${hexEncode(crypto.getRandomValues(new Uint8Array(16)))}`;
}

export function randomSidecarToken(): string {
  return `intx_sc_${hexEncode(crypto.getRandomValues(new Uint8Array(32)))}`;
}
