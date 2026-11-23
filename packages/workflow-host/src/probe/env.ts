import { type } from "arktype";

import { hexDecode, hexEncode } from "@intx/types/hex";

const IPC_HMAC_KEY_BYTES = 32;

// Env keys the host sets on the child's fresh spawn env. The child reads
// exactly these; the spawner adds only what its process needs to run, and
// nothing else crosses the airlock.
const PROBE_CHANNEL_ID_ENV = "PROBE_IPC_CHANNEL_ID";
const PROBE_HMAC_KEY_ENV = "PROBE_IPC_HMAC_KEY";
const PROBE_CLOSURE_REF_ENV = "PROBE_CLOSURE_REF";

export function buildProbeChildEnv(args: {
  closureRef: string;
  channelId: string;
  hmacKey: Uint8Array;
}): Record<string, string> {
  // A fresh, minimal env: exactly the IPC anchors and the closure
  // reference. No ambient env is spread in, so no sidecar secret or ambient
  // input crosses the airlock.
  return {
    [PROBE_CHANNEL_ID_ENV]: args.channelId,
    [PROBE_HMAC_KEY_ENV]: hexEncode(args.hmacKey),
    [PROBE_CLOSURE_REF_ENV]: args.closureRef,
  };
}

interface ProbeChildEnv {
  readonly channelId: string;
  readonly hmacKey: Uint8Array;
  readonly closureRef: string;
}

const NonEmptyString = type("string > 0");

export function parseProbeChildEnv(
  rawEnv: Readonly<Record<string, string | undefined>>,
): ProbeChildEnv {
  const channelId = requireEnv(rawEnv, PROBE_CHANNEL_ID_ENV);
  const closureRef = requireEnv(rawEnv, PROBE_CLOSURE_REF_ENV);
  const hmacKeyHex = requireEnv(rawEnv, PROBE_HMAC_KEY_ENV);
  const hmacKey = hexDecode(hmacKeyHex);
  if (hmacKey.length !== IPC_HMAC_KEY_BYTES) {
    throw new Error(
      `workflow probe child env: ${PROBE_HMAC_KEY_ENV} must decode to ${String(IPC_HMAC_KEY_BYTES)} bytes, got ${String(hmacKey.length)}`,
    );
  }
  return { channelId, hmacKey, closureRef };
}

function requireEnv(
  rawEnv: Readonly<Record<string, string | undefined>>,
  key: string,
): string {
  const value = NonEmptyString(rawEnv[key]);
  if (value instanceof type.errors) {
    throw new Error(
      `workflow probe child env: required key ${key} is unset or empty`,
    );
  }
  return value;
}
