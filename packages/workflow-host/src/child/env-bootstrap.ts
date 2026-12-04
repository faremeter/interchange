// Spawn-time env parser for the workflow-process child.
//
// The supervisor's spawn path constructs a fresh env object carrying
// only the IPC trust anchors plus a tightly-scoped set of deployment
// identifiers. Each host parses its env record once at start and hands
// the validated struct to `bootWorkflowChild`. The struct shape is the
// only env-shaped surface the runtime body sees; everything else flows
// through IPC frames.
//
// The IPC trust anchors carried here are public-half values: the
// supervisor's Ed25519 PUBLIC key (`HOST_PUBKEY`) plus the shared HMAC
// key (`IPC_HMAC_KEY`) the supervisor minted at spawn time. The
// supervisor's Ed25519 PRIVATE key never appears in env per the IPC
// threat model; the child verifies but never signs control frames.

import { type } from "arktype";

import { hexDecode } from "@intx/types/hex";
import { IPC_CRYPTO } from "../ipc/crypto";

/**
 * The required spawn-time env keys, named once so the supervisor-side
 * producer (`buildChildSpawnEnv`) and this child-side parser share a
 * single required-key contract. The producer types its output against this
 * list (`Record<RequiredSpawnEnvKey, string>`), so omitting a listed key is
 * a compile error. That this list stays in step with the validator shape
 * below -- a hand-maintained arktype object -- is covered by the recycle
 * env-contract regression test, which drives the real producer through
 * this parser.
 */
export const REQUIRED_SPAWN_ENV_KEYS = [
  "IPC_CHANNEL_ID",
  "IPC_HMAC_KEY",
  "HOST_PUBKEY",
  "DEPLOYMENT_ID",
  "DEFINITION_HASH",
  "MAILBOX_ADDRESS",
] as const;
export type RequiredSpawnEnvKey = (typeof REQUIRED_SPAWN_ENV_KEYS)[number];

/**
 * Required env keys carried by the supervisor at spawn time. The
 * validator surface is intentionally narrow: every key documented at
 * the supervisor's `spawn(opts)` method is represented here, and
 * anything the supervisor did not place in the env causes a targeted
 * failure rather than a silent fallback.
 */
const SpawnTimeEnvShape = type({
  IPC_CHANNEL_ID: "string > 0",
  IPC_HMAC_KEY: "string > 0",
  HOST_PUBKEY: "string > 0",
  DEPLOYMENT_ID: "string > 0",
  DEFINITION_HASH: "string > 0",
  MAILBOX_ADDRESS: "string > 0",
  // The host's reference to the materialized workflow-definition closure the
  // deployment evaluates. Source-ref is the only deploy lineage, so the child
  // always evaluates a pinned code closure to a LIVE definition and re-verifies
  // it by project-then-hash; there is nothing to evaluate without it, so it is
  // required. The sidecar mints it when it applies the frozen closure and
  // threads it here; it never travels on the hub deploy frame.
  CLOSURE_REF: "string > 0",
}).onUndeclaredKey("ignore");

/**
 * The parsed spawn-time env. The hex-encoded trust anchors decode to their raw
 * byte representations so the IPC channel constructors can consume them without
 * re-validating the hex shape. Source-ref is the only deploy lineage, so every
 * child evaluates the pinned code closure `closureRef` names; the field is
 * always present.
 */
export interface SpawnTimeEnv {
  /** Channel identifier minted by the supervisor for this spawn. */
  channelId: string;
  /** 32-byte shared HMAC key for the event channel. */
  hmacKey: Uint8Array;
  /** Supervisor's 32-byte Ed25519 public key for control-frame verification. */
  hostPublicKey: Uint8Array;
  /** Anchor run id the supervisor manages. */
  anchorRunId: string;
  /**
   * Content hash of the deployed `WorkflowDefinition`. This is the
   * hub-approved wire hash the deploy frame carried
   * (`AgentDeployWorkflow.approvedWireHash`), not a sidecar recompute -- the
   * hub is the authority, so the child re-verifies its own recompute against
   * this value.
   */
  definitionHash: string;
  /** Mail address the deployment registered on the bus. */
  mailboxAddress: string;
  /**
   * The host's reference to the materialized workflow-definition closure the
   * child evaluates to a live definition and re-verifies by project-then-hash.
   * Only the host's materializer and closure opener read it; on Node it is the
   * closure's package directory. Source-ref is the only deploy lineage, so it
   * is always present.
   */
  closureRef: string;
}

/**
 * Parse and validate `process.env`-shaped input into the typed
 * `SpawnTimeEnv` struct. Any missing key, malformed hex, or off-size
 * byte payload throws so the binary aborts before opening IPC.
 *
 * The validator runs at the boundary; downstream consumers trust the
 * parsed struct without re-checking.
 */
export function parseSpawnTimeEnv(
  rawEnv: Record<string, string | undefined>,
): SpawnTimeEnv {
  const present: Record<string, string> = {};
  for (const [key, value] of Object.entries(rawEnv)) {
    if (value !== undefined) present[key] = value;
  }
  const validated = SpawnTimeEnvShape(present);
  if (validated instanceof type.errors) {
    throw new Error(
      `workflow-child spawn-time env failed validation: ${validated.summary}`,
    );
  }
  const hmacKey = hexDecode(validated.IPC_HMAC_KEY);
  if (hmacKey.length !== IPC_CRYPTO.HMAC_KEY_BYTES) {
    throw new Error(
      `workflow-child IPC_HMAC_KEY must decode to ${String(IPC_CRYPTO.HMAC_KEY_BYTES)} bytes; got ${String(hmacKey.length)}`,
    );
  }
  const hostPublicKey = hexDecode(validated.HOST_PUBKEY);
  if (hostPublicKey.length !== IPC_CRYPTO.ED25519_KEY_BYTES) {
    throw new Error(
      `workflow-child HOST_PUBKEY must decode to ${String(IPC_CRYPTO.ED25519_KEY_BYTES)} bytes; got ${String(hostPublicKey.length)}`,
    );
  }
  // The channelId is supervisor-minted and the receiver compares it
  // byte-for-byte against incoming frames. Hex-decoding here would
  // surface a malformed value but the IPC primitives expect the
  // hex-encoded string form, so we only verify the encoded length
  // matches the documented channelId byte width.
  const expectedChannelIdHex = IPC_CRYPTO.CHANNEL_ID_BYTES * 2;
  if (validated.IPC_CHANNEL_ID.length !== expectedChannelIdHex) {
    throw new Error(
      `workflow-child IPC_CHANNEL_ID must be ${String(expectedChannelIdHex)} hex chars; got ${String(validated.IPC_CHANNEL_ID.length)}`,
    );
  }
  return {
    channelId: validated.IPC_CHANNEL_ID,
    hmacKey,
    hostPublicKey,
    anchorRunId: validated.DEPLOYMENT_ID,
    definitionHash: validated.DEFINITION_HASH,
    mailboxAddress: validated.MAILBOX_ADDRESS,
    closureRef: validated.CLOSURE_REF,
  };
}

const SubstrateConfigValue = type("string > 0");

/**
 * Read the substrate-config keys `keys` names from `rawEnv`. A key that is
 * unset or empty throws, and keys not listed are left out, so the substrate
 * factory never sees the spawn-time IPC keys or unrelated env.
 */
export function readSubstrateConfig(
  rawEnv: Readonly<Record<string, string | undefined>>,
  keys: readonly string[],
): Readonly<Record<string, string>> {
  const out: Record<string, string> = {};
  for (const key of keys) {
    const value = rawEnv[key];
    if (value === undefined) {
      throw new Error(
        `workflow-child substrate-config env: required key ${key} is unset`,
      );
    }
    const validated = SubstrateConfigValue(value);
    if (validated instanceof type.errors) {
      throw new Error(
        `workflow-child substrate-config env: ${key} failed validation: ${validated.summary}`,
      );
    }
    out[key] = validated;
  }
  return out;
}
