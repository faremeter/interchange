// Local cache of the public keys the hub vouches for, keyed by sender
// address.
//
// A recipient sidecar verifies an inbound mail signature against the key
// the hub resolved for the message's authenticated sender. The hub
// co-delivers that key on the `run.grants` barrier (see the
// `senderIdentities` field on `RunGrantsFrame`); this cache is where the
// sidecar retains it so verification works locally and keeps working
// while the sidecar is disconnected from the hub.
//
// Peer to AgentKeyStore, but for a different custody role: AgentKeyStore
// holds this sidecar's OWN agents' key pairs, whereas this cache holds
// FOREIGN senders' public keys only. There is no private material here.
//
// The hub owns key freshness -- it re-pushes a rotated key on the next
// grant or reconnect -- so the cache has no TTL or generation. A second
// entry for an address overwrites the first; the latest push wins.
// Eviction is revocation-driven, not time-driven: the hub sends a
// `sender.key.evict` when it re-resolves a reported cached sender to no
// durable key (a deleted principal), and the cache durably removes it so a
// power loss cannot resurrect a key the hub no longer vouches for.
//
// The whole keyring is loaded into memory at construction, so `get` is a
// synchronous memory read on the inbound-verify path and a restart sees
// every previously-cached key. The on-disk filename is the hex-encoded
// address bytes: an injective, reversible handle, so two addresses never
// collide onto one file the way the lossy `sanitizeAddress` scheme would.
//
// A file that FAILS to load is not the same condition as a sender with no
// cached key, and the cache must not report it as one: the inbound-verify path
// reads an absent address as "no key was available", which a workflow author can
// relax to admit, so dropping the entry would turn an operator's corrupt file
// into mail admitted with no signature check. The load therefore records the
// fault against the address and `get` THROWS for it; the verify path's own fault
// handling is what turns that throw into the verdict no policy relaxes. A fault
// clears when a key is written for the address or the address is evicted, and
// `rotatableAddresses` reports it for the reconnect re-resolve so the hub's
// re-push replaces the unreadable file.

import { type } from "arktype";
import { getLogger } from "@intx/log";
import {
  normalizeRuntime,
  syncPath,
  removeFileAtomicDurable,
  UncertainFileRemovalError,
  UncertainFileReplacementError,
  writeFileAtomicDurable,
  type StorageRuntime,
} from "@intx/storage-isogit";
import { hasCode } from "@intx/types/has-code";
import { hexDecode, hexEncode } from "@intx/types/hex";
import { isRunAddress, parseAddress } from "@intx/types/agent-address";

const logger = getLogger(["interchange", "hub-agent", "sender-key-cache"]);

// A raw Ed25519 public key is 32 bytes.
const ED25519_PUBLIC_KEY_BYTES = 32;

/**
 * Length is the whole rule: a 32-byte value that is not the signer's key
 * imports fine and verifies to false, which is a check that ran and failed
 * rather than unusable material.
 */
export function isUsableSenderKey(publicKey: Uint8Array): boolean {
  return publicKey.length === ED25519_PUBLIC_KEY_BYTES;
}

const SENDER_KEYS_DIR_NAME = "sender-keys";

// The on-disk envelope carries the address alongside the key so a loaded
// file is self-describing and a filename/content mismatch is detectable.
const StoredSenderKey = type({
  address: "string",
  publicKey: "string",
});

/** Whether `hex` encodes a key the cache can hold: a raw Ed25519 public key. */
export function isSenderPublicKeyHex(hex: string): boolean {
  try {
    return hexDecode(hex).length === ED25519_PUBLIC_KEY_BYTES;
  } catch {
    return false;
  }
}

export type SenderKeyCacheDeps = {
  /**
   * Filesystem the keyring lives in; `dataDir` is a path in it. Writes and
   * removals are atomic and durable so the cache is at least as durable as
   * the run-grants write it gates: a removal a power loss resurrects would
   * re-stale the cache with a key the hub revoked.
   */
  runtime: StorageRuntime;
  dataDir: string;
};

export type SenderKeyCache = {
  /**
   * The cached public key for `address`, or `undefined` when none is known.
   * A synchronous memory read: the keyring is loaded at construction and
   * every `put` updates memory, so the map is authoritative for this
   * single-process sidecar.
   *
   * THROWS when the address's on-disk entry failed to load. `undefined` means
   * the cache was never given a key for this sender, which a caller may treat as
   * a sender condition; a load fault is an operator condition about material the
   * cache was given and cannot serve, so the two must not share one answer.
   */
  get(address: string): Uint8Array | undefined;
  /**
   * Cache `publicKey` for `address`, persisting it durably before returning.
   * Throws if the durable write fails, so a caller that gates a downstream
   * durable write on this one can rely on "this key is on disk" once it
   * resolves. A successful write clears any load fault recorded for `address`:
   * the file it replaces is the one that failed to load.
   */
  put(address: string, publicKey: Uint8Array): Promise<void>;
  /**
   * Remove the cached key for `address`, durably deleting its on-disk entry
   * before dropping it from memory. Disk-first mirrors `put`'s write-then-set:
   * the map is rebuilt from disk on construction, so if the durable removal
   * fails and throws, both stores still hold the key (consistent, and the next
   * reconnect retries) rather than a memory-evicted key resurrecting from disk
   * on restart. A no-op for an address the cache does not hold. A successful
   * removal also clears any load fault recorded for `address`, and for the same
   * disk-first reason: the fault outlives a failed removal, because the file
   * that caused it is still there. A removal that took the file but could not
   * sync its directory drops the key and keeps the address in
   * `rotatableAddresses`, so the next reconnect reports it to the hub, whose
   * evict retries the sync. A power loss before that retry can bring the file
   * back.
   */
  evict(address: string): Promise<void>;
  /**
   * A snapshot of every address the cache currently holds a key for. Returns a
   * fresh array, decoupled from the backing map, so a later `put` does not
   * change an array a caller is still holding -- the reported set stays stable
   * across an `await`. The cache reports addresses only; the key values stay
   * inside because the refresh-on-reconnect flow re-resolves each current key
   * hub-side rather than trusting the cached (possibly stale) one. An address
   * whose entry failed to load is NOT here: the cache holds no key for it.
   */
  addresses(): string[];
  /**
   * The cached addresses the hub should re-resolve on reconnect, minus run
   * addresses. Three kinds qualify: an address the cache holds a key for,
   * because a user sender's hub principal key can rotate while the sidecar is
   * disconnected; an address whose on-disk entry failed to load, because the
   * hub's re-push is what replaces the file the cache cannot read; and an
   * address whose removal is not yet durable, because the hub's evict is what
   * retries it. The last two are repairs the cache is owed, and the hub
   * reconciles only a bounded prefix of what a sidecar reports, so they come
   * first. Run addresses are excluded in every case -- a run sender's key
   * changes only when its sidecar is replaced, the hub skips a reported run
   * address whatever this returns, and a run sender's next grants barrier
   * re-pushes its current key with its mail, which repairs a faulted file
   * through `put` and carries a replacement sidecar's key. This is a
   * work-saving filter, not a trust boundary -- the hub resolves every
   * reported address on its own.
   */
  rotatableAddresses(): string[];
};

export async function createSenderKeyCache(
  deps: SenderKeyCacheDeps,
): Promise<SenderKeyCache> {
  const { dataDir } = deps;
  const runtime = normalizeRuntime(deps.runtime);
  const { fs, path } = runtime;
  const dir = path.join(dataDir, SENDER_KEYS_DIR_NAME);
  const keys = new Map<string, Uint8Array>();
  // Addresses whose on-disk entry failed to load, mapped to the reason. Disjoint
  // from `keys`: a failed load stores no key, and `put` and `evict` clear the
  // fault for the address they touch once its file is replaced or removed,
  // even when the directory sync after it fails, so no address is ever in
  // both. `rotatableAddresses` relies on that to concatenate this
  // map's keys with `addresses()` without deduplicating them.
  const loadFaults = new Map<string, string>();
  // Addresses whose file an evict removed without syncing its directory.
  // Disjoint from `keys` and `loadFaults` for the same reason: only that
  // evict adds one, after dropping the address from both, and `put` and a
  // later evict that lands take it out.
  const unsyncedRemovals = new Set<string>();
  // Whether the keyring directory's entry in the data dir is in storage. An
  // earlier run may have made the directory and stopped before syncing it,
  // so each process syncs it once, before the first key goes in.
  let keyringDirSynced = false;

  function keyPath(address: string): string {
    return path.join(dir, hexEncode(new TextEncoder().encode(address)));
  }

  async function loadFromDisk(): Promise<void> {
    let entries: string[];
    try {
      entries = await fs.readdir(dir);
    } catch (err: unknown) {
      // A fresh sidecar has no keyring dir yet; that is an empty cache, not a
      // fault. Any other failure (EACCES, EIO, ...) must surface rather than
      // silently start with no cached keys.
      if (hasCode(err) && err.code === "ENOENT") return;
      throw err;
    }
    for (const entry of entries) {
      const loaded = await loadEntry(entry);
      if (loaded !== null) keys.set(loaded.address, loaded.publicKey);
    }
  }

  async function loadEntry(
    entry: string,
  ): Promise<{ address: string; publicKey: Uint8Array } | null> {
    // A crashed atomic write can leave a `<name>.tmp.<rand>` file; its
    // name is not valid hex, so decoding the filename rejects it below. A
    // corrupt or mismatched file does not fail the whole load -- one bad entry
    // must not deny the sidecar its other keys -- but it is not simply dropped
    // either; the catch attributes it to an address so `get` can refuse it.
    let filenameAddress: string | null = null;
    try {
      filenameAddress = new TextDecoder().decode(hexDecode(entry));
      const raw = await fs.readTextFile(path.join(dir, entry));
      const parsed = StoredSenderKey(JSON.parse(raw));
      if (parsed instanceof type.errors) {
        throw new Error(`envelope invalid: ${parsed.summary}`);
      }
      if (parsed.address !== filenameAddress) {
        throw new Error(
          `filename address ${filenameAddress} does not match envelope address ${parsed.address}`,
        );
      }
      const publicKey = hexDecode(parsed.publicKey);
      if (!isUsableSenderKey(publicKey)) {
        throw new Error(
          `expected a ${ED25519_PUBLIC_KEY_BYTES}-byte key, got ${publicKey.length}`,
        );
      }
      return { address: parsed.address, publicKey };
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      // Attributed to the address the FILENAME names, whatever the envelope
      // claims: that is the address a reader asks for, and the one whose file
      // this is. Only the fault is attributed here -- an entry that loads is
      // still keyed on the envelope address the cross-check just proved equal.
      const faultedAddress =
        filenameAddress !== null && parseAddress(filenameAddress) !== null
          ? filenameAddress
          : null;
      if (faultedAddress === null) {
        // Debris rather than an entry: no address to refuse reads for, and
        // nothing the hub could re-push to repair.
        logger.error`Skipping unreadable sender-key file ${entry}: ${message}`;
        return null;
      }
      loadFaults.set(faultedAddress, message);
      logger.error`Sender-key file ${entry} for ${faultedAddress} did not load, so this sidecar refuses to verify that sender's mail until the hub re-pushes the key: ${message}`;
      return null;
    }
  }

  function get(address: string): Uint8Array | undefined {
    const fault = loadFaults.get(address);
    if (fault !== undefined) {
      throw new Error(
        `the cached sender key for ${JSON.stringify(address)} failed to load from the keyring: ${fault}`,
      );
    }
    return keys.get(address);
  }

  function addresses(): string[] {
    return [...keys.keys()];
  }

  // Unsynced removals and load faults lead the list so potentially revoked or
  // unreadable keys are reconciled ahead of ordinary cached keys if capped.
  function rotatableAddresses(): string[] {
    return [...unsyncedRemovals, ...loadFaults.keys(), ...addresses()].filter(
      (address) => !isRunAddress(address),
    );
  }

  async function put(address: string, publicKey: Uint8Array): Promise<void> {
    if (!isUsableSenderKey(publicKey)) {
      throw new Error(
        `refusing to cache a ${publicKey.length}-byte key for ${address}; expected ${ED25519_PUBLIC_KEY_BYTES}`,
      );
    }
    const contents = JSON.stringify({
      address,
      publicKey: hexEncode(publicKey),
    });
    await fs.mkdir(dir, { recursive: true });
    if (!keyringDirSynced) {
      await syncPath(runtime, dataDir);
      keyringDirSynced = true;
    }
    // Memory follows the file: a write that replaced it but could not sync
    // its directory still serves the new key while it reports the failure.
    try {
      await writeFileAtomicDurable(runtime, keyPath(address), contents, {
        mode: 0o600,
      });
    } catch (cause) {
      if (cause instanceof UncertainFileReplacementError) {
        keys.set(address, publicKey);
        loadFaults.delete(address);
        unsyncedRemovals.delete(address);
      }
      throw cause;
    }
    keys.set(address, publicKey);
    loadFaults.delete(address);
    unsyncedRemovals.delete(address);
  }

  async function evict(address: string): Promise<void> {
    // Every file the cache could hold belongs to an address in one of these,
    // so any other address has none to remove.
    if (
      !keys.has(address) &&
      !loadFaults.has(address) &&
      !unsyncedRemovals.has(address)
    )
      return;
    // Memory follows the file: a removal that took the file but did not make
    // that durable drops the key too, so no revoked key stays in use.
    try {
      await removeFileAtomicDurable(runtime, keyPath(address));
    } catch (cause) {
      if (cause instanceof UncertainFileRemovalError) {
        keys.delete(address);
        loadFaults.delete(address);
        unsyncedRemovals.add(address);
      }
      throw cause;
    }
    keys.delete(address);
    loadFaults.delete(address);
    unsyncedRemovals.delete(address);
  }

  await loadFromDisk();

  return { get, put, evict, addresses, rotatableAddresses };
}
