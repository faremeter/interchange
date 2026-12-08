import { appendFileSync } from "node:fs";
import path from "node:path";
import { setup } from "@intx/log";
import { createInMemoryTransport } from "@intx/mail-memory";
import {
  createEd25519Crypto,
  createEnvKeyCredentialCipher,
  derivePublicKeyBytes,
  generateKeyPair,
} from "@intx/crypto";
import {
  createSenderKeyCache,
  createSidecarOrchestrator,
  isConnectionLost,
  MAX_INLINE_ASSET_PAYLOAD_BYTES,
  resolveInboundMailPolicy,
} from "@intx/hub-agent";
import {
  materializeWorkflowAssets,
  sourceAssetGitDir,
} from "@intx/hub-agent/node";
import { hexEncode } from "@intx/types/hex";
import { createWorkflowRunLocalRepoStore } from "@intx/hub-sessions/substrate";
import {
  applyFrozenWorkflowClosure,
  createTarballCache,
  createWorkflowClosureMaterializer,
} from "@intx/tool-packaging";
import { inertFlatNamespaceStepIds } from "@intx/workflow-deploy";

import { loadAdapterRegistry } from "@intx/inference/providers";
import {
  createNodeStorageRuntime,
  makeDurableRoot,
} from "@intx/storage-isogit/node";

import {
  parseReconnectDelayMs,
  parseDeploymentCapacity,
  readAdapterManifest,
  readCacheMaxBytes,
  readCredentialEncryptionKey,
  readRegistryMaxTarballBytes,
} from "./config";
import type {
  DispatchLegMark,
  DispatchRoundtripMark,
} from "@intx/workflow-host";
import { createSidecarWorkflowRuntime } from "@intx/workflow-host/deploy";
import {
  createNodeDeploymentClosureStore,
  nodeDispatchDiagnostics,
  removeTree,
} from "@intx/workflow-host/deploy/node";
import { createWorkflowProbeExecutor } from "@intx/workflow-host/probe";
import type { SidecarBootSubstrateEnv } from "@intx/workflow-host/child";

import {
  readRegistries,
  resolveHostPlatform,
} from "./sidecar-materialization-config";
import { loadOrMintSidecarKeypair } from "./signing-keypair";
import { defaultSubprocessSpawner } from "./workflow-child-spawner";
import { defaultProbeChildSpawner } from "./workflow-probe-spawner";
import { childOsEnv } from "./child-os-env";

await setup();

function requireEnv(name: string): string {
  const value = process.env[name];
  if (value === undefined) {
    throw new Error(`${name} environment variable is required`);
  }
  return value;
}

// The repo store, the sender-key cache and the orchestrator's key stores all
// keep their state in this one runtime.
const storageRuntime = createNodeStorageRuntime();
const configuredDataDir = requireEnv("SIDECAR_DATA_DIR");
// Resolved, an empty path would name the working directory.
if (configuredDataDir === "") {
  throw new Error("SIDECAR_DATA_DIR is empty; set it to the data directory");
}
// Every use of the data dir, the children's env included, takes this path.
const dataDir = path.resolve(configuredDataDir);
await makeDurableRoot(dataDir);

// The sidecar seals its at-rest credential material (run-record apiKeys, and
// the tool credential store) under this operator key. Constructed at the boot
// edge so a missing or malformed key fails loudly here rather than when the
// first record is persisted.
const credentialCipher = createEnvKeyCredentialCipher(
  readCredentialEncryptionKey(),
);

// Resolve cache configuration at the boot edge so nothing re-reads env at
// a non-boundary call site.
const sidecarCacheDir = process.env["SIDECAR_CACHE_DIR"];
const cacheRoot =
  sidecarCacheDir !== undefined && sidecarCacheDir.trim() !== ""
    ? sidecarCacheDir
    : path.join(dataDir, "cache", "tarballs");
const cacheMaxBytes = readCacheMaxBytes();
const capacity = parseDeploymentCapacity(
  process.env["SIDECAR_MAX_ACTIVE_DEPLOYMENTS"],
  process.env["SIDECAR_MAX_RETAINED_DEPLOYMENTS"],
);
const registryMaxTarballBytes = readRegistryMaxTarballBytes();

// Operator-configured custom inference adapters, resolved once at the
// boot edge. `loadAdapterRegistry` merges the statically-linked
// built-ins with any custom adapters the manifest names, importing each
// custom module eagerly here so a bad specifier fails the sidecar at
// boot rather than at first inference. The SAME registry backs the
// deploy router's source-admission check below; the workflow child
// cannot receive this object across the fork, so the validated
// manifest is serialized into the child's spawn env (see
// `multistepSubstrateEnv`) and the child rebuilds an equivalent
// registry from it. Specifiers are operator-config-only — a deploy
// frame never contributes one.
const adapterManifest = readAdapterManifest();
const adapters = await loadAdapterRegistry(adapterManifest);

// Phase 4.7 latency-gate hook. When `SIDECAR_LATENCY_BENCH_FILE` names a
// path, the deploy router wires the supervisor's `onDispatchTiming`
// observer to append a parseable line per per-message dispatch boundary
// to that file, which the benchmark harness reads after the run. A file
// (rather than stdout) is the channel because the spawn fixture caps its
// stdout drain buffer, and a few-hundred-message run emits more lines
// than that cap holds. Resolved here at the boot edge (the one layer
// that reads env) so no non-boundary site re-decides what the absent
// value means; an unset path leaves the observer unwired and the
// supervisor's dispatch path untouched. This is observability-only -- no
// control-flow effect -- and is the single benchmark-side instrumentation
// hook the 4.7 gate adds. The synchronous append (not the logger) is the
// raw measurement channel: it is not application logging and must not be
// formatted or level-gated. A failed append surfaces (it is not
// swallowed) so a broken benchmark channel does not silently yield an
// empty result set.
// `SIDECAR_LATENCY_BENCH_LEGS=1` also wires the D2 per-leg observer
// into the same file. It is a separate switch because each leg's end
// mark samples the structural counters, a `.git` walk whose cost grows
// with the repo and lands inside the round-trip window. Two line shapes
// share the channel. Both lead with the per-message id (the mail's
// Message-ID), the key the per-message fits group on:
//   roundtrip:  `<messageId> <marker> <atMs>`       (4.7 latency gate)
//   leg:        `<messageId> leg <leg> <phase> <atMs> [runsFanOut consumedFanOut looseObjects gitBytes]`
//               (D2 per-leg attribution; the trailing four counters are
//               present only on the `end` phase). The leg shape is a
//               strict superset prefixed with the literal `leg` token, so
//               a reader can split on whitespace and branch on field 2.
const latencyBenchFile = process.env["SIDECAR_LATENCY_BENCH_FILE"];
const latencyBenchEnabled =
  latencyBenchFile !== undefined && latencyBenchFile.trim() !== "";
const latencyBenchLegsRaw = process.env["SIDECAR_LATENCY_BENCH_LEGS"];
const latencyBenchLegs =
  latencyBenchLegsRaw !== undefined && latencyBenchLegsRaw.trim() !== "";
if (latencyBenchLegs && latencyBenchLegsRaw !== "1") {
  throw new Error(
    `SIDECAR_LATENCY_BENCH_LEGS must be 1 when set, got ${latencyBenchLegsRaw}`,
  );
}
if (latencyBenchLegs && !latencyBenchEnabled) {
  throw new Error(
    "SIDECAR_LATENCY_BENCH_LEGS needs SIDECAR_LATENCY_BENCH_FILE, the file the leg lines go to",
  );
}
const onDispatchTiming: ((mark: DispatchRoundtripMark) => void) | undefined =
  latencyBenchEnabled
    ? (mark) => {
        appendFileSync(
          latencyBenchFile,
          `${mark.messageId} ${mark.marker} ${mark.atMs.toFixed(3)}\n`,
        );
      }
    : undefined;
const onDispatchLegTiming: ((mark: DispatchLegMark) => void) | undefined =
  latencyBenchEnabled && latencyBenchLegs
    ? (mark) => {
        const counters =
          mark.counters !== undefined
            ? ` ${String(mark.counters.runsFanOut)} ${String(mark.counters.consumedFanOut)} ${String(mark.counters.looseObjects)} ${String(mark.counters.gitBytes)}`
            : "";
        appendFileSync(
          latencyBenchFile,
          `${mark.messageId} leg ${mark.leg} ${mark.phase} ${mark.atMs.toFixed(3)}${counters}\n`,
        );
      }
    : undefined;

// D2 §10c forced-repack A/B toggle. When `SIDECAR_REPACK_EVERY_MESSAGES`
// names a positive integer, the supervisor forces a `git gc`/repack of
// the workflow-run repo every Nth dispatched message (under the
// single-writer discipline). Resolved here at the boot edge alongside the
// timing channel; absent or non-positive => the supervisor forks no
// `git gc` and the dispatch path is untouched. Measurement-only: this
// exists to discriminate pack-growth from tree-fan-out, never to run in
// production.
const repackEveryRaw = process.env["SIDECAR_REPACK_EVERY_MESSAGES"];
let repackEveryMessages: number | undefined;
if (repackEveryRaw !== undefined && repackEveryRaw.trim() !== "") {
  const parsed = Number.parseInt(repackEveryRaw, 10);
  if (!Number.isFinite(parsed) || parsed <= 0) {
    throw new Error(
      `SIDECAR_REPACK_EVERY_MESSAGES must be a positive integer, got ${repackEveryRaw}`,
    );
  }
  repackEveryMessages = parsed;
}

// Consumed-dedup retention horizon (ms). Resolved here at the boot edge
// -- the single layer that owns operator config -- and threaded into
// every supervisor the deploy router constructs. Absent or empty =>
// the supervisor applies its 24h default. This is the OPERATOR-policy
// value: the longest window in which the same message could
// legitimately be re-submitted and still must be caught as a duplicate
// (the consumed/ dedup index retains at least this long before the
// retention watermark prunes it). It must be >= the maximum redelivery
// window of any at-least-once mail source if one is ever added.
const consumedRetentionRaw = process.env["CONSUMED_RETENTION_MS"];
let consumedRetentionMs: number | undefined;
if (consumedRetentionRaw !== undefined && consumedRetentionRaw.trim() !== "") {
  const parsed = Number.parseInt(consumedRetentionRaw, 10);
  if (!Number.isFinite(parsed) || parsed <= 0) {
    throw new Error(
      `CONSUMED_RETENTION_MS must be a positive integer (milliseconds), got ${consumedRetentionRaw}`,
    );
  }
  consumedRetentionMs = parsed;
}

// Bound on the child's spawn-time `ready` handshake. Threaded to every
// per-deployment supervisor; on expiry the supervisor kills the child and
// rejects the spawn, so a child that spawns but never signals ready fails
// the deploy, or a boot-time restore holds it as stopped, instead of hanging
// it.
// Absent, the supervisor applies its 30s default.
const readyTimeoutRaw = process.env["CHILD_READY_TIMEOUT_MS"];
let readyTimeoutMs: number | undefined;
if (readyTimeoutRaw !== undefined && readyTimeoutRaw.trim() !== "") {
  const parsed = Number.parseInt(readyTimeoutRaw, 10);
  if (!Number.isFinite(parsed) || parsed <= 0) {
    throw new Error(
      `CHILD_READY_TIMEOUT_MS must be a positive integer (milliseconds), got ${readyTimeoutRaw}`,
    );
  }
  readyTimeoutMs = parsed;
}

// Hub-link reconnect backoff. Resolved here at the boot edge -- the single
// layer that owns operator config -- and forwarded to the orchestrator's hub
// link below. `parseReconnectDelayMs` owns the validation rule and the
// absent-means-link-default semantics.
const reconnectDelayMs = parseReconnectDelayMs(
  process.env["SIDECAR_RECONNECT_DELAY_MS"],
);

// Probes run concurrently, and the cache's in-use count protects an extraction
// from eviction only among callers of one instance, so every probe shares this
// one.
const probeTarballCache = createTarballCache({
  rootDir: cacheRoot,
  maxBytes: cacheMaxBytes,
});

// Sweep any tmp staging directories left behind by a `put` or
// `extractTarball` that crashed between staging and the final rename
// on a previous boot. Running here, before the orchestrator starts
// accepting apply work, keeps the cache root from accumulating
// orphans for the lifetime of the sidecar's data directory.
await probeTarballCache.sweepOrphans();

// Load or mint the sidecar's local Ed25519 keypair. The supervisor
// principal signs every workflow-run commit with this key; the
// substrate's `signingCallback` signs every SSH-signed commit with
// it; the workflow-host child's substrate factory re-uses it via the
// `SIDECAR_SIGNING_*` spawn-time env vars. One key, one identity for
// the sidecar process.
const sidecarSigningKey = await loadOrMintSidecarKeypair(
  storageRuntime,
  dataDir,
);

// Construct the substrate-backed RepoStore at the boot edge. The
// supervisor consumes this through the deploy router; the supervisor's
// conversation-state writes reach `writeTreePreservingPrefix` on this
// store. The workflow runtime the orchestrator builds wraps the store so
// a successful workflow-run write fires the pack push hook before its
// Promise resolves.
const workflowRunRepoStore = createWorkflowRunLocalRepoStore({
  runtime: storageRuntime,
  dataDir,
  signingKey: sidecarSigningKey,
});

// Cache of the hub-vouched public keys of senders this sidecar's deployments
// are authorized to receive mail from. The hub-link writes each key the hub
// co-delivers on a `run.grants` frame; the recipient's inbound-mail verify
// reads it back. The keyring is loaded here at boot so a restart keeps every
// previously-cached key.
const senderKeyCache = await createSenderKeyCache({
  runtime: storageRuntime,
  dataDir,
});

// Deployments register here only to sign their mail; inbound mail reaches
// them from the Hub through their supervisors. Relaying every recipient
// sends mail between two deployments on this sidecar, or to the sender
// itself, through the Hub like any other mail instead of into a local
// inbox nothing reads.
const transport = createInMemoryTransport({ relayOnly: true });

const hubWsUrl = requireEnv("HUB_WS_URL");
const sidecarId = requireEnv("SIDECAR_ID");
const sidecarToken = requireEnv("SIDECAR_TOKEN");

// Multi-step substrate-config the deploy router threads into the
// workflow-process child's spawn-time env. The child's substrate
// factory consumes these via the typed `SubstrateConfig` validator.
// The sidecar's Hub credential stays out of it: the child runs
// deployment code and never talks to the Hub itself, and the token
// authenticates the sidecar for every deployment it hosts. That keeps the
// token out of what the child is handed, not out of its reach: a child
// running as the sidecar's OS user can still read the sidecar's own
// environment, token and credential encryption key included (see
// docs/SIDECAR_PLACEMENT.md).
const sidecarBootSubstrateEnv: SidecarBootSubstrateEnv = {
  SIDECAR_DATA_DIR: dataDir,
  SIDECAR_SIGNING_PUBLIC_KEY: hexEncode(sidecarSigningKey.publicKey),
  SIDECAR_SIGNING_PRIVATE_KEY: hexEncode(sidecarSigningKey.privateKey),
  // Serialize the parent's ALREADY-VALIDATED manifest (the object
  // `readAdapterManifest` returned), not the raw env string, so the
  // child rebuilds the same custom-adapter set. Always present (defaults
  // to "[]" when no custom adapters are configured); the child treats a
  // missing key as a serialization bug and fails loud. The child
  // re-validates the shape before importing any module — defense in
  // depth at the deserialization boundary, since the child env is
  // operator-controlled via Bun.spawn.
  SIDECAR_ADAPTER_MANIFEST: JSON.stringify(adapterManifest),
};
// The OS handles of `childOsEnv` are propagated from the boot edge's own
// environment, with `PATH` required since the child cannot start without it.
// The substrate-config validator ignores undeclared keys, so these are
// visible to the OS for binary lookup but invisible to the typed
// `SubstrateConfig` shape.
const multistepSubstrateEnv: Record<string, string> = {
  ...childOsEnv(process.env),
  ...sidecarBootSubstrateEnv,
};

// Airlocked workflow-probe executor, assembled at the boot edge and
// injected through the orchestrator so the live sidecar answers
// `workflow.probe.request` with a real inert projection instead of the
// hub-link's rejecting placeholder. The host-side `MaterializeWorkflowClosure`
// lays out a probe frame's frozen closure under a per-probe scratch dir
// (rooted here so it shares the sidecar data dir's lifecycle); the executor
// spawns the one-shot child that evaluates the workflow entry against it.
// The cache/registry caps are the same boot-edge-resolved values the deploy
// path's closure apply uses.
// The probe delivers source assets inline in one frame (see
// `WorkflowProbeRequestFrame`). A git-sourced asset that grows past the shared
// inline-payload cap is the signal to move the probe's asset delivery to the
// streamed transfer the deploy path uses.
const workflowProbeExecutor = createWorkflowProbeExecutor({
  spawnProbeChild: defaultProbeChildSpawner,
  materialize: createWorkflowClosureMaterializer({
    cache: probeTarballCache,
    registryMaxTarballBytes,
    maxAssetPayloadBytes: MAX_INLINE_ASSET_PAYLOAD_BYTES,
    registries: readRegistries(),
    scratchRoot: path.join(dataDir, "workflow-probe", "closures"),
    host: resolveHostPlatform(),
    materializeAssets: materializeWorkflowAssets,
  }),
});

const orchestrator = createSidecarOrchestrator({
  runtime: storageRuntime,
  hubURL: hubWsUrl,
  capacity,
  sidecarId,
  token: sidecarToken,
  dataDir,
  transport,
  cryptoOps: {
    generateKeyPair,
    derivePublicKey: derivePublicKeyBytes,
  },
  senderKeyCache,
  workflowProbeExecutor,
  // Test-only override of the hub-link reconnect backoff; unset in
  // production, where the link applies its 3s default.
  ...(reconnectDelayMs !== undefined ? { reconnectDelayMs } : {}),
  createWorkflowRuntime: createSidecarWorkflowRuntime({
    ...capacity,
    transport,
    repoStore: workflowRunRepoStore,
    isConnectionLost,
    signingKeySeed: sidecarSigningKey.privateKey,
    credentialCipher,
    createAgentCrypto: createEd25519Crypto,
    // The child builds its registry from the same manifest, so a source
    // this admits is one the child can build.
    assertSourceBuildable: (source) => {
      if (!adapters.has(source.provider)) {
        throw new Error(
          `Source provider "${source.provider}" is not registered`,
        );
      }
    },
    multistepSubstrateEnv,
    multistepSubprocessSpawner: defaultSubprocessSpawner,
    closureStore: createNodeDeploymentClosureStore({
      dataDir,
      createWorkflowCache: createTarballCache,
      applyFrozenWorkflowClosure,
      closureCacheMaxBytes: cacheMaxBytes,
      registryMaxTarballBytes,
      readRegistries,
      resolveHostPlatform,
      materializeWorkflowAssets,
      maxInlineAssetPayloadBytes: MAX_INLINE_ASSET_PAYLOAD_BYTES,
      sourceAssetGitDir,
    }),
    resolveInboundMailPolicy,
    inertFlatNamespaceStepIds,
    removeChildState: removeTree,
    ...(onDispatchTiming !== undefined ? { onDispatchTiming } : {}),
    ...(onDispatchLegTiming !== undefined ? { onDispatchLegTiming } : {}),
    dispatchDiagnostics:
      repackEveryMessages === undefined
        ? nodeDispatchDiagnostics
        : { ...nodeDispatchDiagnostics, repackEveryMessages },
    ...(consumedRetentionMs !== undefined ? { consumedRetentionMs } : {}),
    ...(readyTimeoutMs !== undefined ? { readyTimeoutMs } : {}),
  }),
});

// Restores the workflow deployments a prior sidecar process persisted
// before it opens the hub connection, so each one is registered before the
// Hub can route to it.
await orchestrator.start();
