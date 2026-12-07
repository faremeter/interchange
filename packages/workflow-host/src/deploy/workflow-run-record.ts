// Sidecar-local persistence of the per-run record needed to re-establish a
// workflow run across a sidecar PROCESS restart. The record is co-located
// with the run's workflow-run substrate at
// `${dataDir}/workflow-runs/<runId>/deployment.json`, so a single
// teardown reclaims both and a boot scan can enumerate the active runs
// beside the run state they resume.
//
// It carries the inputs that are otherwise frame/in-memory only: `generation`
// (the allocation generation of the incarnation the record restores, which
// the sidecar reports to the Hub and stamps on what the deployment sends),
// `sources` (each step's ordered inference-source failover chain, threaded to
// the child via the spawn env and durable nowhere else), `sessionId` (inference-event
// correlation), `approvedWireHash` (the hub-approved wire hash the deploy frame
// carried, so a restore re-spawn feeds the child the same re-verify anchor
// without recomputing it), `lineage`, and -- for a source-ref deployment --
// the `sourceRef` pin (source + frozen closure) a restore needs to
// re-materialize and re-evaluate the pinned code. It also carries the run's
// credential cell: the latest delivery the deployment received, sealed. The
// definition itself is re-materialized from that `sourceRef` closure on
// restore, so it is not duplicated here. A standby mark is the exception: it
// holds the definition the child verified, since restoring a standby starts
// no child to report it.

import { type } from "arktype";

import { getLogger } from "@intx/log";
import {
  flushRuntime,
  removeFileAtomicDurable,
  syncPath,
  writeFileAtomicDurable,
  type NormalizedStorageRuntime,
} from "@intx/storage-isogit";
import { hasCode } from "@intx/types/has-code";
import {
  credentialAad,
  type CredentialCipher,
} from "@intx/types/credential-cipher";
import { InferenceSource } from "@intx/types/inference-config";
import { CredentialDelivery } from "@intx/types/credential-delivery";
import {
  DeploymentRetention,
  Generation,
  SourceRefPin,
} from "@intx/types/sidecar";

import { RecordedStandby } from "../supervisor/recorded-standby";

const logger = getLogger(["interchange", "sidecar", "workflow-run-record"]);

export const WORKFLOW_RUN_RECORD_FILENAME = "deployment.json";

function isENOENT(cause: unknown): boolean {
  return hasCode(cause) && cause.code === "ENOENT";
}

// The base fields every run record carries, spread into the full schema below.
// `version` is 2 for the unified credential format: `sources`/`bodySources` are
// non-secret config carrying a `credentialId` per source, and the run's secret
// material lives once in `credentials` (the delivery cell) with each material's
// secret sealed under the sidecar cipher. A pre-unification record (inline
// per-source secrets) does not satisfy this schema and is soft-skipped at the
// scan boundary, so the sidecar no longer reports its deployment and the Hub
// fails it.
const workflowRunRecordBase = {
  version: "1 | 2",
  agentAddress: "string > 0",
  // A record without it cannot say which incarnation it restores, so it
  // fails validation and is skipped rather than guessed.
  generation: Generation,
  definitionId: "string > 0",
  // Top-level per-step inference sources. Non-secret config only: each source
  // carries a `credentialId` referencing an entry in `credentials`, no inline
  // secret, so this rides in the clear.
  sources: {
    "[string]": InferenceSource.array().atLeastLength(1),
  },
  // Per spawned-body inference-source config, keyed by the body's definition id
  // (an onTrigger section or a childWorkflow child; a nested loop body folds its
  // step sources into its container's table, so it is not a separate entry).
  // Non-secret, like `sources`: each carries a `credentialId` into `credentials`.
  // Optional: a deployment with no bodies carries none.
  "bodySources?": {
    "[string]": {
      "[string]": InferenceSource.array().atLeastLength(1),
    },
  },
  // The run's credential-material cell: the ONE at-rest home for every secret,
  // inference and binding alike. `bindings` and each material's `credentialId`/
  // `providerKey`/`origin` ride in the clear; only each material's `secret` is
  // sealed under the sidecar cipher (see `transformDeliveryMaterials`).
  // Written at deploy and replaced after each credentials update that changes
  // the supervisor's merged delivery, so it holds the deploy material plus the
  // later updates and Hub tokens, with revokes applied. Optional: a deployment
  // that binds no credentials and whose sources need none, and that received
  // no update, carries none. A restore seeds the supervisor with it.
  "credentials?": CredentialDelivery,
  "sessionId?": "string > 0",
  // A deployment that no longer runs keeps its record until the Hub undeploys
  // it, marked so a restart reports it instead of spawning it: `stopped`, with
  // the error that ended it unless the Hub stopped it, or `tearing-down` when
  // its undeploy did not finish.
  "state?": "'stopped' | 'tearing-down'",
  "retention?": DeploymentRetention,
  "error?": "string > 0",
  // Set while the child is in standby: what a restart needs to restore the
  // standby without the child while the run's history is still at `tip`.
  "standby?": RecordedStandby,
} as const;

/**
 * The on-disk deployment record. `version` guards the schema shape so a future
 * reader can reject or migrate a stale record rather than parse it blindly.
 * Validated at read time (the boot scan) at the trust boundary.
 *
 * Source-ref is the only deploy lineage, so the record REQUIRES a `sourceRef`
 * pin (its co-required source + frozen closure, so a restore can re-materialize
 * the pinned closure) AND `approvedWireHash` (so the restored child re-verifies
 * the evaluated closure against the hub-approved pin rather than against a
 * sidecar recompute of the inert projection -- the latter would collapse the
 * out-of-band-pin property the barrier exists for). A record missing either --
 * including a legacy live-authored record written before this collapse -- fails
 * validation at the scan boundary and is soft-skipped as corruption, so the
 * restore loop needs no bespoke source-ref guard.
 */
export const WorkflowRunRecord = type({
  ...workflowRunRecordBase,
  lineage: "'source-ref'",
  // The hub-approved wire hash the restored child re-verifies the evaluated
  // closure against.
  approvedWireHash: "string > 0",
  // The source-ref pin a restore re-runs `applyFrozenWorkflowClosure` with:
  // `source` names the registry the definition package is published to (its
  // token is resolved from the sidecar's env at apply time, so no secret is
  // persisted here) and `closure` is the frozen dependency tree (concrete
  // versions + integrity SRIs) -- plain strings, no secrets. Both rode the
  // signed frame and co-travel (see `SourceRefPin`).
  sourceRef: SourceRefPin,
}).narrow(
  (record, ctx) =>
    record.retention === undefined ||
    record.state !== undefined ||
    ctx.mustBe("stopped before deciding retention"),
);
export type WorkflowRunRecord = typeof WorkflowRunRecord.infer;

function recordPath(
  runtime: NormalizedStorageRuntime,
  dataDir: string,
  runId: string,
): string {
  return runtime.path.join(
    dataDir,
    "workflow-runs",
    runId,
    WORKFLOW_RUN_RECORD_FILENAME,
  );
}

// Source updates, lifecycle marks and deletion share the record's read/write
// boundary. Atomic rename alone cannot protect a read-modify-write from a
// concurrent writer. Different runtimes and deployments keep independent queues.
const recordOperationsByRuntime = new WeakMap<
  NormalizedStorageRuntime,
  Map<string, Promise<void>>
>();

function recordOperationsFor(
  runtime: NormalizedStorageRuntime,
): Map<string, Promise<void>> {
  let ops = recordOperationsByRuntime.get(runtime);
  if (ops === undefined) {
    ops = new Map();
    recordOperationsByRuntime.set(runtime, ops);
  }
  return ops;
}

/**
 * Serialize an operation with this process's mutations of a deployment record.
 * The callback receives the record's absolute path in `runtime` and must not
 * acquire the same record queue again.
 */
export async function withWorkflowRunRecord<T>(
  runtime: NormalizedStorageRuntime,
  dataDir: string,
  runId: string,
  operation: (path: string) => Promise<T>,
): Promise<T> {
  const recordOperations = recordOperationsFor(runtime);
  const path = runtime.path.resolve(recordPath(runtime, dataDir, runId));
  const previous = recordOperations.get(path) ?? Promise.resolve();
  const result = previous.then(() => operation(path));
  const tail = result.then(
    () => undefined,
    () => undefined,
  );
  recordOperations.set(path, tail);
  try {
    return await result;
  } finally {
    if (recordOperations.get(path) === tail) recordOperations.delete(path);
  }
}

// The AAD column binding a credential's sealed secret to its id, so a ciphertext
// cannot be swapped between credentials (or between runs) and still decrypt.
function credentialSecretColumn(credentialId: string): string {
  return `credential:${credentialId}:secret`;
}

// Transform each credential material's `secret` in the delivery under
// `transform` (encrypt on write, decrypt on scan), binding each to its run and
// credential. The non-secret fields -- each material's `credentialId`/
// `providerKey`/`origin` and the whole `bindings` array -- ride in the clear.
// Returns a fresh delivery so the caller's in-memory record is not mutated. A
// decrypt failure (a rotated/wrong key or a tampered blob) throws, which the
// scan caller treats as record corruption and soft-skips the whole run.
async function transformDeliveryMaterials(
  delivery: CredentialDelivery,
  runId: string,
  transform: (secret: string, aad: string) => Promise<string>,
): Promise<CredentialDelivery> {
  return {
    bindings: delivery.bindings,
    materials: await Promise.all(
      delivery.materials.map(async (material) => ({
        ...material,
        secret: await transform(
          material.secret,
          credentialAad(runId, credentialSecretColumn(material.credentialId)),
        ),
      })),
    ),
  };
}

/**
 * Persist the initial run record before the child starts or resumes any run.
 * Idempotent: it overwrites any existing record for the same run.
 *
 * Every credential secret in the run's `credentials` cell -- inference and
 * binding alike -- is sealed under the sidecar `cipher` before it touches disk,
 * so the record carries ciphertext (version 2). The `sources`/`bodySources`
 * config is non-secret (each references a credential by id) and rides in the
 * clear.
 */
export async function writeWorkflowRunRecord(
  runtime: NormalizedStorageRuntime,
  dataDir: string,
  runId: string,
  record: WorkflowRunRecord,
  cipher: CredentialCipher,
): Promise<void> {
  return withWorkflowRunRecord(runtime, dataDir, runId, async (path) => {
    await runtime.fs.mkdir(runtime.path.dirname(path), { recursive: true });
    const sealed: WorkflowRunRecord = {
      ...record,
      version: 2,
      ...(record.credentials !== undefined
        ? {
            credentials: await transformDeliveryMaterials(
              record.credentials,
              runId,
              (secret, aad) => cipher.encrypt(secret, aad),
            ),
          }
        : {}),
    };
    // Atomic + durable: this is the sole restore source for the run's credential
    // material, so an interrupted write must never expose a torn record the
    // boot scan would then skip. Owner-only (0o600): the sealed secrets are
    // ciphertext, but the record still names each source's provider/baseURL and
    // the deployment's identity, so it stays off a shared host's world-readable
    // set, matching the private-key writes elsewhere on the sidecar.
    await writeFileAtomicDurable(
      runtime,
      path,
      JSON.stringify(sealed, null, 2),
      { mode: 0o600 },
    );
    // Sync the containing links too: syncing the run directory alone does
    // not persist its creation inside workflow-runs or that directory's link.
    await syncPath(runtime, runtime.path.join(dataDir, "workflow-runs"));
    await syncPath(runtime, dataDir);
    await flushRuntime(runtime);
  });
}

async function readWorkflowRunRecord(
  runtime: NormalizedStorageRuntime,
  path: string,
  runId: string,
): Promise<WorkflowRunRecord | null> {
  let raw: string;
  try {
    raw = await runtime.fs.readTextFile(path);
  } catch (cause) {
    if (isENOENT(cause)) return null;
    throw cause;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (cause) {
    const reason = cause instanceof Error ? cause.message : String(cause);
    logger.warn`not updating workflow-runs/${runId}: ${WORKFLOW_RUN_RECORD_FILENAME} is not valid JSON: ${reason}`;
    return null;
  }
  const checked = WorkflowRunRecord(parsed);
  if (checked instanceof type.errors) {
    logger.warn`not updating workflow-runs/${runId}: ${WORKFLOW_RUN_RECORD_FILENAME} failed validation: ${checked.summary}`;
    return null;
  }
  return checked;
}

/**
 * Replace a run record's credential cell with `credentials`, sealed under the
 * sidecar `cipher`, so a restart restores the latest delivery the deployment
 * received instead of its deploy-time one. Keeps every other field, including
 * a concurrent stop mark. The whole cell is replaced, so a version-1 record
 * becomes version 2 with every secret sealed.
 */
export async function updateWorkflowRunRecordCredentials(
  runtime: NormalizedStorageRuntime,
  dataDir: string,
  runId: string,
  generation: number,
  credentials: CredentialDelivery,
  cipher: CredentialCipher,
): Promise<void> {
  return withWorkflowRunRecord(runtime, dataDir, runId, async (path) => {
    const record = await readWorkflowRunRecord(runtime, path, runId);
    if (record === null) {
      throw new Error(
        `Cannot update credentials for ${runId}: its deployment record is missing or invalid`,
      );
    }
    if (record.generation !== generation) {
      throw new Error(
        `Cannot update credentials for ${runId}: its deployment generation changed`,
      );
    }
    const sealed: WorkflowRunRecord = {
      ...record,
      version: 2,
      credentials: await transformDeliveryMaterials(
        credentials,
        runId,
        (secret, aad) => cipher.encrypt(secret, aad),
      ),
    };
    await writeFileAtomicDurable(
      runtime,
      path,
      JSON.stringify(sealed, null, 2),
      { mode: 0o600 },
    );
  });
}

/**
 * Mark a run's record with what became of its deployment, keeping the rest of
 * the record as it is, so a restart reports the deployment instead of spawning
 * it. Returns false when the run has no record the boot scan would accept: a
 * restart neither spawns nor reports such a record, so there is nothing to
 * mark, and refusing it would fail the undeploy that removes it.
 */
export async function markWorkflowRunRecord(
  runtime: NormalizedStorageRuntime,
  dataDir: string,
  runId: string,
  mark: {
    readonly state: "stopped" | "tearing-down";
    readonly error?: string;
    readonly retention?: DeploymentRetention;
  },
): Promise<boolean> {
  return withWorkflowRunRecord(runtime, dataDir, runId, async (path) => {
    const checked = await readWorkflowRunRecord(runtime, path, runId);
    if (checked === null) return false;
    const { error: _replaced, ...record } = checked;
    await writeFileAtomicDurable(
      runtime,
      path,
      JSON.stringify(
        {
          ...record,
          state: mark.state,
          ...(mark.retention !== undefined
            ? { retention: mark.retention }
            : {}),
          ...(mark.error !== undefined ? { error: mark.error } : {}),
        },
        null,
        2,
      ),
      { mode: 0o600 },
    );
    return true;
  });
}

/**
 * Record a live deployment's child as in standby, or clear it with `null`.
 * Returns false when the boot scan would not accept the run's record.
 */
export async function markWorkflowRunRecordInStandby(
  runtime: NormalizedStorageRuntime,
  dataDir: string,
  runId: string,
  standby: RecordedStandby | null,
): Promise<boolean> {
  return withWorkflowRunRecord(runtime, dataDir, runId, async (path) => {
    const checked = await readWorkflowRunRecord(runtime, path, runId);
    if (checked === null) return false;
    const { standby: _replaced, ...record } = checked;
    await writeFileAtomicDurable(
      runtime,
      path,
      JSON.stringify(
        standby === null ? record : { ...record, standby },
        null,
        2,
      ),
      { mode: 0o600 },
    );
    return true;
  });
}

/**
 * Remove a run record. Called on a soft-failed deploy so a never-completed
 * run is not restored on the next boot; undeploy removes the record together
 * with the run repository. A missing record is not an error, but its removal
 * must be durable before the caller releases the deployment's reservation.
 */
export async function deleteWorkflowRunRecord(
  runtime: NormalizedStorageRuntime,
  dataDir: string,
  runId: string,
): Promise<void> {
  return withWorkflowRunRecord(runtime, dataDir, runId, async (path) => {
    await removeFileAtomicDurable(runtime, path);
  });
}

/** A restorable run: its directory-derived id plus the validated record. */
export interface ScannedWorkflowRun {
  /** The `workflow-runs/<runId>` directory name the record was found under. */
  runId: string;
  record: WorkflowRunRecord;
}

/**
 * Enumerate the persisted run records under `workflow-runs/` so a boot-time
 * restore can re-establish each run. Soft-fails per record: a missing
 * `deployment.json`, unparseable JSON, or a record that fails schema
 * validation is logged and skipped rather than wedging the whole boot. I/O
 * and directory-sync failures abort the inventory: skipping an unconfirmed
 * record write or deletion would make its capacity unsafe to reuse.
 * An absent `workflow-runs/` directory is legitimate on first boot and yields
 * an empty list. Before returning, sync the observed inventory: a previous process
 * may have changed a record or removed a directory without completing its
 * directory sync, and the new process must not reuse that capacity yet.
 *
 * The returned `runId` is the directory name; the caller cross-checks it
 * against the record's own address before trusting it.
 */
export async function scanWorkflowRunRecords(
  runtime: NormalizedStorageRuntime,
  dataDir: string,
  cipher: CredentialCipher,
): Promise<ScannedWorkflowRun[]> {
  const runsDir = runtime.path.join(dataDir, "workflow-runs");
  let names: string[];
  try {
    names = await runtime.fs.readdir(runsDir);
  } catch (cause) {
    if (isENOENT(cause)) {
      // On a flush-only runtime without `sync`, `syncPath` is a no-op, so
      // check `dataDir` directly before treating an absent `workflow-runs/`
      // as a clean first boot.
      const dataDirStat = await runtime.fs.stat(dataDir);
      if (!dataDirStat.isDirectory()) {
        throw new Error(
          `scanWorkflowRunRecords: dataDir ${JSON.stringify(dataDir)} is not a directory`,
        );
      }
      await syncPath(runtime, dataDir);
      await flushRuntime(runtime);
      return [];
    }
    throw cause;
  }

  const scanned: ScannedWorkflowRun[] = [];
  for (const runId of names.sort((a, b) => a.localeCompare(b, "en"))) {
    // A run lives in a directory; a symlink or a stray file is not one.
    if (
      !(await runtime.fs.lstat(runtime.path.join(runsDir, runId))).isDirectory()
    ) {
      continue;
    }
    const path = recordPath(runtime, dataDir, runId);
    // This also commits an absent record's unlink before the scan skips it.
    await syncPath(runtime, runtime.path.dirname(path));

    let raw: string;
    try {
      raw = await runtime.fs.readTextFile(path);
    } catch (cause) {
      // A run directory with no record: a crash between mkdir and the record
      // write, or a run whose record was already reclaimed. Nothing to
      // restore from -- skip.
      if (isENOENT(cause)) {
        logger.warn`skipping workflow-runs/${runId}: no ${WORKFLOW_RUN_RECORD_FILENAME} to restore from`;
        continue;
      }
      throw cause;
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(raw);
    } catch (cause) {
      const reason = cause instanceof Error ? cause.message : String(cause);
      logger.warn`skipping workflow-runs/${runId}: ${WORKFLOW_RUN_RECORD_FILENAME} is not valid JSON: ${reason}`;
      continue;
    }

    const record = WorkflowRunRecord(parsed);
    if (record instanceof type.errors) {
      logger.warn`skipping workflow-runs/${runId}: ${WORKFLOW_RUN_RECORD_FILENAME} failed validation: ${record.summary}`;
      continue;
    }
    // A version-2 record seals every credential secret in its `credentials`
    // cell; unseal them under the sidecar cipher for the restored run. A decrypt
    // failure -- a rotated/wrong key or a tampered blob -- is treated as
    // corruption: log and soft-skip the WHOLE run so one undecryptable run does
    // not wedge the boot scan (the deployment is left unrestored and
    // unreported, so the Hub fails it, as it does for any other corrupt
    // record). A record with no `credentials` cell (a deployment that binds
    // none) needs no unseal.
    let restored = record;
    if (record.version === 2 && record.credentials !== undefined) {
      try {
        restored = {
          ...record,
          credentials: await transformDeliveryMaterials(
            record.credentials,
            runId,
            (secret, aad) => cipher.decrypt(secret, aad),
          ),
        };
      } catch (cause) {
        const reason = cause instanceof Error ? cause.message : String(cause);
        logger.warn`skipping workflow-runs/${runId}: sealed credential decrypt failed: ${reason}`;
        continue;
      }
    }
    scanned.push({ runId, record: restored });
  }
  await syncPath(runtime, runsDir);
  await syncPath(runtime, dataDir);
  await flushRuntime(runtime);
  return scanned;
}
