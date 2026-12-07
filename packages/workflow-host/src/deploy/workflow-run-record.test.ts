import { describe, test, expect, spyOn } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { type } from "arktype";
import { createEnvKeyCredentialCipher } from "@intx/crypto";
import type { CredentialDelivery } from "@intx/types/credential-delivery";
import * as atomicWrite from "@intx/storage-isogit";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";
import { createRootedStorageRuntime } from "@intx/storage-isogit/testing";
import { TEST_DEFINITION } from "@intx/workflow-host/testing";

import {
  WorkflowRunRecord,
  writeWorkflowRunRecord,
  deleteWorkflowRunRecord,
  markWorkflowRunRecord,
  markWorkflowRunRecordInStandby,
  updateWorkflowRunRecordCredentials,
  withWorkflowRunRecord,
  scanWorkflowRunRecords,
} from "./workflow-run-record";

// Real ciphers (not a noop) so the tests exercise actual seal/unseal. A second
// cipher under a different key drives the decrypt-failure path (a rotated
// sidecar key).
const CIPHER = createEnvKeyCredentialCipher(new Uint8Array(32).fill(1));
const OTHER_KEY_CIPHER = createEnvKeyCredentialCipher(
  new Uint8Array(32).fill(2),
);

const recordRuntime = atomicWrite.normalizeRuntime(createNodeStorageRuntime());

async function makeDataDir(): Promise<string> {
  return fs.mkdtemp(path.join(os.tmpdir(), "wdr-"));
}

function recordPath(dataDir: string, anchorRunId: string): string {
  return path.join(dataDir, "workflow-runs", anchorRunId, "deployment.json");
}

async function fileExists(p: string): Promise<boolean> {
  try {
    await fs.access(p);
    return true;
  } catch {
    return false;
  }
}

function holdRecordWrite(file: string) {
  const entered = Promise.withResolvers<undefined>();
  const release = Promise.withResolvers<undefined>();
  const write = atomicWrite.writeFileAtomicDurable;
  let held = false;
  const spy = spyOn(atomicWrite, "writeFileAtomicDurable").mockImplementation(
    async (runtime, path, contents, options) => {
      if (!held && path === file) {
        held = true;
        entered.resolve(undefined);
        await release.promise;
      }
      await write(runtime, path, contents, options);
    },
  );
  return {
    entered: entered.promise,
    release: () => release.resolve(undefined),
    spy,
  };
}

/** Read the raw on-disk record (still sealed) and validate its schema shape. */
async function readRawRecord(
  dataDir: string,
  anchorRunId: string,
): Promise<WorkflowRunRecord> {
  const raw = await fs.readFile(recordPath(dataDir, anchorRunId), "utf8");
  const parsed = WorkflowRunRecord(JSON.parse(raw));
  if (parsed instanceof type.errors) {
    throw new Error(`record failed validation: ${parsed.summary}`);
  }
  return parsed;
}

/** Build a credential-material cell (no bindings) from id -> secret. */
function deliveryOf(materials: Record<string, string>): CredentialDelivery {
  return {
    bindings: [],
    materials: Object.entries(materials).map(([credentialId, secret]) => ({
      credentialId,
      providerKey: "anthropic",
      origin: "https://api.example/anthropic",
      secret,
    })),
  };
}

// Fixtures are the unified format: `sources`/`bodySources` are non-secret config
// carrying a `credentialId` per source, and every secret lives in `credentials`
// (the material cell), sealed to ciphertext on disk by `writeWorkflowRunRecord`
// and unsealed on read by `scanWorkflowRunRecords`.
const SINGLE_STEP: WorkflowRunRecord = {
  version: 2,
  agentAddress: "run_abc123@tenant.example",
  generation: 1,
  definitionId: "wf_abc123",
  sources: {
    "step-1": [
      {
        id: "anthropic:mock",
        provider: "anthropic",
        baseURL: "https://api.example/anthropic",
        credentialId: "cred-x",
        model: "claude-mock",
      },
    ],
  },
  credentials: deliveryOf({ "cred-x": "sk-x" }),
  sessionId: "ses_1",
  // Source-ref is the only lineage: every record carries the pin + approved
  // hash the restore re-verifies the re-materialized closure against.
  approvedWireHash: "d".repeat(64),
  lineage: "source-ref",
  sourceRef: {
    source: { kind: "registry", registry: "npm" },
    closure: {
      schemaVersion: "1",
      topLevel: [{ name: "@x/wf", version: "1.0.0" }],
      entries: [],
    },
  },
};

// A multi-step deployment may carry no session id.
const MULTI_STEP: WorkflowRunRecord = {
  version: 2,
  agentAddress: "run_xyz@tenant.example",
  generation: 1,
  definitionId: "wf_xyz",
  sources: {
    plan: [
      {
        id: "anthropic:mock",
        provider: "anthropic",
        baseURL: "https://api.example/anthropic",
        credentialId: "cred-y",
        model: "claude-mock",
      },
    ],
    execute: [
      {
        id: "openai:mock",
        provider: "openai",
        baseURL: "https://api.example/openai",
        credentialId: "cred-z",
        model: "gpt-mock",
      },
    ],
  },
  credentials: deliveryOf({ "cred-y": "sk-y", "cred-z": "sk-z" }),
  approvedWireHash: "e".repeat(64),
  lineage: "source-ref",
  sourceRef: {
    source: { kind: "registry", registry: "npm" },
    closure: {
      schemaVersion: "1",
      topLevel: [{ name: "@x/wf-multi", version: "2.0.0" }],
      entries: [],
    },
  },
};

// A source-ref deployment: the record schema's discriminated union REQUIRES
// a sourceRef pin (source + closure) + approvedWireHash for lineage
// "source-ref".
const SOURCE_REF: WorkflowRunRecord = {
  version: 2,
  agentAddress: "ins_dep_src@tenant.example",
  generation: 1,
  definitionId: "wf_src",
  sources: {
    "step-1": [
      {
        id: "anthropic:mock",
        provider: "anthropic",
        baseURL: "https://api.example/anthropic",
        credentialId: "cred-s",
        model: "claude-mock",
      },
    ],
  },
  credentials: deliveryOf({ "cred-s": "sk-s" }),
  approvedWireHash: "c".repeat(64),
  lineage: "source-ref",
  sourceRef: {
    source: { kind: "registry", registry: "npm" },
    closure: {
      schemaVersion: "1",
      // The workflow-definition package is the single top-level pin the sidecar
      // re-materializes; its transitive deps would ride `entries`.
      topLevel: [{ name: "@x/wf", version: "1.0.0" }],
      entries: [],
    },
  },
};

// A deployment that spawns bodies (an onTrigger section and a childWorkflow
// child): the top-level `sources` plus a `bodySources` table keyed by each
// body's definition id, and one `credentials` cell backing every source's
// `credentialId` -- top-level and per-body alike.
const WITH_BODIES: WorkflowRunRecord = {
  version: 2,
  agentAddress: "ins_dep_bodies@tenant.example",
  generation: 1,
  definitionId: "wf_bodies",
  sources: {
    "step-1": [
      {
        id: "anthropic:mock",
        provider: "anthropic",
        baseURL: "https://api.example/anthropic",
        credentialId: "cred-top",
        model: "claude-mock",
      },
    ],
  },
  bodySources: {
    "wf_bodies:onTrigger:0": {
      "body-step": [
        {
          id: "anthropic:mock",
          provider: "anthropic",
          baseURL: "https://api.example/anthropic",
          credentialId: "cred-body-a",
          model: "claude-mock",
        },
      ],
    },
    "wf_bodies:child:handler": {
      plan: [
        {
          id: "openai:mock",
          provider: "openai",
          baseURL: "https://api.example/openai",
          credentialId: "cred-body-b",
          model: "gpt-mock",
        },
      ],
    },
  },
  credentials: deliveryOf({
    "cred-top": "sk-top",
    "cred-body-a": "sk-body-a",
    "cred-body-b": "sk-body-b",
  }),
  approvedWireHash: "f".repeat(64),
  lineage: "source-ref",
  sourceRef: {
    source: { kind: "registry", registry: "npm" },
    closure: {
      schemaVersion: "1",
      topLevel: [{ name: "@x/wf", version: "1.0.0" }],
      entries: [],
    },
  },
};

// A record write whose directory sync failed: readers see the new record,
// and the write reports that it may not survive a restart.
function uncertainReplacement(failure: Error) {
  return { name: "UncertainFileReplacementError", cause: failure };
}

// A record removal whose directory sync failed: readers no longer see the
// record, and the removal reports that it may not survive a restart.
function uncertainRemoval(failure: Error) {
  return { name: "UncertainFileRemovalError", cause: failure };
}
describe("workflow run record store", () => {
  test("initial persistence waits for the directory links and retries their failed sync", async () => {
    const dataDir = await makeDataDir();
    const runId = "directory-links";
    const runDirectory = path.dirname(recordPath(dataDir, runId));
    const runsDirectory = path.dirname(runDirectory);
    const directories: string[] = [];
    const failure = new Error("workflow-runs directory sync failed");
    let fail = true;
    const open = fs.open;
    const spy = spyOn(fs, "open").mockImplementation(
      async (target, flags, mode) => {
        const handle = await open(target, flags, mode);
        // The temp file is synced through a read handle too; only the
        // directory syncs are under test.
        if (flags === "r" && !String(target).includes(".tmp.")) {
          directories.push(String(target));
          if (target === runsDirectory && fail) {
            spyOn(handle, "sync").mockRejectedValue(failure);
          }
        }
        return handle;
      },
    );
    try {
      await expect(
        writeWorkflowRunRecord(
          recordRuntime,
          dataDir,
          runId,
          SINGLE_STEP,
          CIPHER,
        ),
      ).rejects.toBe(failure);
      expect(directories).toEqual([runDirectory, runsDirectory]);
      fail = false;
      directories.length = 0;
      await writeWorkflowRunRecord(
        recordRuntime,
        dataDir,
        runId,
        SINGLE_STEP,
        CIPHER,
      );
      expect(directories).toEqual([runDirectory, runsDirectory, dataDir]);
    } finally {
      spy.mockRestore();
      await fs.rm(dataDir, { recursive: true, force: true });
    }
  });

  for (const mutation of ["stopped", "retention", "deletion"] as const) {
    test(`${mutation} does not complete when its directory sync fails`, async () => {
      const dataDir = await makeDataDir();
      const runId = `durable-${mutation}`;
      await writeWorkflowRunRecord(
        recordRuntime,
        dataDir,
        runId,
        SINGLE_STEP,
        CIPHER,
      );
      const directory = path.dirname(recordPath(dataDir, runId));
      const failure = new Error("directory sync failed");
      const open = fs.open;
      const spy = spyOn(fs, "open").mockImplementation(
        async (target, flags, mode) => {
          const handle = await open(target, flags, mode);
          if (target === directory) {
            spyOn(handle, "sync").mockRejectedValue(failure);
          }
          return handle;
        },
      );
      try {
        switch (mutation) {
          case "stopped":
            await expect(
              markWorkflowRunRecord(recordRuntime, dataDir, runId, {
                state: "stopped",
              }),
            ).rejects.toMatchObject(uncertainReplacement(failure));
            break;
          case "retention":
            await expect(
              markWorkflowRunRecord(recordRuntime, dataDir, runId, {
                state: "stopped",
                retention: "kept",
              }),
            ).rejects.toMatchObject(uncertainReplacement(failure));
            break;
          case "deletion":
            await expect(
              deleteWorkflowRunRecord(recordRuntime, dataDir, runId),
            ).rejects.toMatchObject(uncertainRemoval(failure));
            break;
        }
      } finally {
        spy.mockRestore();
        await fs.rm(dataDir, { recursive: true, force: true });
      }
    });
  }

  test("seal/unseal round-trips a source-ref record through disk", async () => {
    const dataDir = await makeDataDir();
    const anchorRunId = "src-tenant-example";
    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      anchorRunId,
      SOURCE_REF,
      CIPHER,
    );

    // The scan unseals the credential cell, so the restored record matches the
    // original.
    const scanned = await scanWorkflowRunRecords(
      recordRuntime,
      dataDir,
      CIPHER,
    );
    expect(scanned.map((s) => s.record)).toEqual([SOURCE_REF]);

    await fs.rm(dataDir, { recursive: true, force: true });
  });

  test("a data dir that does not exist fails the scan instead of reading as a first boot", async () => {
    const root = await makeDataDir();
    try {
      const runtime = atomicWrite.normalizeRuntime(
        createRootedStorageRuntime(root),
      );
      const dataDir = `/intx-missing-${crypto.randomUUID()}`;

      await expect(
        scanWorkflowRunRecords(runtime, dataDir, CIPHER),
      ).rejects.toMatchObject({ code: "ENOENT" });
    } finally {
      await fs.rm(root, { recursive: true, force: true });
    }
  });

  test("keeps the record in the runtime the run's repository lives in", async () => {
    const root = await makeDataDir();
    const runtime = atomicWrite.normalizeRuntime(
      createRootedStorageRuntime(root),
    );
    const dataDir = `/intx-record-${crypto.randomUUID()}`;
    const anchorRunId = "src-rooted";
    try {
      await writeWorkflowRunRecord(
        runtime,
        dataDir,
        anchorRunId,
        SOURCE_REF,
        CIPHER,
      );
      expect(
        await markWorkflowRunRecord(runtime, dataDir, anchorRunId, {
          state: "stopped",
        }),
      ).toBe(true);

      expect(
        await fileExists(path.join(root, recordPath(dataDir, anchorRunId))),
      ).toBe(true);
      expect(await fileExists(dataDir)).toBe(false);
      const scanned = await scanWorkflowRunRecords(runtime, dataDir, CIPHER);
      expect(scanned.map((s) => [s.runId, s.record.state])).toEqual([
        [anchorRunId, "stopped"],
      ]);

      await deleteWorkflowRunRecord(runtime, dataDir, anchorRunId);
      expect(await scanWorkflowRunRecords(runtime, dataDir, CIPHER)).toEqual(
        [],
      );
    } finally {
      await fs.rm(root, { recursive: true, force: true });
    }
  });

  test("seals each credential secret at rest and unseals it on scan", async () => {
    const dataDir = await makeDataDir();
    const anchorRunId = "abc123-tenant-example";
    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      anchorRunId,
      SINGLE_STEP,
      CIPHER,
    );

    // The record embeds credential secrets (sealed) plus the deployment's
    // identity, so it must not be group/world readable on a shared host.
    const stat = await fs.stat(recordPath(dataDir, anchorRunId));
    expect(stat.mode & 0o077).toBe(0);

    // On disk the record is version 2 and each material's secret is ciphertext
    // -- NOT the plaintext the caller handed in. The source config carries only
    // the non-secret `credentialId`.
    const onDisk = await readRawRecord(dataDir, anchorRunId);
    expect(onDisk.version).toBe(2);
    expect(onDisk.sources["step-1"]?.[0]?.credentialId).toBe("cred-x");
    const sealedSecret = onDisk.credentials?.materials[0]?.secret;
    expect(typeof sealedSecret).toBe("string");
    expect(sealedSecret).not.toBe("sk-x");

    // The scan unseals it back to the plaintext for the restored run.
    const scanned = await scanWorkflowRunRecords(
      recordRuntime,
      dataDir,
      CIPHER,
    );
    expect(scanned[0]?.record.credentials?.materials[0]?.secret).toBe("sk-x");

    await fs.rm(dataDir, { recursive: true, force: true });
  });

  test("seals every credential in the cell, top-level and per-body alike", async () => {
    const dataDir = await makeDataDir();
    const anchorRunId = "bodies-tenant-example";
    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      anchorRunId,
      WITH_BODIES,
      CIPHER,
    );

    // On disk every material secret is ciphertext, distinct from its plaintext,
    // and the AAD is namespaced by credential id so two materials never seal to
    // the same ciphertext even were their plaintext to match.
    const onDisk = await readRawRecord(dataDir, anchorRunId);
    const sealed = new Map(
      (onDisk.credentials?.materials ?? []).map((m) => [
        m.credentialId,
        m.secret,
      ]),
    );
    expect(sealed.get("cred-top")).not.toBe("sk-top");
    expect(sealed.get("cred-body-a")).not.toBe("sk-body-a");
    expect(sealed.get("cred-body-b")).not.toBe("sk-body-b");
    expect(new Set(sealed.values()).size).toBe(3);

    // The scan unseals the whole cell back to the plaintext the caller handed in.
    const scanned = await scanWorkflowRunRecords(
      recordRuntime,
      dataDir,
      CIPHER,
    );
    expect(scanned).toEqual([{ runId: anchorRunId, record: WITH_BODIES }]);

    await fs.rm(dataDir, { recursive: true, force: true });
  });

  test("soft-skips a credential decrypt failure, dropping the whole run", async () => {
    const dataDir = await makeDataDir();
    const anchorRunId = "bodies-corrupt-example";
    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      anchorRunId,
      WITH_BODIES,
      CIPHER,
    );

    // Corrupt ONE material's sealed secret in place under the correct key. The
    // other materials are intact, so this isolates a single-credential decrypt
    // failure: the whole run is dropped rather than half-restored.
    const onDisk = await readRawRecord(dataDir, anchorRunId);
    const material = onDisk.credentials?.materials[0];
    if (material === undefined) {
      throw new Error("fixture is missing a material to corrupt");
    }
    material.secret = "not-a-valid-ciphertext";
    await fs.writeFile(
      recordPath(dataDir, anchorRunId),
      JSON.stringify(onDisk, null, 2),
      "utf8",
    );

    const scanned = await scanWorkflowRunRecords(
      recordRuntime,
      dataDir,
      CIPHER,
    );
    expect(scanned).toEqual([]);

    await fs.rm(dataDir, { recursive: true, force: true });
  });

  test("round-trips a record with the optional fields absent (multi-step)", async () => {
    const dataDir = await makeDataDir();
    const anchorRunId = "run_xyz-tenant-example";
    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      anchorRunId,
      MULTI_STEP,
      CIPHER,
    );

    const scanned = await scanWorkflowRunRecords(
      recordRuntime,
      dataDir,
      CIPHER,
    );
    const restored = scanned[0]?.record;
    expect(restored).toEqual(MULTI_STEP);
    expect(restored !== undefined && "sessionId" in restored).toBe(false);

    await fs.rm(dataDir, { recursive: true, force: true });
  });

  test("round-trips a record that binds no credentials", async () => {
    const dataDir = await makeDataDir();
    const anchorRunId = "no-creds-1";
    // A deployment whose sources need no secret carries no `credentials` cell;
    // the write seals nothing and the scan unseals nothing.
    const { credentials: _omit, ...noCreds } = SOURCE_REF;
    void _omit;
    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      anchorRunId,
      noCreds,
      CIPHER,
    );

    const scanned = await scanWorkflowRunRecords(
      recordRuntime,
      dataDir,
      CIPHER,
    );
    const restored = scanned[0]?.record;
    expect(restored).toEqual(noCreds);
    expect(restored !== undefined && "credentials" in restored).toBe(false);

    await fs.rm(dataDir, { recursive: true, force: true });
  });

  test("rejects a source-ref record missing sourceRef / a pin half / approvedWireHash", () => {
    // The whole safety argument for deleting the restore loop's hand-rolled
    // source-ref guard is that the union rejects EVERY malformed source-ref
    // record at the scan boundary -- so check each required piece on its own,
    // not just the all-missing shape (a future combinator swap could keep
    // all-missing rejecting while silently admitting a partial record). The
    // `SourceRefPin` co-requires its `source` + `closure`, so a half-populated
    // pin must be rejected too, not just an absent one.
    const rejects = (r: unknown): boolean =>
      WorkflowRunRecord(r) instanceof type.errors;

    const base = {
      version: 2,
      agentAddress: "ins_dep_bad@tenant.example",
      generation: 1,
      definitionId: "wf_bad",
      sources: SOURCE_REF.sources,
      lineage: "source-ref",
    };
    const source = { kind: "registry", registry: "npm" };
    const closure = { schemaVersion: "1", topLevel: [], entries: [] };
    const sourceRef = { source, closure };
    const approvedWireHash = "c".repeat(64);

    // Both required pieces (sourceRef, approvedWireHash) missing.
    expect(rejects(base)).toBe(true);
    // The pin present but no hash, and the hash present but no pin -- each is
    // individually insufficient for a valid source-ref record.
    expect(rejects({ ...base, sourceRef })).toBe(true);
    expect(rejects({ ...base, approvedWireHash })).toBe(true);
    // A half-populated pin (only one of source/closure) is rejected by the
    // pin's own co-requirement, even alongside a valid hash.
    expect(rejects({ ...base, sourceRef: { source }, approvedWireHash })).toBe(
      true,
    );
    expect(rejects({ ...base, sourceRef: { closure }, approvedWireHash })).toBe(
      true,
    );
    // Full pin + hash -> accepted.
    expect(rejects({ ...base, sourceRef, approvedWireHash })).toBe(false);
  });

  test("overwriting a record leaves the new one and no temp orphan", async () => {
    const dataDir = await makeDataDir();
    const anchorRunId = "overwritten-1";

    // A second write for the same run replaces the existing record. The
    // atomic write must replace it cleanly, leaving only the record and
    // no `.tmp` staging file behind.
    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      anchorRunId,
      SINGLE_STEP,
      CIPHER,
    );
    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      anchorRunId,
      MULTI_STEP,
      CIPHER,
    );

    const dir = path.join(dataDir, "workflow-runs", anchorRunId);
    expect(await fs.readdir(dir)).toEqual(["deployment.json"]);

    const scanned = await scanWorkflowRunRecords(
      recordRuntime,
      dataDir,
      CIPHER,
    );
    expect(scanned.map((s) => s.record)).toEqual([MULTI_STEP]);

    await fs.rm(dataDir, { recursive: true, force: true });
  });

  test("delete removes the record and is a no-op when absent", async () => {
    const dataDir = await makeDataDir();
    const anchorRunId = "gone-1";

    // No-op when the record was never written.
    await deleteWorkflowRunRecord(recordRuntime, dataDir, anchorRunId);

    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      anchorRunId,
      SINGLE_STEP,
      CIPHER,
    );
    expect(await fileExists(recordPath(dataDir, anchorRunId))).toBe(true);

    await deleteWorkflowRunRecord(recordRuntime, dataDir, anchorRunId);
    expect(await fileExists(recordPath(dataDir, anchorRunId))).toBe(false);

    await fs.rm(dataDir, { recursive: true, force: true });
  });
  test("marking keeps the rest of the record, sealed secrets included, and scans back", async () => {
    const dataDir = await makeDataDir();
    const anchorRunId = "marked-1";
    expect(
      await markWorkflowRunRecord(recordRuntime, dataDir, anchorRunId, {
        state: "stopped",
      }),
    ).toBe(false);

    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      anchorRunId,
      SINGLE_STEP,
      CIPHER,
    );
    expect(
      await markWorkflowRunRecord(recordRuntime, dataDir, anchorRunId, {
        state: "stopped",
        error: "The child ended itself",
      }),
    ).toBe(true);
    expect(
      await scanWorkflowRunRecords(recordRuntime, dataDir, CIPHER),
    ).toEqual([
      {
        runId: anchorRunId,
        record: {
          ...SINGLE_STEP,
          state: "stopped",
          error: "The child ended itself",
        },
      },
    ]);

    // A later mark replaces the state and drops an error it does not carry.
    await markWorkflowRunRecord(recordRuntime, dataDir, anchorRunId, {
      state: "tearing-down",
    });
    expect(
      await scanWorkflowRunRecords(recordRuntime, dataDir, CIPHER),
    ).toEqual([
      { runId: anchorRunId, record: { ...SINGLE_STEP, state: "tearing-down" } },
    ]);

    await fs.rm(dataDir, { recursive: true, force: true });
  });

  test.each(["credentials", "stop"])(
    "concurrent credentials and stop updates preserve both when %s starts first",
    async (first) => {
      const dataDir = await makeDataDir();
      const runId = "concurrent-record";
      await writeWorkflowRunRecord(
        recordRuntime,
        dataDir,
        runId,
        SINGLE_STEP,
        CIPHER,
      );
      await writeWorkflowRunRecord(
        recordRuntime,
        dataDir,
        "independent",
        SINGLE_STEP,
        CIPHER,
      );
      const later = deliveryOf({ "cred-x": "sk-x2" });
      const held = holdRecordWrite(recordPath(dataDir, runId));
      const update = () =>
        updateWorkflowRunRecordCredentials(
          recordRuntime,
          dataDir,
          runId,
          SINGLE_STEP.generation,
          later,
          CIPHER,
        );
      const mark = () =>
        markWorkflowRunRecord(recordRuntime, dataDir, runId, {
          state: "stopped",
          error: "The child ended itself",
        });
      const leading = first === "credentials" ? update() : mark();
      void leading.catch(() => undefined);
      let following: Promise<unknown> | undefined;
      try {
        await Promise.race([
          held.entered,
          leading.then(() => {
            throw new Error("Record write was not intercepted");
          }),
        ]);
        following = first === "credentials" ? mark() : update();
        void following.catch(() => undefined);
        // One blocked record must not stall a different deployment.
        await updateWorkflowRunRecordCredentials(
          recordRuntime,
          dataDir,
          "independent",
          SINGLE_STEP.generation,
          later,
          CIPHER,
        );
        held.release();
        await Promise.all([leading, following]);
        const scanned = await scanWorkflowRunRecords(
          recordRuntime,
          dataDir,
          CIPHER,
        );
        expect(scanned.find((entry) => entry.runId === runId)?.record).toEqual({
          ...SINGLE_STEP,
          state: "stopped",
          error: "The child ended itself",
          credentials: later,
        });
      } finally {
        held.release();
        await Promise.allSettled([leading, following]);
        held.spy.mockRestore();
        await fs.rm(dataDir, { recursive: true, force: true });
      }
    },
  );

  test("repository deletion waits for a marker and rejects later credentials updates", async () => {
    const dataDir = await makeDataDir();
    const runId = "deleting-record";
    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      runId,
      SINGLE_STEP,
      CIPHER,
    );
    const file = recordPath(dataDir, runId);
    const held = holdRecordWrite(file);
    const marking = markWorkflowRunRecord(recordRuntime, dataDir, runId, {
      state: "stopped",
    });
    void marking.catch(() => undefined);
    let deleting: Promise<void> | undefined;
    let updating: Promise<unknown> | undefined;
    try {
      await Promise.race([
        held.entered,
        marking.then(() => {
          throw new Error("Record write was not intercepted");
        }),
      ]);
      deleting = withWorkflowRunRecord(
        recordRuntime,
        dataDir,
        runId,
        async () => {
          expect((await readRawRecord(dataDir, runId)).state).toBe("stopped");
          await fs.rm(path.dirname(file), { recursive: true, force: true });
        },
      );
      void deleting.catch(() => undefined);
      updating = updateWorkflowRunRecordCredentials(
        recordRuntime,
        dataDir,
        runId,
        SINGLE_STEP.generation,
        deliveryOf({ "cred-x": "sk-x2" }),
        CIPHER,
      ).catch((error: unknown) => error);
      held.release();
      await Promise.all([marking, deleting]);
      expect(await updating).toMatchObject({
        message: expect.stringContaining("record is missing or invalid"),
      });
      expect(
        await markWorkflowRunRecord(recordRuntime, dataDir, runId, {
          state: "stopped",
        }),
      ).toBe(false);
      expect(await fileExists(path.dirname(file))).toBe(false);
    } finally {
      held.release();
      await Promise.allSettled([marking, deleting, updating]);
      held.spy.mockRestore();
      await fs.rm(dataDir, { recursive: true, force: true });
    }
  });

  test("a credentials update seals the latest delivery and a restore reads it", async () => {
    const dataDir = await makeDataDir();
    const runId = "credentials-update";
    try {
      await writeWorkflowRunRecord(
        recordRuntime,
        dataDir,
        runId,
        SINGLE_STEP,
        CIPHER,
      );
      await markWorkflowRunRecord(recordRuntime, dataDir, runId, {
        state: "tearing-down",
      });
      const later = deliveryOf({ "cred-x": "sk-x2", "hub:mail": "itx-token" });
      await updateWorkflowRunRecordCredentials(
        recordRuntime,
        dataDir,
        runId,
        SINGLE_STEP.generation,
        later,
        CIPHER,
      );

      // On disk every secret is sealed, and the other fields are kept.
      const raw = await readRawRecord(dataDir, runId);
      expect(raw.state).toBe("tearing-down");
      expect(raw.sources).toEqual(SINGLE_STEP.sources);
      const secrets = raw.credentials?.materials.map((m) => m.secret) ?? [];
      expect(secrets).toHaveLength(2);
      expect(secrets).not.toContain("sk-x2");
      expect(secrets).not.toContain("itx-token");

      const [scanned] = await scanWorkflowRunRecords(
        recordRuntime,
        dataDir,
        CIPHER,
      );
      expect(scanned?.record.credentials).toEqual(later);
    } finally {
      await fs.rm(dataDir, { recursive: true, force: true });
    }
  });

  test("a credentials update that revokes everything restores an empty cell", async () => {
    const dataDir = await makeDataDir();
    const runId = "credentials-revoked";
    try {
      await writeWorkflowRunRecord(
        recordRuntime,
        dataDir,
        runId,
        SINGLE_STEP,
        CIPHER,
      );
      const empty: CredentialDelivery = { bindings: [], materials: [] };
      await updateWorkflowRunRecordCredentials(
        recordRuntime,
        dataDir,
        runId,
        SINGLE_STEP.generation,
        empty,
        CIPHER,
      );
      const [scanned] = await scanWorkflowRunRecords(
        recordRuntime,
        dataDir,
        CIPHER,
      );
      expect(scanned?.record.credentials).toEqual(empty);
    } finally {
      await fs.rm(dataDir, { recursive: true, force: true });
    }
  });

  test("a credentials update makes a version-1 record a sealed version 2", async () => {
    const dataDir = await makeDataDir();
    const runId = "credentials-version-1";
    try {
      // A version-1 record keeps its credential secrets in plaintext.
      const file = recordPath(dataDir, runId);
      await fs.mkdir(path.dirname(file), { recursive: true });
      await fs.writeFile(file, JSON.stringify({ ...SINGLE_STEP, version: 1 }));
      const later = deliveryOf({ "cred-x": "sk-x2" });
      await updateWorkflowRunRecordCredentials(
        recordRuntime,
        dataDir,
        runId,
        SINGLE_STEP.generation,
        later,
        CIPHER,
      );

      const raw = await readRawRecord(dataDir, runId);
      expect(raw.version).toBe(2);
      expect(raw.credentials?.materials[0]?.secret).not.toBe("sk-x2");
      const [scanned] = await scanWorkflowRunRecords(
        recordRuntime,
        dataDir,
        CIPHER,
      );
      expect(scanned?.record.credentials).toEqual(later);
    } finally {
      await fs.rm(dataDir, { recursive: true, force: true });
    }
  });

  test("a stale credentials update leaves a newer generation intact", async () => {
    const dataDir = await makeDataDir();
    const runId = "credentials-stale";
    try {
      await writeWorkflowRunRecord(
        recordRuntime,
        dataDir,
        runId,
        SINGLE_STEP,
        CIPHER,
      );
      const original = await readRawRecord(dataDir, runId);
      await expect(
        updateWorkflowRunRecordCredentials(
          recordRuntime,
          dataDir,
          runId,
          SINGLE_STEP.generation - 1,
          deliveryOf({ "cred-x": "sk-stale" }),
          CIPHER,
        ),
      ).rejects.toThrow("generation changed");
      expect(await readRawRecord(dataDir, runId)).toEqual(original);
    } finally {
      await fs.rm(dataDir, { recursive: true, force: true });
    }
  });

  test("a standby mark keeps the rest of the record and clears without trace", async () => {
    const dataDir = await makeDataDir();
    const anchorRunId = "standby-1";
    const standby = {
      parked: [
        {
          runId: anchorRunId,
          correlationId: "corr-gate",
          parkKind: "approval" as const,
          snapshot: {
            name: "charge_card",
            description: "Charge the customer's card",
            inputSchema: { type: "object" },
            arguments: { amount: 100 },
          },
        },
        {
          runId: anchorRunId,
          correlationId: "corr-input",
          parkKind: "input" as const,
        },
      ],
      wakeAt: "2026-11-01T00:00:00.000Z",
      tip: "0123456789abcdef0123456789abcdef01234567",
      definition: TEST_DEFINITION,
    };
    expect(
      await markWorkflowRunRecordInStandby(
        recordRuntime,
        dataDir,
        anchorRunId,
        standby,
      ),
    ).toBe(false);

    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      anchorRunId,
      SINGLE_STEP,
      CIPHER,
    );
    expect(
      await markWorkflowRunRecordInStandby(
        recordRuntime,
        dataDir,
        anchorRunId,
        standby,
      ),
    ).toBe(true);
    expect(
      await scanWorkflowRunRecords(recordRuntime, dataDir, CIPHER),
    ).toEqual([{ runId: anchorRunId, record: { ...SINGLE_STEP, standby } }]);

    await markWorkflowRunRecordInStandby(
      recordRuntime,
      dataDir,
      anchorRunId,
      null,
    );
    expect(
      await scanWorkflowRunRecords(recordRuntime, dataDir, CIPHER),
    ).toEqual([{ runId: anchorRunId, record: SINGLE_STEP }]);
  });

  test("marking leaves a record the boot scan would skip as it is", async () => {
    const dataDir = await makeDataDir();
    const { generation: _dropped, ...withoutGeneration } = SINGLE_STEP;
    for (const [runId, contents] of [
      ["torn-1", "{ torn"],
      ["invalid-1", JSON.stringify(withoutGeneration)],
    ] as const) {
      const file = recordPath(dataDir, runId);
      await fs.mkdir(path.dirname(file), { recursive: true });
      await fs.writeFile(file, contents);

      expect(
        await markWorkflowRunRecord(recordRuntime, dataDir, runId, {
          state: "tearing-down",
        }),
      ).toBe(false);
      expect(await fs.readFile(file, "utf8")).toBe(contents);
    }
    expect(
      await scanWorkflowRunRecords(recordRuntime, dataDir, CIPHER),
    ).toEqual([]);

    await fs.rm(dataDir, { recursive: true, force: true });
  });
});

describe("scanWorkflowRunRecords", () => {
  for (const mutation of [
    "stopped",
    "retention",
    "record removal",
    "run removal",
  ] as const) {
    test(`a restart commits a visible ${mutation} whose previous directory sync failed`, async () => {
      const dataDir = await makeDataDir();
      const runId = "restart-durability";
      const file = recordPath(dataDir, runId);
      const runDirectory = path.dirname(file);
      const directory =
        mutation === "run removal" ? path.dirname(runDirectory) : runDirectory;
      await writeWorkflowRunRecord(
        recordRuntime,
        dataDir,
        runId,
        SINGLE_STEP,
        CIPHER,
      );
      const failure = new Error("directory sync failed");
      let fail = true;
      let syncAttempts = 0;
      const open = fs.open;
      const spy = spyOn(fs, "open").mockImplementation(
        async (target, flags, mode) => {
          const handle = await open(target, flags, mode);
          if (target === directory) {
            const sync = handle.sync.bind(handle);
            spyOn(handle, "sync").mockImplementation(async () => {
              syncAttempts++;
              if (fail) throw failure;
              await sync();
            });
          }
          return handle;
        },
      );
      try {
        switch (mutation) {
          case "stopped":
            await expect(
              markWorkflowRunRecord(recordRuntime, dataDir, runId, {
                state: "stopped",
              }),
            ).rejects.toMatchObject(uncertainReplacement(failure));
            break;
          case "retention":
            await expect(
              markWorkflowRunRecord(recordRuntime, dataDir, runId, {
                state: "stopped",
                retention: "kept",
              }),
            ).rejects.toMatchObject(uncertainReplacement(failure));
            expect((await readRawRecord(dataDir, runId)).retention).toBe(
              "kept",
            );
            break;
          case "record removal":
            await expect(
              deleteWorkflowRunRecord(recordRuntime, dataDir, runId),
            ).rejects.toMatchObject(uncertainRemoval(failure));
            expect(await fileExists(file)).toBe(false);
            break;
          case "run removal":
            await fs.rm(runDirectory, { recursive: true, force: true });
            await expect(
              atomicWrite.removeFileAtomicDurable(recordRuntime, file),
            ).rejects.toMatchObject(uncertainRemoval(failure));
            break;
        }
        // Startup reads visible disk state without the old process's held
        // reservations, so it must complete the failed sync before returning.
        await expect(
          scanWorkflowRunRecords(recordRuntime, dataDir, CIPHER),
        ).rejects.toBe(failure);
        fail = false;
        const scanned = await scanWorkflowRunRecords(
          recordRuntime,
          dataDir,
          CIPHER,
        );
        expect(syncAttempts).toBe(3);
        if (mutation === "stopped") {
          expect(scanned).toMatchObject([
            { runId, record: { state: "stopped" } },
          ]);
        } else if (mutation === "retention") {
          expect(scanned).toMatchObject([
            { runId, record: { state: "stopped", retention: "kept" } },
          ]);
        } else {
          expect(scanned).toEqual([]);
        }
      } finally {
        spy.mockRestore();
        await fs.rm(dataDir, { recursive: true, force: true });
      }
    });
  }

  test("returns an empty list when the workflow-runs directory is absent", async () => {
    const dataDir = await makeDataDir();
    // First boot: nothing has been deployed, so `workflow-runs/` does not
    // exist. That is the legitimate empty case, not an error.
    expect(
      await scanWorkflowRunRecords(recordRuntime, dataDir, CIPHER),
    ).toEqual([]);
    await fs.rm(dataDir, { recursive: true, force: true });
  });

  test("fails when dataDir is missing even on a flush-only runtime without sync", async () => {
    const parent = await makeDataDir();
    const missingDataDir = path.join(parent, "unmounted");
    const node = createNodeStorageRuntime();
    let flushes = 0;
    const flushOnly = atomicWrite.normalizeRuntime({
      fs: node.fs,
      path: node.path,
      rename: node.rename,
      flush: () => {
        flushes += 1;
        return Promise.resolve();
      },
    });
    try {
      await expect(
        scanWorkflowRunRecords(flushOnly, missingDataDir, CIPHER),
      ).rejects.toMatchObject({ code: "ENOENT" });
      expect(flushes).toBe(0);

      // Once dataDir exists with no workflow-runs/ yet, the flush-only
      // runtime treats it as an empty first boot and flushes.
      await fs.mkdir(missingDataDir);
      expect(
        await scanWorkflowRunRecords(flushOnly, missingDataDir, CIPHER),
      ).toEqual([]);
      expect(flushes).toBe(1);
    } finally {
      await fs.rm(parent, { recursive: true, force: true });
    }
  });

  test("returns every schema-valid record keyed by its directory name", async () => {
    const dataDir = await makeDataDir();
    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      "dep-a",
      SINGLE_STEP,
      CIPHER,
    );
    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      "dep-b",
      MULTI_STEP,
      CIPHER,
    );

    const scanned = await scanWorkflowRunRecords(
      recordRuntime,
      dataDir,
      CIPHER,
    );
    const byId = new Map(scanned.map((s) => [s.runId, s.record]));
    expect(byId.size).toBe(2);
    expect(byId.get("dep-a")).toEqual(SINGLE_STEP);
    expect(byId.get("dep-b")).toEqual(MULTI_STEP);

    await fs.rm(dataDir, { recursive: true, force: true });
  });

  test("soft-skips a record sealed under a different key", async () => {
    const dataDir = await makeDataDir();
    // A record whose credential cell was sealed under one key cannot be
    // unsealed under a rotated/wrong key: the whole run is dropped as
    // corruption, not half-restored.
    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      "wrong-key",
      SINGLE_STEP,
      CIPHER,
    );
    expect(
      await scanWorkflowRunRecords(recordRuntime, dataDir, OTHER_KEY_CIPHER),
    ).toEqual([]);
    await fs.rm(dataDir, { recursive: true, force: true });
  });

  test("soft-skips a record whose JSON is corrupt", async () => {
    const dataDir = await makeDataDir();
    const dir = path.join(dataDir, "workflow-runs", "dep-corrupt");
    await fs.mkdir(dir, { recursive: true });
    await fs.writeFile(path.join(dir, "deployment.json"), "{ not json", "utf8");
    expect(
      await scanWorkflowRunRecords(recordRuntime, dataDir, CIPHER),
    ).toEqual([]);
    await fs.rm(dataDir, { recursive: true, force: true });
  });

  test("soft-skips a record that fails schema validation", async () => {
    const dataDir = await makeDataDir();
    const dir = path.join(dataDir, "workflow-runs", "dep-invalid");
    await fs.mkdir(dir, { recursive: true });
    await fs.writeFile(
      path.join(dir, "deployment.json"),
      JSON.stringify({ version: 2 }),
      "utf8",
    );
    expect(
      await scanWorkflowRunRecords(recordRuntime, dataDir, CIPHER),
    ).toEqual([]);
    await fs.rm(dataDir, { recursive: true, force: true });
  });
});
