import { describe, test, expect, afterAll, beforeAll, spyOn } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import git, { type TreeEntry } from "isomorphic-git";
import { generateKeyPair } from "@intx/crypto";
import {
  collectReachableObjects,
  RefNotDurableError,
  createNodeStorageRuntime,
} from "@intx/storage-isogit/node";
import { deriveDeliveryKey } from "@intx/types/message-id";
import type { KeyPair } from "@intx/types/key-pair";
import { signalName } from "@intx/types/signals";
import {
  workflowRunKindHandler,
  workflowRunAuthorize,
  enqueueInbox,
  dequeueToProcessing,
  hasInboxEntries,
  markConsumed,
  NotInProcessingError,
  readCommittedWorkflowRunLifecycle,
  readProcessingEntry,
  scanRunsForBoot,
  replayProcessingToInbox,
} from "./workflow-run-kind";
import {
  WORKFLOW_RUN_CLAIM_CHECK_REF,
  WORKFLOW_RUN_GITIGNORE_PATH,
  WORKFLOW_RUN_RUNS_PREFIX,
  WORKFLOW_RUN_ADDRESSES_PREFIX,
  WORKFLOW_RUN_INBOX_DIR,
  WORKFLOW_RUN_PROCESSING_DIR,
  WORKFLOW_RUN_CONSUMED_DIR,
  WORKFLOW_RUN_BLOBS_DIR,
  WORKFLOW_RUN_PARTS_DIR,
  WORKFLOW_RUN_GRANTS_FILE,
  WORKFLOW_RUN_WATERMARK_FILE,
  WORKFLOW_RUN_MAILBOX_PREFIX,
  WORKFLOW_RUN_MAILBOX_INBOX_DIR,
  WORKFLOW_RUN_MAILBOX_INDEX_FILE,
  WORKFLOW_RUN_STEPS_DIR,
  workflowRunStepSeedPath,
  workflowRunStepStatePrefix,
} from "./workflow-run-layout";
import { serializeStepStateEntry, stepStateEntryPath } from "./step-state";
import { MAILBOX_INDEX_VERSION } from "./mailbox-index";
import { createRepoStore } from "./repo-store";
import type { KindHandler, Principal, RepoId, RepoStore } from "./repo-store";
import {
  type ValidatePushArgs,
  validatePushArgs,
} from "./repo-store/validate-push.test-helpers";
import {
  authorCommit,
  authorExactTree,
  packOids,
} from "./workflow-run-kind.test-helpers";

const REF = "refs/heads/events";

function uniqueRepoId(prefix: string): RepoId {
  const id = `${prefix}-${Math.random().toString(36).slice(2, 10)}`;
  return { kind: "workflow-run", id };
}

function eventBody(
  seq: number,
  type: string,
  extras: Record<string, unknown> = {},
): string {
  return JSON.stringify({ seq, type, ...extras });
}

const HUB_PRINCIPAL: Principal = { kind: "hub" };
const SUPERVISOR_PRINCIPAL: Principal = { kind: "supervisor" };
const WORKFLOW_PROCESS_PRINCIPAL_SHAPE = {
  kind: "workflow-process",
  anchorRunId: "test-deployment",
};
const WORKFLOW_PROCESS_PRINCIPAL: Principal = WORKFLOW_PROCESS_PRINCIPAL_SHAPE;

type ValidateOpts = {
  ref?: string;
  principal?: Principal;
  priorFiles?: Record<string, string>;
  changedPathPrefixes?: ReadonlySet<string>;
  /** Replaces the prospective listing, e.g. to forge an entry's object id. */
  listDirOids?: ValidatePushArgs["listDirOids"];
  /** Collects every path either side lists. */
  listed?: string[];
  /** Collects every path either side reads. */
  read?: string[];
};

async function validate(
  files: Record<string, string>,
  opts: ValidateOpts = {},
) {
  const args = validatePushArgs({
    repoId: uniqueRepoId("wfr"),
    ref: opts.ref ?? REF,
    principal: opts.principal ?? HUB_PRINCIPAL,
    files,
    priorFiles: opts.priorFiles,
    changedPathPrefixes: opts.changedPathPrefixes,
  });
  const listed = opts.listed;
  const recorded = (
    list: (path: string) => Promise<string[]>,
  ): ((path: string) => Promise<string[]>) =>
    listed === undefined
      ? list
      : async (path) => {
          listed.push(path);
          return list(path);
        };
  const read = opts.read;
  function recordedRead<T>(
    readBlob: (path: string) => Promise<T>,
  ): (path: string) => Promise<T> {
    if (read === undefined) return readBlob;
    return async (path) => {
      read.push(path);
      return readBlob(path);
    };
  }
  return workflowRunKindHandler.validatePush({
    ...args,
    listDir: recorded(args.listDir),
    priorListDir: recorded(args.priorListDir),
    readBlob: recordedRead(args.readBlob),
    priorReadBlob: recordedRead(args.priorReadBlob),
    listDirOids: opts.listDirOids ?? args.listDirOids,
  });
}

function listDirOidsOf(
  files: Record<string, string>,
): ValidatePushArgs["listDirOids"] {
  return validatePushArgs({
    repoId: uniqueRepoId("wfr"),
    ref: REF,
    principal: HUB_PRINCIPAL,
    files,
  }).listDirOids;
}

describe("workflowRunKindHandler metadata", () => {
  test("declares the workflow-run kind and workflow-runs directory prefix", () => {
    expect(workflowRunKindHandler.kind).toBe("workflow-run");
    expect(workflowRunKindHandler.directoryPrefix).toBe("workflow-runs");
  });
});

describe("workflowRunKindHandler.validatePush — accepts", () => {
  test("accepts a .gitignore-only genesis tree", async () => {
    const r = await validate({ [WORKFLOW_RUN_GITIGNORE_PATH]: "" });
    expect(r.ok).toBe(true);
  });

  test("accepts a tree with a single run and a single non-terminal event", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
    });
    expect(r.ok).toBe(true);
  });

  test("accepts a tree with multiple runs and many ordered events", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
        1,
        "StepStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/2.json`]: eventBody(
        2,
        "StepCompleted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
    });
    expect(r.ok).toBe(true);
  });

  test("accepts a terminal event as the last event in the run", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
        1,
        "RunCompleted",
      ),
    });
    expect(r.ok).toBe(true);
  });

  test("accepts a run carrying a per-run grants.json alongside its events", async () => {
    // The hub's `run.grants` frame writes `runs/<runId>/grants.json` -- a
    // sibling of the run's `events/` subtree -- ahead of the trigger. The
    // handler must accept the grants file as a permitted run-dir child, not
    // reject it as an unexpected entry, or the whole per-run grants channel
    // fails at the substrate boundary.
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/${WORKFLOW_RUN_GRANTS_FILE}`]:
        JSON.stringify({ grants: [] }),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
    });
    expect(r.ok).toBe(true);
  });

  test("accepts a grants-only run directory in the pre-first-event window", async () => {
    // The grants frame lands BEFORE the child emits its first event, so
    // there is a window where the run directory holds only `grants.json`
    // with no `events/` subtree yet. The handler must carry that transient
    // shape forward rather than reject it for a missing events subdirectory.
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/${WORKFLOW_RUN_GRANTS_FILE}`]:
        JSON.stringify({ grants: [] }),
    });
    expect(r.ok).toBe(true);
  });

  test("accepts a run whose grants.json survives alongside a sealed events.jsonl", async () => {
    // Compaction folds a terminated run's `events/` into `events.jsonl` and
    // leaves the sibling `grants.json` untouched. The resulting sealed shape
    // -- combined events file plus grants file -- must validate.
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/${WORKFLOW_RUN_GRANTS_FILE}`]:
        JSON.stringify({ grants: [] }),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events.jsonl`]: `${eventBody(0, "RunStarted")}\n${eventBody(1, "RunCompleted")}\n`,
    });
    expect(r.ok).toBe(true);
  });

  test("accepts a CancelRequested event whose origin matches the signing principal kind", async () => {
    const matrix: { origin: string; principal: Principal }[] = [
      { origin: "self", principal: SUPERVISOR_PRINCIPAL },
      { origin: "supervisor-drain", principal: SUPERVISOR_PRINCIPAL },
      { origin: "supervisor-operator", principal: SUPERVISOR_PRINCIPAL },
      { origin: "hub-admin", principal: HUB_PRINCIPAL },
    ];
    for (const { origin, principal } of matrix) {
      const r = await validate(
        {
          [WORKFLOW_RUN_GITIGNORE_PATH]: "",
          [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
            0,
            "RunStarted",
          ),
          [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
            1,
            "CancelRequested",
            { origin, reason: "operator pressed stop" },
          ),
        },
        { principal },
      );
      expect(r.ok).toBe(true);
    }
  });
});

describe("workflowRunKindHandler.validatePush — step state", () => {
  const RUN = "run-a";
  const STEP = "specialist";
  const ZERO_USAGE = {
    input: 0,
    output: 0,
    cacheRead: 0,
    cacheWrite: 0,
    thinking: 0,
  };
  const METADATA = {
    pendingOperations: [],
    tokenUsage: ZERO_USAGE,
    connectorState: null,
    parkedReplyTargets: {},
    invocation: { runId: RUN, stepId: STEP, attempt: 0 },
  };
  const turn = (text: string) => ({
    role: "user",
    content: [{ type: "text", text }],
    timestamp: 0,
  });
  const stateDir = (stepId = STEP) => workflowRunStepStatePrefix(RUN, stepId);
  const entry = (n: number, stepId = STEP, text = `turn ${String(n)}`) => ({
    [stepStateEntryPath(stateDir(stepId), n)]: serializeStepStateEntry(
      [turn(text)],
      METADATA,
    ),
  });
  const seed = (snapshot: unknown, stepId = STEP) => ({
    [workflowRunStepSeedPath(RUN, stepId)]: JSON.stringify(snapshot),
  });
  const snapshot = (text: string) => ({
    version: 1,
    turns: [turn(text)],
    tokenUsage: ZERO_USAGE,
    connectorState: null,
  });
  const runEvents = {
    [WORKFLOW_RUN_GITIGNORE_PATH]: "",
    [`${WORKFLOW_RUN_RUNS_PREFIX}/${RUN}/events/0.json`]: eventBody(
      0,
      "RunStarted",
    ),
  };
  const stepsPrefix = `${WORKFLOW_RUN_RUNS_PREFIX}/${RUN}/${WORKFLOW_RUN_STEPS_DIR}`;

  async function expectRejected(
    files: Record<string, string>,
    reason: RegExp,
    opts: ValidateOpts = {},
  ): Promise<void> {
    const r = await validate(files, {
      principal: WORKFLOW_PROCESS_PRINCIPAL,
      ...opts,
    });
    if (r.ok) throw new Error("expected the push to be rejected");
    expect(r.reason).toMatch(reason);
  }

  test("accepts entries across buckets, a map iteration's encoded step id, and a run with no events yet", async () => {
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        ...entry(0),
        ...entry(1),
        ...entry(127),
        ...entry(128),
        ...entry(0, "review[0]"),
      },
      { principal: WORKFLOW_PROCESS_PRINCIPAL },
    );
    if (!r.ok) throw new Error(r.reason);
  });

  test("accepts an entry added above the prior tree's entries", async () => {
    const r = await validate(
      { ...runEvents, ...entry(0), ...entry(1), ...entry(128) },
      {
        principal: WORKFLOW_PROCESS_PRINCIPAL,
        priorFiles: { ...runEvents, ...entry(0), ...entry(1) },
      },
    );
    if (!r.ok) throw new Error(r.reason);
  });

  test("accepts a push that deletes entries and adds a higher one", async () => {
    const r = await validate(
      { ...runEvents, ...entry(130) },
      {
        principal: WORKFLOW_PROCESS_PRINCIPAL,
        priorFiles: {
          ...runEvents,
          ...entry(0),
          ...entry(127),
          ...entry(129),
        },
      },
    );
    if (!r.ok) throw new Error(r.reason);
  });

  test("accepts a parked turn start on an entry, and rejects a negative one", async () => {
    const parked = {
      ...METADATA,
      invocation: { runId: RUN, stepId: STEP, attempt: 1 },
      parkedTurnStart: 2,
    };
    const r = await validate(
      {
        ...runEvents,
        [stepStateEntryPath(stateDir(), 0)]: serializeStepStateEntry(
          [turn("0"), turn("1"), turn("2")],
          parked,
        ),
      },
      { principal: WORKFLOW_PROCESS_PRINCIPAL },
    );
    if (!r.ok) throw new Error(r.reason);

    await expectRejected(
      {
        ...runEvents,
        [stepStateEntryPath(stateDir(), 0)]: serializeStepStateEntry([], {
          ...parked,
          parkedTurnStart: -1,
        }),
      },
      /metadata.parkedTurnStart must be non-negative/,
    );
  });

  test("rejects a step segment that does not round-trip URL-encoding", async () => {
    await expectRejected(
      {
        ...runEvents,
        [`${stepsPrefix}/bad%2segment/state/entries/0/0.json`]: "{}",
      },
      /step segment "bad%2segment"/,
    );
  });

  test("rejects entries outside the state layout", async () => {
    await expectRejected(
      {
        ...runEvents,
        ...entry(0),
        [`${stepsPrefix}/${STEP}/notes.json`]: "{}",
      },
      /unexpected entry "notes.json"/,
    );
    await expectRejected(
      { ...runEvents, ...entry(0), [`${stateDir()}extra.json`]: "{}" },
      /unexpected entry "extra.json"/,
    );
    await expectRejected(
      {
        ...runEvents,
        [`${stateDir()}wal/0/0.json`]: serializeStepStateEntry([], METADATA),
      },
      /unexpected entry "wal"; only "entries" and "tool-output" are allowed/,
    );
    await expectRejected(
      { ...runEvents, [`${stepsPrefix}/${STEP}`]: "{}" },
      /steps\/specialist is not a directory of step state/,
    );
    await expectRejected(
      { ...runEvents, [stepsPrefix]: "{}" },
      /not a directory of step state/,
    );
  });

  test("rejects an entry filed in the wrong bucket", async () => {
    const body = serializeStepStateEntry([], METADATA);
    await expectRejected(
      { ...runEvents, [`${stateDir()}entries/1/0.json`]: body },
      /belongs in bucket 0/,
    );
    await expectRejected(
      { ...runEvents, [`${stateDir()}entries/0/128.json`]: body },
      /belongs in bucket 1/,
    );
  });

  test("rejects entries that are not buckets of numbered entries", async () => {
    const body = serializeStepStateEntry([], METADATA);
    await expectRejected(
      { ...runEvents, [`${stateDir()}entries`]: body },
      /state\/entries is not a directory/,
    );
    await expectRejected(
      { ...runEvents, [`${stateDir()}entries/first/0.json`]: body },
      /entry bucket .*state\/entries\/first is not a decimal bucket number/,
    );
    await expectRejected(
      { ...runEvents, [`${stateDir()}entries/0`]: body },
      /state\/entries\/0 is not a directory/,
    );
    await expectRejected(
      { ...runEvents, [`${stateDir()}entries/0/first.json`]: body },
      /entry .*state\/entries\/0\/first\.json does not match <n>\.json/,
    );
  });

  test("accepts tool output spills, and a push that carries a spill forward or deletes it", async () => {
    const name = "ab".padEnd(64, "0");
    const spill = { [`${stateDir()}tool-output/ab/${name}`]: "the output" };
    const r = await validate(
      { ...runEvents, ...entry(0), ...spill },
      { principal: WORKFLOW_PROCESS_PRINCIPAL },
    );
    if (!r.ok) throw new Error(r.reason);

    const prior = { ...runEvents, ...entry(0), ...spill };
    const kept = await validate(
      { ...runEvents, ...entry(0), ...entry(1), ...spill },
      { principal: WORKFLOW_PROCESS_PRINCIPAL, priorFiles: prior },
    );
    if (!kept.ok) throw new Error(kept.reason);
    const deleted = await validate(
      { ...runEvents, ...entry(0), ...entry(1) },
      { principal: WORKFLOW_PROCESS_PRINCIPAL, priorFiles: prior },
    );
    if (!deleted.ok) throw new Error(deleted.reason);
  });

  test("rejects a push that modifies a spill of the prior tree", async () => {
    const spillPath = `${stateDir()}tool-output/ab/${"ab".padEnd(64, "0")}`;
    await expectRejected(
      { ...runEvents, ...entry(0), [spillPath]: "rewritten" },
      /tool-output\/ab\/ab0+ diverges from the prior tree; a spill is immutable once written/,
      { priorFiles: { ...runEvents, ...entry(0), [spillPath]: "the output" } },
    );
  });

  test("rejects a spill with a misnamed shard or file", async () => {
    const name = "ab".padEnd(64, "0");
    await expectRejected(
      {
        ...runEvents,
        ...entry(0),
        [`${stateDir()}tool-output/AB/${name}`]: "x",
      },
      /spill shard .*tool-output\/AB is not two lowercase hex characters/,
    );
    await expectRejected(
      {
        ...runEvents,
        ...entry(0),
        [`${stateDir()}tool-output/cd/${name}`]: "x",
      },
      /tool-output\/cd\/ab0+ is not named by 64 lowercase hex characters that start with its shard/,
    );
    await expectRejected(
      {
        ...runEvents,
        ...entry(0),
        [`${stateDir()}tool-output/ab/ab.txt`]: "x",
      },
      /tool-output\/ab\/ab\.txt is not named by 64 lowercase hex characters/,
    );
    await expectRejected(
      { ...runEvents, ...entry(0), [`${stateDir()}tool-output/ab`]: "x" },
      /state\/tool-output\/ab is not a directory/,
    );
  });

  test("rejects a push that modifies an entry of the prior tree", async () => {
    await expectRejected(
      { ...runEvents, ...entry(0), ...entry(1, STEP, "rewritten") },
      /entries\/0\/1\.json diverges from the prior tree; an entry is immutable once written/,
      { priorFiles: { ...runEvents, ...entry(0), ...entry(1) } },
    );
  });

  test("rejects an added entry numbered at or below an entry of the prior tree", async () => {
    // A deleted number is not free again.
    await expectRejected(
      { ...runEvents, ...entry(0), ...entry(1) },
      /entries\/0\/1\.json is numbered at or below entry 2 of the prior tree/,
      { priorFiles: { ...runEvents, ...entry(0), ...entry(2) } },
    );
    await expectRejected(
      { ...runEvents, ...entry(5) },
      /entries\/0\/5\.json is numbered at or below entry 128 of the prior tree/,
      { priorFiles: { ...runEvents, ...entry(3), ...entry(128) } },
    );
  });

  test("rejects a changed entry whose body fails the step-state envelope", async () => {
    const path = stepStateEntryPath(stateDir(), 0);
    await expectRejected(
      { ...runEvents, [path]: "not json" },
      /is not valid JSON/,
    );
    await expectRejected(
      { ...runEvents, [path]: JSON.stringify({ turns: [] }) },
      /failed validation/,
    );
    const { invocation: _invocation, ...unstamped } = METADATA;
    await expectRejected(
      {
        ...runEvents,
        [path]: JSON.stringify({ turns: [], metadata: unstamped }),
      },
      /failed validation: metadata\.invocation/,
    );
  });

  test("accepts an entry with a cycle record and rejects a malformed one", async () => {
    const path = stepStateEntryPath(stateDir(), 0);
    const r = await validate(
      {
        ...runEvents,
        [path]: serializeStepStateEntry([turn("loop")], METADATA, {
          decisions: [{ callId: "call-1", outcome: "allow", approved: false }],
          inferences: [],
          transforms: [],
        }),
      },
      { principal: WORKFLOW_PROCESS_PRINCIPAL },
    );
    if (!r.ok) throw new Error(r.reason);
    await expectRejected(
      {
        ...runEvents,
        [path]: JSON.stringify({
          turns: [],
          metadata: METADATA,
          cycle: { decisions: [{ callId: "call-1" }] },
        }),
      },
      /failed validation: cycle/,
    );
  });

  // Export and a failover host both read the Hub's copy, so a malformed turn
  // or pending operation is refused when it is pushed, not when it is read.
  test("rejects changed step state whose turns or pending operations are malformed", async () => {
    const path = stepStateEntryPath(stateDir(), 0);
    await expectRejected(
      { ...runEvents, [path]: serializeStepStateEntry([42], METADATA) },
      /failed validation: turns\[0\] must be an object/,
    );
    await expectRejected(
      {
        ...runEvents,
        [path]: JSON.stringify({
          turns: [],
          metadata: {
            ...METADATA,
            pendingOperations: [{ correlationId: "c-1" }],
          },
        }),
      },
      /failed validation: metadata\.pendingOperations\[0\]/,
    );
    await expectRejected(
      {
        ...runEvents,
        [path]: serializeStepStateEntry(
          [{ role: "narrator", content: [], timestamp: 0 }],
          METADATA,
        ),
      },
      /entries\/0\/0\.json failed validation: turns\[0\]\.role/,
    );
  });

  test("a steps-scoped change validates the named step and not the run's event log", async () => {
    const eventGap = {
      ...runEvents,
      [`${WORKFLOW_RUN_RUNS_PREFIX}/${RUN}/events/2.json`]: eventBody(
        2,
        "StepStarted",
      ),
    };
    const scope = new Set([`${stateDir()}entries/0/`]);
    const accepted = await validate(
      { ...eventGap, ...entry(0), ...entry(1) },
      {
        principal: WORKFLOW_PROCESS_PRINCIPAL,
        priorFiles: { ...eventGap, ...entry(0) },
        changedPathPrefixes: scope,
      },
    );
    if (!accepted.ok) throw new Error(accepted.reason);

    await expectRejected(
      { ...runEvents, ...entry(0, STEP, "rewritten") },
      /diverges from the prior tree/,
      {
        priorFiles: { ...runEvents, ...entry(0) },
        changedPathPrefixes: scope,
      },
    );
  });

  test("an event append does not walk a run's unchanged step state", async () => {
    const prior = {
      ...runEvents,
      ...entry(0),
      ...entry(1),
      ...entry(0, "reviewer"),
    };
    const next = {
      ...prior,
      [`${WORKFLOW_RUN_RUNS_PREFIX}/${RUN}/events/1.json`]: eventBody(
        1,
        "StepStarted",
      ),
    };
    const eventsOnly = new Set([`${WORKFLOW_RUN_RUNS_PREFIX}/${RUN}/events/`]);
    const underSteps = (paths: string[]) =>
      paths.filter((p) => p.startsWith(`${stepsPrefix}/`));

    const listed: string[] = [];
    const skipped = await validate(next, {
      principal: WORKFLOW_PROCESS_PRINCIPAL,
      priorFiles: prior,
      changedPathPrefixes: eventsOnly,
      listed,
    });
    if (!skipped.ok) throw new Error(skipped.reason);
    expect(underSteps(listed)).toEqual([]);
  });

  test("a steps entry that keeps its object id but is no longer a directory is rejected", async () => {
    const runDir = `${WORKFLOW_RUN_RUNS_PREFIX}/${RUN}`;
    const prior = { ...runEvents, ...entry(0) };
    const stepsOid = (await listDirOidsOf(prior)(runDir)).find(
      (entry) => entry.name === WORKFLOW_RUN_STEPS_DIR,
    )?.oid;
    if (stepsOid === undefined) throw new Error("prior has no steps entry");
    // A mode change turns the directory entry into a file entry that keeps
    // the directory's object id.
    const next = { ...runEvents, [stepsPrefix]: "" };
    const nextOids = listDirOidsOf(next);
    await expectRejected(next, /is not a directory of step state/, {
      priorFiles: prior,
      changedPathPrefixes: new Set([`${runDir}/`]),
      listDirOids: async (dir) =>
        (await nextOids(dir)).map((entry) =>
          dir === runDir && entry.name === WORKFLOW_RUN_STEPS_DIR
            ? { ...entry, oid: stepsOid }
            : entry,
        ),
    });
  });

  test("accepts a seed written before the run starts and carried beside the step's state", async () => {
    const seeded = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      ...seed(snapshot("imported")),
    };
    const written = await validate(seeded);
    if (!written.ok) throw new Error(written.reason);

    const carried = await validate(
      { ...seeded, ...runEvents, ...entry(0) },
      { principal: WORKFLOW_PROCESS_PRINCIPAL, priorFiles: seeded },
    );
    if (!carried.ok) throw new Error(carried.reason);
  });

  test("rejects a seed added by anyone but the Hub", async () => {
    for (const principal of [
      WORKFLOW_PROCESS_PRINCIPAL,
      SUPERVISOR_PRINCIPAL,
    ]) {
      await expectRejected(
        { ...runEvents, ...seed(snapshot("planted")) },
        /seed\.json was added by a ".+" principal; only the Hub writes a step's seed/,
        { principal },
      );
    }
  });

  test("rejects a new seed that is not a valid snapshot", async () => {
    const byHub = { principal: HUB_PRINCIPAL };
    await expectRejected(
      { ...runEvents, [workflowRunStepSeedPath(RUN, STEP)]: "not json" },
      /is not valid JSON/,
      byHub,
    );
    await expectRejected(
      { ...runEvents, ...seed({ ...snapshot("imported"), version: 2 }) },
      /seed\.json failed validation/,
      byHub,
    );
    await expectRejected(
      {
        ...runEvents,
        ...seed({ ...snapshot("imported"), turns: [{ role: "narrator" }] }),
      },
      /seed\.json failed validation/,
      byHub,
    );
  });

  test("rejects a push that rewrites a seed, even from the Hub", async () => {
    for (const principal of [WORKFLOW_PROCESS_PRINCIPAL, HUB_PRINCIPAL]) {
      await expectRejected(
        { ...runEvents, ...seed(snapshot("rewritten")) },
        /seed\.json diverges from the prior tree/,
        {
          principal,
          priorFiles: { ...runEvents, ...seed(snapshot("imported")) },
        },
      );
    }
  });

  test("rejects a push that drops a seed with or without its directory", async () => {
    const prior = {
      ...runEvents,
      ...seed(snapshot("imported")),
      ...entry(0),
    };
    const missing = /seed\.json present in the prior tree is missing/;
    await expectRejected({ ...runEvents, ...entry(0) }, missing, {
      priorFiles: prior,
    });
    await expectRejected(runEvents, missing, { priorFiles: prior });
    await expectRejected({ ...runEvents, ...entry(0) }, missing, {
      priorFiles: prior,
      changedPathPrefixes: new Set([`${stepsPrefix}/${STEP}/`]),
    });
    await expectRejected({ [WORKFLOW_RUN_GITIGNORE_PATH]: "" }, missing, {
      priorFiles: {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        ...seed(snapshot("imported")),
      },
    });
  });
});

describe("workflowRunKindHandler.validatePush — approval wait changes", () => {
  const eventPath = (runId: string, seq: number) =>
    `${WORKFLOW_RUN_RUNS_PREFIX}/${runId}/events/${String(seq)}.json`;
  const awaited = (seq: number, name: string, parkKind?: string) =>
    eventBody(seq, "SignalAwaited", {
      stepId: "ask",
      signalName: name,
      ...(parkKind === undefined ? {} : { parkKind }),
    });
  const abandoned = (seq: number, name: string) =>
    eventBody(seq, "SignalAwaitAbandoned", { stepId: "ask", signalName: name });

  async function changesOf(
    files: Record<string, string>,
    opts: ValidateOpts = {},
  ) {
    const r = await validate(
      { [WORKFLOW_RUN_GITIGNORE_PATH]: "", ...files },
      opts,
    );
    if (!r.ok) throw new Error(`expected ok, got: ${r.reason}`);
    return r.approvalWaitChanges;
  }

  test.each([undefined, "approval"])(
    "reports an approval a run begins to wait on (park kind %p)",
    async (parkKind) => {
      expect(
        await changesOf({
          [eventPath("run-a", 0)]: eventBody(0, "RunStarted"),
          [eventPath("run-a", 1)]: awaited(1, signalName("c-1"), parkKind),
        }),
      ).toEqual([{ runId: "run-a", correlationId: "c-1", waiting: true }]);
    },
  );

  test("reports an approval wait a run retires", async () => {
    const prior = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [eventPath("run-a", 0)]: eventBody(0, "RunStarted"),
      [eventPath("run-a", 1)]: awaited(1, signalName("c-1")),
    };
    expect(
      await changesOf(
        { ...prior, [eventPath("run-a", 2)]: abandoned(2, signalName("c-1")) },
        { priorFiles: prior },
      ),
    ).toEqual([{ runId: "run-a", correlationId: "c-1", waiting: false }]);
  });

  test("reports only the last word a commit adds on a wait", async () => {
    expect(
      await changesOf({
        [eventPath("run-a", 0)]: eventBody(0, "RunStarted"),
        [eventPath("run-a", 1)]: awaited(1, signalName("c-again")),
        [eventPath("run-a", 2)]: abandoned(2, signalName("c-again")),
        [eventPath("run-a", 3)]: awaited(3, signalName("c-again")),
        [eventPath("run-a", 4)]: awaited(4, signalName("c-left")),
        [eventPath("run-a", 5)]: abandoned(5, signalName("c-left")),
      }),
    ).toEqual([
      { runId: "run-a", correlationId: "c-again", waiting: true },
      { runId: "run-a", correlationId: "c-left", waiting: false },
    ]);
  });

  test("reports no change for an input park or an author signal", async () => {
    expect(
      await changesOf({
        [eventPath("run-a", 0)]: eventBody(0, "RunStarted"),
        [eventPath("run-a", 1)]: awaited(1, signalName("c-input"), "input"),
        [eventPath("run-a", 2)]: awaited(2, "continue"),
        [eventPath("run-a", 3)]: abandoned(3, "continue"),
      }),
    ).toEqual([]);
  });

  test("reports no change for a relay park on a reserved signal name", async () => {
    expect(
      await changesOf({
        [eventPath("run-a", 0)]: eventBody(0, "RunStarted"),
        [eventPath("run-a", 1)]: awaited(
          1,
          signalName("c-relay"),
          "signal-relay",
        ),
      }),
    ).toEqual([]);
  });

  test("rejects a SignalAwaited event with an unknown park kind", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [eventPath("run-a", 0)]: eventBody(0, "RunStarted"),
      [eventPath("run-a", 1)]: awaited(1, signalName("c-1"), "escalation"),
    });
    expect(r).toMatchObject({ ok: false });
    if (!r.ok) expect(r.reason).toContain("SignalAwaited payload invalid");
  });

  test("does not report a wait event already present in the prior tree", async () => {
    const files = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [eventPath("run-a", 0)]: eventBody(0, "RunStarted"),
      [eventPath("run-a", 1)]: awaited(1, signalName("c-1")),
    };
    expect(await changesOf(files, { priorFiles: files })).toEqual([]);
  });

  test("reports no change for a run that ends in the commit", async () => {
    expect(
      await changesOf({
        [eventPath("run-a", 0)]: eventBody(0, "RunStarted"),
        [eventPath("run-a", 1)]: awaited(1, signalName("c-1")),
        [eventPath("run-a", 2)]: eventBody(2, "RunCancelled"),
      }),
    ).toEqual([]);
  });

  test.each(["SignalAwaited", "SignalAwaitAbandoned"])(
    "rejects a %s event that names no signal",
    async (type) => {
      const r = await validate({
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [eventPath("run-a", 0)]: eventBody(0, "RunStarted"),
        [eventPath("run-a", 1)]: eventBody(1, type, { stepId: "ask" }),
      });
      expect(r).toMatchObject({ ok: false });
      if (!r.ok) expect(r.reason).toContain(`${type} payload invalid`);
    },
  );
});

describe("workflowRunKindHandler.validatePush — newly-terminal signal", () => {
  test("reports a run whose terminal event is newly added by this commit", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
        1,
        "RunCompleted",
      ),
    });
    if (!r.ok) throw new Error(`expected ok, got: ${r.reason}`);
    expect(r.newlyTerminalRuns).toEqual([
      {
        runId: "run-a",
        status: "completed",
        terminalEventJson: eventBody(1, "RunCompleted"),
      },
    ]);
  });

  test("reports a lone seq-1 RunFailed with no preceding RunStarted", async () => {
    // The exact artifact the crash-loop guard's supervisor-authored tombstone
    // produces: the anchor run's events subtree is empty when the guard
    // latches, so the RunFailed lands as the sole event at seq 1 (the
    // runtime's first-event convention) with no RunStarted ahead of it. The
    // validator keys contiguity off the first filename seq, not a fixed 0, and
    // enforces no "RunStarted precedes terminal" rule, so this is accepted and
    // flips the run to `failed`.
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
        1,
        "RunFailed",
      ),
    });
    if (!r.ok) throw new Error(`expected ok, got: ${r.reason}`);
    expect(r.newlyTerminalRuns).toEqual([
      {
        runId: "run-a",
        status: "failed",
        terminalEventJson: eventBody(1, "RunFailed"),
      },
    ]);
  });

  test("reports no terminal run for a commit that adds only non-terminal events", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
    });
    if (!r.ok) throw new Error(`expected ok, got: ${r.reason}`);
    expect(r.newlyTerminalRuns ?? []).toEqual([]);
  });

  test("does not re-report a terminal event already present in the prior tree", async () => {
    const files = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
        1,
        "RunCompleted",
      ),
    };
    // The prior tree already carries the terminal event, so a no-op
    // re-validation -- and a later compaction commit that folds the
    // events forward -- must not re-fire the signal.
    const r = await validate(files, { priorFiles: files });
    if (!r.ok) throw new Error(`expected ok, got: ${r.reason}`);
    expect(r.newlyTerminalRuns ?? []).toEqual([]);
  });

  test("reports every run whose terminal event is newly added in one commit", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
        1,
        "RunCompleted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/1.json`]: eventBody(
        1,
        "RunCancelled",
      ),
    });
    if (!r.ok) throw new Error(`expected ok, got: ${r.reason}`);
    expect(r.newlyTerminalRuns).toEqual(
      expect.arrayContaining([
        {
          runId: "run-a",
          status: "completed",
          terminalEventJson: eventBody(1, "RunCompleted"),
        },
        {
          runId: "run-b",
          status: "cancelled",
          terminalEventJson: eventBody(1, "RunCancelled"),
        },
      ]),
    );
    expect(r.newlyTerminalRuns ?? []).toHaveLength(2);
  });

  test("reports only the run whose terminal event is new when another is carried forward", async () => {
    const carried = {
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
        1,
        "RunCompleted",
      ),
    };
    // run-a's terminal event is already in the prior tree (carried
    // forward unchanged); only run-b's newly added terminal must fire.
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        ...carried,
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/0.json`]: eventBody(
          0,
          "RunStarted",
        ),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/1.json`]: eventBody(
          1,
          "RunCompleted",
        ),
      },
      { priorFiles: { [WORKFLOW_RUN_GITIGNORE_PATH]: "", ...carried } },
    );
    if (!r.ok) throw new Error(`expected ok, got: ${r.reason}`);
    expect(r.newlyTerminalRuns).toEqual([
      {
        runId: "run-b",
        status: "completed",
        terminalEventJson: eventBody(1, "RunCompleted"),
      },
    ]);
  });
});

describe("workflowRunKindHandler.validatePush — compaction (events.jsonl)", () => {
  const RUN = "run-a";
  const eventsDir = `${WORKFLOW_RUN_RUNS_PREFIX}/${RUN}/events`;
  const combinedPath = `${WORKFLOW_RUN_RUNS_PREFIX}/${RUN}/events.jsonl`;
  const e0 = eventBody(0, "RunStarted");
  const e1 = eventBody(1, "RunCompleted");
  const perEventPrior: Record<string, string> = {
    [WORKFLOW_RUN_GITIGNORE_PATH]: "",
    [`${eventsDir}/0.json`]: e0,
    [`${eventsDir}/1.json`]: e1,
  };
  const fold = (...lines: string[]) => lines.join("\n") + "\n";

  test("accepts a faithful byte-for-byte fold of the prior per-event files", async () => {
    const r = await validate(
      { [WORKFLOW_RUN_GITIGNORE_PATH]: "", [combinedPath]: fold(e0, e1) },
      { priorFiles: perEventPrior },
    );
    expect(r.ok).toBe(true);
  });

  test("rejects a fold that mutates a historical event's bytes", async () => {
    const tampered = fold(e0.replace("}", ',"tampered":1}'), e1);
    const r = await validate(
      { [WORKFLOW_RUN_GITIGNORE_PATH]: "", [combinedPath]: tampered },
      { priorFiles: perEventPrior },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/does not fold its prior events verbatim/);
  });

  test("rejects a fold that drops a prior event", async () => {
    const r = await validate(
      { [WORKFLOW_RUN_GITIGNORE_PATH]: "", [combinedPath]: fold(e1) },
      { priorFiles: perEventPrior },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/does not fold its prior events verbatim/);
  });

  test("rejects a fold that adds an event not in the prior tree", async () => {
    const extra = fold(
      e0,
      eventBody(1, "StepStarted"),
      eventBody(2, "RunCompleted"),
    );
    const r = await validate(
      { [WORKFLOW_RUN_GITIGNORE_PATH]: "", [combinedPath]: extra },
      { priorFiles: perEventPrior },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/does not fold its prior events verbatim/);
  });

  test("rejects a run carrying both a combined file and a per-event directory", async () => {
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [combinedPath]: fold(e0, e1),
        [`${eventsDir}/0.json`]: e0,
        [`${eventsDir}/1.json`]: e1,
      },
      { priorFiles: perEventPrior },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/carries both/);
  });

  test("a re-pushed sealed run is immutable", async () => {
    const sealedPrior = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [combinedPath]: fold(e0, e1),
    };
    const unchanged = await validate(
      { [WORKFLOW_RUN_GITIGNORE_PATH]: "", [combinedPath]: fold(e0, e1) },
      { priorFiles: sealedPrior },
    );
    expect(unchanged.ok).toBe(true);
    const mutated = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [combinedPath]: fold(e0.replace("}", ',"x":1}'), e1),
      },
      { priorFiles: sealedPrior },
    );
    expect(mutated.ok).toBe(false);
  });

  test("rejects an events.jsonl that is a tree on both sides", async () => {
    // A tree has no bytes to hold immutable, so the sealed-file check
    // must not pass it as a newly added blob.
    const r = await validate(
      { [WORKFLOW_RUN_GITIGNORE_PATH]: "", [`${combinedPath}/a`]: "y" },
      {
        priorFiles: {
          [WORKFLOW_RUN_GITIGNORE_PATH]: "",
          [`${combinedPath}/a`]: "x",
        },
      },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toContain(`combined event log ${combinedPath}`);
    expect(r.reason).toContain("is a tree");
  });

  test("rejects a sealed events.jsonl that the new commit replaces with a tree", async () => {
    const r = await validate(
      { [WORKFLOW_RUN_GITIGNORE_PATH]: "", [`${combinedPath}/a`]: "x" },
      {
        priorFiles: {
          [WORKFLOW_RUN_GITIGNORE_PATH]: "",
          [combinedPath]: fold(e0, e1),
        },
      },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toContain(`combined event log ${combinedPath}`);
    expect(r.reason).toContain("in the prospective tree");
  });

  test("rejects an events.jsonl blob where the prior commit held a tree", async () => {
    const r = await validate(
      { [WORKFLOW_RUN_GITIGNORE_PATH]: "", [combinedPath]: fold(e0, e1) },
      {
        priorFiles: {
          [WORKFLOW_RUN_GITIGNORE_PATH]: "",
          [`${combinedPath}/a`]: "x",
        },
      },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toContain(`combined event log ${combinedPath}`);
    expect(r.reason).toContain("in the prior tree");
  });

  test("rejects a freshly-sealed run with no terminal event", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [combinedPath]: fold(
        eventBody(0, "RunStarted"),
        eventBody(1, "StepStarted"),
      ),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/no terminal event/);
  });

  test("the compaction commit reports no newly-terminal run", async () => {
    const r = await validate(
      { [WORKFLOW_RUN_GITIGNORE_PATH]: "", [combinedPath]: fold(e0, e1) },
      { priorFiles: perEventPrior },
    );
    if (!r.ok) throw new Error(`expected ok, got: ${r.reason}`);
    expect(r.newlyTerminalRuns ?? []).toEqual([]);
  });

  test("rejects a fold whose bytes differ from the prior blobs even if it decodes to the same content", async () => {
    // The fold gate is BYTE equality, not decoded-string equality: each
    // event is signed over its own bytes, so a sealed file that merely
    // decodes to the prior content (here, a UTF-8 BOM prepended to the true
    // fold) must be rejected. The string-based `validate` harness cannot
    // express this, so drive the handler with raw bytes.
    const enc = new TextEncoder();
    const priorBytes: Record<string, Uint8Array> = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: enc.encode(""),
      [`${eventsDir}/0.json`]: enc.encode(e0),
      [`${eventsDir}/1.json`]: enc.encode(e1),
    };
    const trueFold = enc.encode(`${e0}\n${e1}\n`);
    const bomFold = new Uint8Array([0xef, 0xbb, 0xbf, ...trueFold]);
    const prospectiveBytes: Record<string, Uint8Array> = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: enc.encode(""),
      [combinedPath]: bomFold,
    };
    const r = await workflowRunKindHandler.validatePush(
      validatePushArgs({
        repoId: uniqueRepoId("wfr"),
        ref: REF,
        principal: HUB_PRINCIPAL,
        files: prospectiveBytes,
        priorFiles: priorBytes,
      }),
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/does not fold its prior events verbatim/);
  });
});

describe("workflowRunKindHandler.validatePush — rejects top-level shape", () => {
  test("rejects any path under control/ (unsupported subtree)", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      "control/policy.json": "{}",
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/unsupported .*control\//);
  });

  test("rejects an arbitrary disallowed top-level entry and names the mailbox in the allowed list", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      "stray.txt": "nope",
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/unexpected top-level entry/);
    // The allowed-list in the rejection message must enumerate every
    // accepted top-level, including mailbox/.
    expect(r.reason).toContain(WORKFLOW_RUN_MAILBOX_PREFIX);
  });
});

describe("workflowRunKindHandler.validatePush — rejects event shape", () => {
  test("rejects when a run directory has no events subdirectory", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/notes.txt`]: "stray",
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/contains unexpected entry/);
  });

  test("rejects a stray run-dir file and names grants.json in the allowed list", async () => {
    // Permitting grants.json must not widen the run-dir allow-list to
    // arbitrary files: a stray entry alongside grants.json is still
    // rejected, and the rejection message enumerates grants.json among the
    // accepted children.
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/${WORKFLOW_RUN_GRANTS_FILE}`]:
        JSON.stringify({ grants: [] }),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/stray.txt`]: "nope",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/contains unexpected entry/);
    expect(r.reason).toContain(WORKFLOW_RUN_GRANTS_FILE);
  });

  test("rejects a run directory with a blobs subtree but no events and no grants", async () => {
    // The grants-only carve-out is narrow: only a run dir whose SOLE child
    // is grants.json skips the events requirement. A blobs-only run dir
    // (no events, no grants) is still missing its required event log.
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/${WORKFLOW_RUN_BLOBS_DIR}/${"a".repeat(64)}`]:
        "payload",
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/missing required "events" subdirectory/);
  });

  test("rejects an event file whose name is not <seq>.json", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/oops.json`]: eventBody(
        0,
        "RunStarted",
      ),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/does not match <seq>\.json/);
  });

  test("rejects an event whose body is not valid JSON", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: "{not-json",
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/is not valid JSON/);
  });

  test("rejects an event missing the required seq and type envelope", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: JSON.stringify({
        data: "no envelope",
      }),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/envelope invalid/);
  });

  test("rejects an event whose body.seq does not match its filename seq", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        7,
        "RunStarted",
      ),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/body\.seq .* does not match filename seq/);
  });
});

describe("workflowRunKindHandler.validatePush — terminal-phase lock", () => {
  test("rejects an event whose seq is strictly greater than a prior terminal event's", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
        1,
        "RunCompleted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/2.json`]: eventBody(
        2,
        "StepStarted",
      ),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/after terminal RunCompleted/);
  });

  test("rejects events after a RunFailed terminal event", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
        1,
        "RunFailed",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/2.json`]: eventBody(
        2,
        "StepStarted",
      ),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/after terminal RunFailed/);
  });

  test("rejects events after a RunCancelled terminal event", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
        1,
        "RunCancelled",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/2.json`]: eventBody(
        2,
        "StepStarted",
      ),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/after terminal RunCancelled/);
  });

  test("treats terminal lock per-run: another run is unaffected", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
        1,
        "RunCompleted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/1.json`]: eventBody(
        1,
        "StepStarted",
      ),
    });
    expect(r.ok).toBe(true);
  });
});

describe("workflowRunKindHandler.validatePush — CancelRequested origin", () => {
  test("rejects a CancelRequested whose origin is not a CancelOrigin", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
        1,
        "CancelRequested",
        { origin: "rogue-actor", reason: "spoof" },
      ),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/origin .* is not a recognised CancelOrigin/);
  });

  test("rejects a CancelRequested missing the origin field", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
        1,
        "CancelRequested",
        { reason: "no origin field" },
      ),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/CancelRequested payload invalid/);
  });

  test("rejects a CancelRequested with an empty reason", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
        1,
        "CancelRequested",
        { origin: "self", reason: "" },
      ),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/CancelRequested payload invalid/);
  });
});

describe("workflowRunKindHandler.validatePush — CancelRequested principal-vs-origin", () => {
  // Only a `hub` principal may mint a `hub-admin` origin; only a
  // `supervisor` principal may mint `self`, `supervisor-drain`, or
  // `supervisor-operator`. The handler enforces the principal-vs-
  // origin pairing at `validatePush`; these cases pin the boundary.

  function cancelTree(origin: string): Record<string, string> {
    return {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "CancelRequested",
        { origin, reason: "cancel" },
      ),
    };
  }

  test("rejects CancelRequested{origin:hub-admin} signed by a workflow-process principal", async () => {
    const r = await validate(cancelTree("hub-admin"), {
      principal: WORKFLOW_PROCESS_PRINCIPAL,
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /CancelRequested origin "hub-admin" requires principal\.kind="hub"/,
    );
    expect(r.reason).toMatch(/principal\.kind="workflow-process"/);
  });

  test("rejects CancelRequested{origin:hub-admin} signed by a supervisor principal", async () => {
    const r = await validate(cancelTree("hub-admin"), {
      principal: SUPERVISOR_PRINCIPAL,
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/requires principal\.kind="hub"/);
    expect(r.reason).toMatch(/principal\.kind="supervisor"/);
  });

  test("rejects CancelRequested{origin:self} signed by a hub principal", async () => {
    const r = await validate(cancelTree("self"), { principal: HUB_PRINCIPAL });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/requires principal\.kind="supervisor"/);
    expect(r.reason).toMatch(/principal\.kind="hub"/);
  });

  test("rejects CancelRequested{origin:supervisor-drain} signed by a hub principal", async () => {
    const r = await validate(cancelTree("supervisor-drain"), {
      principal: HUB_PRINCIPAL,
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/requires principal\.kind="supervisor"/);
  });

  test("rejects CancelRequested{origin:supervisor-operator} signed by a workflow-process principal", async () => {
    const r = await validate(cancelTree("supervisor-operator"), {
      principal: WORKFLOW_PROCESS_PRINCIPAL,
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/requires principal\.kind="supervisor"/);
  });

  test("accepts CancelRequested{origin:hub-admin} signed by a hub principal", async () => {
    const r = await validate(cancelTree("hub-admin"), {
      principal: HUB_PRINCIPAL,
    });
    expect(r.ok).toBe(true);
  });

  test("accepts CancelRequested{origin:self} signed by a supervisor principal", async () => {
    const r = await validate(cancelTree("self"), {
      principal: SUPERVISOR_PRINCIPAL,
    });
    expect(r.ok).toBe(true);
  });

  test("accepts a workflow-process write that carries a supervisor-signed CancelRequested forward unchanged", async () => {
    // The origin-vs-signer rule is a WRITE-TIME check on the commit that
    // authors the CancelRequested. A run's own cascade write of RunCancelled
    // is signed workflow-process and re-lists the whole events prefix, carrying
    // the earlier supervisor-signed CancelRequested forward byte-for-byte. The
    // handler must accept that; re-checking the carried-forward cancel's origin
    // against the cascade write's signer would reject a legitimate terminal.
    const cancel = eventBody(1, "CancelRequested", {
      origin: "supervisor-operator",
      reason: "cancel",
    });
    const prior = {
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: cancel,
    };
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        ...prior,
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/2.json`]: eventBody(
          2,
          "RunCancelled",
        ),
      },
      { principal: WORKFLOW_PROCESS_PRINCIPAL, priorFiles: prior },
    );
    expect(r.ok).toBe(true);
  });

  test("still rejects a workflow-process write that mutates a carried-forward CancelRequested", async () => {
    // The carry-forward exemption is gated strictly on the blob being absent
    // from the prior tree; a byte-DIVERGED carried-forward CancelRequested is
    // not a carry-forward, so the append-only byte-equality check rejects it
    // before the origin exemption is even reached.
    const prior = {
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
        1,
        "CancelRequested",
        { origin: "supervisor-operator", reason: "cancel" },
      ),
    };
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
          0,
          "RunStarted",
        ),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
          1,
          "CancelRequested",
          { origin: "supervisor-operator", reason: "tampered" },
        ),
      },
      { principal: WORKFLOW_PROCESS_PRINCIPAL, priorFiles: prior },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/append-only/);
  });
});

describe("workflowRunKindHandler.validatePush — append-only via prior-tree", () => {
  // The handler compares each event's blob OID with the OID at the same
  // path in the parent commit's tree, and rejects any event path whose
  // prospective bytes diverge from the prior bytes. These cases pin
  // that append-only boundary at `validatePush`.

  test("an event path that the prior tree holds as a tree counts as absent", async () => {
    // The prior tree has no event bytes at `1.json`, as `priorReadBlob`
    // returns null for a tree, so the prospective event is newly added:
    // it neither diverges nor throws, and its terminal event is new.
    const seq0 = eventBody(0, "RunStarted");
    const prior = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-x/events/0.json`]: seq0,
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-x/events/1.json/nested`]: "nested",
    };
    const prospective = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-x/events/0.json`]: seq0,
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-x/events/1.json`]: eventBody(
        1,
        "RunCompleted",
      ),
    };
    const r = await validate(prospective, { priorFiles: prior });
    if (!r.ok) throw new Error(`expected ok, got: ${r.reason}`);
    expect(r.newlyTerminalRuns).toEqual([
      {
        runId: "run-x",
        status: "completed",
        terminalEventJson: eventBody(1, "RunCompleted"),
      },
    ]);
  });

  test("rejects a prior event that the new commit replaces with a tree", async () => {
    const eventPath = `${WORKFLOW_RUN_RUNS_PREFIX}/run-x/events/0.json`;
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [`${eventPath}/nested`]: "nested",
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-x/events/1.json`]: eventBody(
          1,
          "StepStarted",
        ),
      },
      {
        priorFiles: {
          [WORKFLOW_RUN_GITIGNORE_PATH]: "",
          [eventPath]: eventBody(0, "RunStarted"),
        },
      },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /event runs\/run-x\/events\/0\.json bytes diverge from the prior tree \(a tree vs blob OID [0-9a-f]{40}\)/,
    );
  });

  test("rejects a prospective tree that mutates the bytes of an event present in the prior tree", async () => {
    const prior = {
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-x/events/0.json`]: eventBody(
        0,
        "RunStarted",
        { original: true },
      ),
    };
    const prospective = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-x/events/0.json`]: eventBody(
        0,
        "RunStarted",
        { original: false },
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-x/events/1.json`]: eventBody(
        1,
        "StepStarted",
      ),
    };
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /event runs\/run-x\/events\/0\.json bytes diverge from the prior tree/,
    );
  });

  test("accepts a prospective tree that appends a new event while preserving prior bytes", async () => {
    const seq0 = eventBody(0, "RunStarted");
    const prior = {
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-x/events/0.json`]: seq0,
    };
    const prospective = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-x/events/0.json`]: seq0,
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-x/events/1.json`]: eventBody(
        1,
        "StepStarted",
      ),
    };
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(true);
  });

  test("accepts the first push (no prior tree) as inherently append-only", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-x/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
    });
    expect(r.ok).toBe(true);
  });

  test("rejects a prospective tree that truncates an existing event blob", async () => {
    const prior = {
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-x/events/0.json`]: eventBody(
        0,
        "RunStarted",
        { padding: "x".repeat(64) },
      ),
    };
    const prospective = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-x/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
    };
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/bytes diverge from the prior tree/);
  });
});

describe("workflowRunKindHandler.validatePush — blobs subtree", () => {
  // The production `BlobSubstrate` adapter spills any output whose
  // JSON-stringified form exceeds 1 MiB to
  // `runs/<runId>/blobs/<sha256-hex>`. The key is a lowercase
  // 64-character sha256 hex string. The blob value is opaque bytes;
  // immutability is enforced by prior-tree byte-equality (mirroring
  // the consumed-entry discipline in the claim-check subtree).
  //
  // The regression fixture below mirrors what the BlobSubstrate adapter
  // commits when `recordOutput` is called with a value whose
  // JSON-stringified length exceeds the inline threshold: a blob keyed
  // by the sha256 of the payload bytes, sized comfortably above 1 MiB.

  const BLOB_KEY_A =
    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
  const BLOB_KEY_B =
    "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
  const LARGE_BLOB_BYTES = "x".repeat(1_500_000);

  function blobsTree(
    runId: string,
    blobs: Record<string, string>,
  ): Record<string, string> {
    const tree: Record<string, string> = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/${runId}/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
    };
    for (const [key, body] of Object.entries(blobs)) {
      tree[
        `${WORKFLOW_RUN_RUNS_PREFIX}/${runId}/${WORKFLOW_RUN_BLOBS_DIR}/${key}`
      ] = body;
    }
    return tree;
  }

  test("regression: accepts a 1.5 MiB blob committed under runs/<runId>/blobs/<sha256>", async () => {
    const tree = blobsTree("run-spill", { [BLOB_KEY_A]: LARGE_BLOB_BYTES });
    const r = await validate(tree);
    expect(r.ok).toBe(true);
  });

  test("accepts a new blob whose key is a valid sha256 hex string", async () => {
    const tree = blobsTree("run-a", { [BLOB_KEY_A]: "payload-bytes" });
    const r = await validate(tree);
    expect(r.ok).toBe(true);
  });

  test("rejects a blob whose key is not a 64-char lowercase sha256 hex string", async () => {
    const tree = blobsTree("run-a", { "not-a-hash.bin": "payload-bytes" });
    const r = await validate(tree);
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/blob filename .* does not match/);
  });

  test("rejects a blob whose key has uppercase hex (non-canonical sha256)", async () => {
    const upper = BLOB_KEY_A.toUpperCase();
    const tree = blobsTree("run-a", { [upper]: "payload-bytes" });
    const r = await validate(tree);
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/blob filename .* does not match/);
  });

  test("rejects a mutated blob whose prior-tree bytes differ", async () => {
    const prior = blobsTree("run-a", { [BLOB_KEY_A]: "original-bytes" });
    const prospective = blobsTree("run-a", { [BLOB_KEY_A]: "mutated-bytes!" });
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /blob runs\/run-a\/blobs\/.* bytes diverge from the prior tree/,
    );
  });

  test("rejects a prior blob that the new commit replaces with a tree", async () => {
    const prior = blobsTree("run-a", { [BLOB_KEY_A]: "original-bytes" });
    const prospective = blobsTree("run-a", { [`${BLOB_KEY_A}/nested`]: "x" });
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /blob runs\/run-a\/blobs\/[0-9a-f]{64} bytes diverge from the prior tree \(a tree vs blob OID [0-9a-f]{40}\)/,
    );
  });

  test("accepts an idempotent re-write of an existing blob with identical bytes", async () => {
    const bytes = "stable-bytes";
    const prior = blobsTree("run-a", { [BLOB_KEY_A]: bytes });
    const prospective = blobsTree("run-a", { [BLOB_KEY_A]: bytes });
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(true);
  });

  test("accepts appending a new blob alongside an existing immutable blob", async () => {
    const prior = blobsTree("run-a", { [BLOB_KEY_A]: "first-bytes" });
    const prospective = blobsTree("run-a", {
      [BLOB_KEY_A]: "first-bytes",
      [BLOB_KEY_B]: "second-bytes",
    });
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(true);
  });

  test("a prior tree at a blob path counts as absent, so the blob is newly added", async () => {
    // The prior tree holds no bytes at the path, as `priorReadBlob`
    // returns null for a tree, so the prospective blob has nothing to
    // diverge from.
    const prior = {
      ...blobsTree("run-a", {}),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/${WORKFLOW_RUN_BLOBS_DIR}/${BLOB_KEY_A}/nested`]:
        "nested-bytes",
    };
    const prospective = blobsTree("run-a", { [BLOB_KEY_A]: "payload-bytes" });
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(true);
  });
});

describe("workflowRunKindHandler.validatePush — mail parts subtree", () => {
  // The workflow-host ingest commits inbound-mail mail part bytes as real
  // files under `runs/<runId>/parts/<urlEncoded(identity)>/<index>-<name>`,
  // one directory per inbound message and one file per mail part. The bytes
  // are opaque and immutable; immutability is enforced by prior-tree git-OID
  // equality (the filename is not content-addressed, so a same-path rewrite
  // must be caught by comparing content, and the OID compare avoids re-reading
  // the bytes on every commit that touches the run).

  const SEGMENT = encodeURIComponent("<msg-1@host>");
  const SEGMENT_B = encodeURIComponent("<msg-2@host>");

  function partsTree(
    runId: string,
    files: Record<string, string>,
    opts: { withEvent?: boolean } = {},
  ): Record<string, string> {
    const tree: Record<string, string> = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
    };
    if (opts.withEvent !== false) {
      tree[`${WORKFLOW_RUN_RUNS_PREFIX}/${runId}/events/0.json`] = eventBody(
        0,
        "RunStarted",
      );
    }
    for (const [rel, body] of Object.entries(files)) {
      tree[
        `${WORKFLOW_RUN_RUNS_PREFIX}/${runId}/${WORKFLOW_RUN_PARTS_DIR}/${rel}`
      ] = body;
    }
    return tree;
  }

  test("accepts a valid mail part tree alongside the run's events", async () => {
    const r = await validate(
      partsTree("run-a", {
        [`${SEGMENT}/0-photo.png`]: "png-bytes",
        [`${SEGMENT}/1-report.pdf`]: "pdf-bytes",
      }),
    );
    expect(r.ok).toBe(true);
  });

  test("accepts mail parts in the pre-first-event window (grants.json, no events)", async () => {
    // The supervisor commits mail part bytes before firing the trigger, so
    // the mail parts land in a commit that carries no `events/` subtree yet.
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/${WORKFLOW_RUN_GRANTS_FILE}`]: "{}",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/${WORKFLOW_RUN_PARTS_DIR}/${SEGMENT}/0-photo.png`]:
        "png-bytes",
    });
    expect(r.ok).toBe(true);
  });

  test("rejects a message segment that does not round-trip URL-encoding", async () => {
    const r = await validate(
      partsTree("run-a", { ["a b/0-photo.png"]: "png-bytes" }),
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /mail part message segment .* does not round-trip/,
    );
  });

  test("rejects a filename that does not match <index>-<name>", async () => {
    const r = await validate(
      partsTree("run-a", { [`${SEGMENT}/photo.png`]: "png-bytes" }),
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /mail part filename .* does not match <index>-<name>/,
    );
  });

  test("rejects a blob dangling directly at parts/<segment>", async () => {
    // A blob committed at the message-segment path (no <index>-<name> file
    // beneath it) lists as an empty directory and must be rejected.
    const r = await validate(
      partsTree("run-a", { [SEGMENT]: "not-a-directory" }),
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /mail part message segment .* is not a directory carrying mail part files/,
    );
  });

  test("rejects a message segment over the path-component byte limit", async () => {
    const longSegment = "a".repeat(256);
    const r = await validate(
      partsTree("run-a", { [`${longSegment}/0-photo.png`]: "png-bytes" }),
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/exceeds the 255-byte path-component limit/);
  });

  test("rejects a mail part filename over the path-component byte limit", async () => {
    const longName = `0-${"a".repeat(254)}`;
    const r = await validate(
      partsTree("run-a", { [`${SEGMENT}/${longName}`]: "png-bytes" }),
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/exceeds the 255-byte path-component limit/);
  });

  test("rejects a mutated mail part whose prior-tree bytes differ", async () => {
    const prior = partsTree("run-a", {
      [`${SEGMENT}/0-photo.png`]: "original-bytes",
    });
    const prospective = partsTree("run-a", {
      [`${SEGMENT}/0-photo.png`]: "mutated-bytes!",
    });
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /mail part runs\/run-a\/parts\/.* bytes diverge from the prior tree/,
    );
  });

  test("accepts an idempotent re-write of a mail part with identical bytes", async () => {
    const bytes = "stable-bytes";
    const prior = partsTree("run-a", {
      [`${SEGMENT}/0-photo.png`]: bytes,
    });
    const prospective = partsTree("run-a", {
      [`${SEGMENT}/0-photo.png`]: bytes,
    });
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(true);
  });

  test("rejects deleting a prior mail part (append-only)", async () => {
    const prior = partsTree("run-a", {
      [`${SEGMENT}/0-photo.png`]: "png-bytes",
    });
    // Prospective keeps the run and its event but drops the mail part file.
    const prospective = partsTree("run-a", {}, { withEvent: true });
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /mail part runs\/run-a\/parts\/.* present in the prior tree is missing/,
    );
  });

  test("accepts appending a new mail part alongside an existing immutable one", async () => {
    const prior = partsTree("run-a", {
      [`${SEGMENT}/0-photo.png`]: "first-bytes",
    });
    const prospective = partsTree("run-a", {
      [`${SEGMENT}/0-photo.png`]: "first-bytes",
      [`${SEGMENT_B}/0-audio.mp3`]: "second-bytes",
    });
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(true);
  });

  test("rejects a nested directory in place of a mail part file", async () => {
    // The `<index>-<name>` shape is permissive, so a directory named `0-foo`
    // must be rejected rather than admitting a nested subtree.
    const r = await validate(
      partsTree("run-a", { [`${SEGMENT}/0-foo/deep.png`]: "png-bytes" }),
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /mail part runs\/run-a\/parts\/.* is a directory; each mail part must be a single file/,
    );
  });

  test("enforces mail part immutability under changedPathPrefixes scoping", async () => {
    // The production write path validates a bounded change set; exercise the
    // scoped path rather than only the validate-all path the cases above use.
    const scope = new Set([`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/`]);
    const prior = partsTree("run-a", {
      [`${SEGMENT}/0-photo.png`]: "original-bytes",
    });

    const mutated = await validate(
      partsTree("run-a", {
        [`${SEGMENT}/0-photo.png`]: "mutated-bytes!",
      }),
      { priorFiles: prior, changedPathPrefixes: scope },
    );
    expect(mutated.ok).toBe(false);
    if (mutated.ok) throw new Error("unreachable");
    expect(mutated.reason).toMatch(/bytes diverge from the prior tree/);

    const deleted = await validate(
      partsTree("run-a", {}, { withEvent: true }),
      { priorFiles: prior, changedPathPrefixes: scope },
    );
    expect(deleted.ok).toBe(false);
    if (deleted.ok) throw new Error("unreachable");
    expect(deleted.reason).toMatch(/present in the prior tree is missing/);
  });
});

describe("workflowRunKindHandler.validatePush — mailbox subtree", () => {
  // The substrate mailbox backing commits the deployment's durable inbox
  // under `mailbox/INBOX/`: a MUTABLE `index.json` rewritten on each flush
  // plus `<uid>.eml` message blobs carrying raw signed bytes. `<uid>` is a
  // decimal integer >= 1. A RETAINED message blob is held immutable via
  // prior-tree byte equality, mirroring the `runs/<runId>/blobs/`
  // discipline; a prior blob may be ABSENT (a legal expunge). The index is
  // exempt from byte equality but must persist once it existed.

  const INBOX = `${WORKFLOW_RUN_MAILBOX_PREFIX}/${WORKFLOW_RUN_MAILBOX_INBOX_DIR}`;

  function mailboxTree(
    entries: Record<string, string>,
  ): Record<string, string> {
    const tree: Record<string, string> = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
    };
    for (const [rel, body] of Object.entries(entries)) {
      tree[`${INBOX}/${rel}`] = body;
    }
    return tree;
  }

  function mailboxIndex(
    uidNext: number,
    uidValidity = 1,
    uids: readonly number[] = [],
    expunged: readonly number[] = [],
  ): string {
    return JSON.stringify({
      version: MAILBOX_INDEX_VERSION,
      uidValidity,
      uidNext,
      highestModSeq: uids.length + expunged.length,
      messages: uids.map((uid, i) => ({
        uid,
        modseq: i + 1,
        flags: [],
        envelope: {
          messageId: `<${String(uid)}@example.com>`,
          from: "sender@example.com",
          to: ["agent@example.com"],
          subject: "hello",
          date: null,
          inReplyTo: null,
          references: [],
          interchangeType: null,
          interchangeCorrelationId: null,
        },
      })),
      expunged: expunged.map((uid, i) => ({
        uid,
        modseq: uids.length + i + 1,
      })),
    });
  }

  test("accepts a well-formed mailbox with an index and a message", async () => {
    const r = await validate(
      mailboxTree({
        [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(2),
        "1.eml": "raw-signed-message-bytes",
      }),
    );
    expect(r.ok).toBe(true);
  });

  test("accepts a mailbox alongside a runs sibling", async () => {
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
          0,
          "RunStarted",
        ),
        [`${INBOX}/${WORKFLOW_RUN_MAILBOX_INDEX_FILE}`]: mailboxIndex(3),
        [`${INBOX}/1.eml`]: "first",
        [`${INBOX}/2.eml`]: "second",
      },
      { principal: WORKFLOW_PROCESS_PRINCIPAL },
    );
    expect(r.ok).toBe(true);
  });

  test("accepts a mutated index alongside an immutable message", async () => {
    const prior = mailboxTree({
      [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(2),
      "1.eml": "raw-bytes",
    });
    const prospective = mailboxTree({
      [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(3),
      "1.eml": "raw-bytes",
      "2.eml": "more-bytes",
    });
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(true);
  });

  test("rejects an unexpected entry directly under mailbox/", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_MAILBOX_PREFIX}/OUTBOX/1.eml`]: "bytes",
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/mailbox subtree contains unexpected entry/);
  });

  test("rejects an unexpected entry under mailbox/INBOX/", async () => {
    const r = await validate(
      mailboxTree({
        [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: "{}",
        "notes.txt": "stray",
      }),
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/does not match .* or <uid>\.eml/);
  });

  test("rejects a message uid of zero", async () => {
    const r = await validate(mailboxTree({ "0.eml": "bytes" }));
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/does not match .* or <uid>\.eml/);
  });

  test("rejects a message uid with a leading zero", async () => {
    const r = await validate(mailboxTree({ "01.eml": "bytes" }));
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/does not match .* or <uid>\.eml/);
  });

  test("rejects a nested directory in place of a message file", async () => {
    const r = await validate(mailboxTree({ "1.eml/deep.bin": "bytes" }));
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /mailbox message .* is a directory; each message must be a single \.eml file/,
    );
  });

  test("rejects a directory in place of the index file", async () => {
    const r = await validate(
      mailboxTree({ [`${WORKFLOW_RUN_MAILBOX_INDEX_FILE}/nested.json`]: "{}" }),
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/the mailbox index must be a single file/);
  });

  test("rejects a blob dangling directly at mailbox/INBOX", async () => {
    // A blob committed at `mailbox/INBOX` (no entries beneath it) lists as
    // an empty directory and must be rejected, mirroring the mail-parts
    // dangling-blob guard.
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [INBOX]: "not-a-directory",
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/is a blob, not a directory/);
  });

  test("rejects a mutated message whose prior-tree bytes differ", async () => {
    const prior = mailboxTree({ "1.eml": "original-bytes" });
    const prospective = mailboxTree({ "1.eml": "mutated-bytes!" });
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /mailbox message mailbox\/INBOX\/1\.eml bytes diverge from the prior tree/,
    );
  });

  test("accepts an idempotent re-write of a message with identical bytes", async () => {
    const bytes = "stable-bytes";
    const prior = mailboxTree({ "1.eml": bytes });
    const prospective = mailboxTree({ "1.eml": bytes });
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(true);
  });

  test("accepts expunging a prior message while the index persists", async () => {
    // The agent physically removes a message from the live INBOX. The
    // index is rewritten (mutable) and retained; the `<uid>.eml` blob is
    // dropped from the tree but survives in git history because a
    // workflow-run repo is never GC'd.
    const prior = mailboxTree({
      [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(2),
      "1.eml": "raw-bytes",
    });
    // Prospective keeps the index but drops the message blob.
    const prospective = mailboxTree({
      [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(2),
    });
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(true);
  });

  test("still holds a retained message immutable while its sibling is expunged", async () => {
    // Expunging uid 1 is legal, but a co-committed mutation of the retained
    // uid 2 must still be rejected -- expunge relaxes the deletion direction,
    // not the byte-equality of messages that stay.
    const prior = mailboxTree({
      [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(3),
      "1.eml": "first",
      "2.eml": "second",
    });
    const prospective = mailboxTree({
      [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(3),
      "2.eml": "second-mutated",
    });
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /mailbox message mailbox\/INBOX\/2\.eml bytes diverge from the prior tree/,
    );
  });

  test("rejects dropping the whole mailbox subtree (index continuity)", async () => {
    // Dropping the whole `mailbox/` subtree removes the index, which would
    // reset uidValidity/uidNext on the next open and force uid reuse from 1.
    // A real backing keeps index.json even after expunging every message, so
    // this rejects only the pathological whole-subtree drop.
    const prior = mailboxTree({
      [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(2),
      "1.eml": "raw-bytes",
    });
    const prospective = { [WORKFLOW_RUN_GITIGNORE_PATH]: "" };
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/the mailbox index must persist/);
  });

  test("rejects an index that does not parse", async () => {
    const r = await validate(
      mailboxTree({ [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: "{}" }),
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /mailbox index mailbox\/INBOX\/index\.json is not valid/,
    );
  });

  test("rejects an index whose uidNext is past the 32-bit UID space", async () => {
    const r = await validate(
      mailboxTree({
        [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(2 ** 32 + 1),
      }),
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/uidNext must be at most 4294967295/);
  });

  test("rejects an index that lowers uidNext", async () => {
    const r = await validate(
      mailboxTree({ [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(2) }),
      {
        priorFiles: mailboxTree({
          [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(5),
        }),
      },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/lowers uidNext from 5 to 2/);
  });

  test("rejects an index that adds a uid below the prior uidNext", async () => {
    const r = await validate(
      mailboxTree({
        [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(6, 1, [1, 3]),
      }),
      {
        priorFiles: mailboxTree({
          [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(5, 1, [1]),
        }),
      },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/adds uid 3 below the prior uidNext 5/);
  });

  test("accepts an index that numbers the messages it adds from the prior uidNext", async () => {
    const r = await validate(
      mailboxTree({
        [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(7, 1, [1, 5, 6]),
      }),
      {
        priorFiles: mailboxTree({
          [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(5, 1, [1, 2]),
        }),
      },
    );
    if (!r.ok) throw new Error(r.reason);
  });

  test("accepts an index that moves a message to its tombstones", async () => {
    const r = await validate(
      mailboxTree({
        [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(5, 1, [1], [2]),
      }),
      {
        priorFiles: mailboxTree({
          [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(5, 1, [1, 2]),
        }),
      },
    );
    if (!r.ok) throw new Error(r.reason);
  });

  for (const { name, index, prior, reason } of [
    {
      name: "names a message at or past its own uidNext",
      index: mailboxIndex(6, 1, [1, 50]),
      prior: mailboxIndex(5, 1, [1]),
      reason: /messages\[1\]\.uid must be a uid below uidNext 6 \(was 50\)/,
    },
    {
      name: "is a first push naming a message past its own uidNext",
      index: mailboxIndex(1, 1, [50]),
      prior: null,
      reason: /messages\[0\]\.uid must be a uid below uidNext 1 \(was 50\)/,
    },
    {
      name: "names an expunged uid past its own uidNext",
      index: mailboxIndex(6, 1, [1], [99]),
      prior: mailboxIndex(5, 1, [1]),
      reason: /expunged\[0\]\.uid must be a uid below uidNext 6 \(was 99\)/,
    },
    {
      name: "repeats a new uid",
      index: mailboxIndex(6, 1, [5, 5]),
      prior: mailboxIndex(5),
      reason: /messages\[1\]\.uid must be a uid no other entry holds \(was 5\)/,
    },
    {
      name: "repeats a uid the prior index held",
      index: mailboxIndex(51, 1, [1, 50, 50]),
      prior: mailboxIndex(51, 1, [1, 50]),
      reason:
        /messages\[2\]\.uid must be a uid no other entry holds \(was 50\)/,
    },
    {
      name: "holds a uid both live and expunged",
      index: mailboxIndex(7, 1, [1, 5], [5]),
      prior: mailboxIndex(5, 1, [1]),
      reason: /expunged\[0\]\.uid must be a uid no other entry holds \(was 5\)/,
    },
    {
      name: "names a fractional uid",
      index: mailboxIndex(7, 1, [1, 5.5]),
      prior: mailboxIndex(5, 1, [1]),
      reason: /messages\[1\]\.uid must be an integer/,
    },
  ]) {
    test(`rejects an index that ${name}`, async () => {
      const r = await validate(
        mailboxTree({ [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: index }),
        prior === null
          ? {}
          : {
              priorFiles: mailboxTree({
                [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: prior,
              }),
            },
      );
      expect(r.ok).toBe(false);
      if (r.ok) throw new Error("unreachable");
      expect(r.reason).toMatch(reason);
    });
  }

  test("rejects an index that changes uidValidity", async () => {
    const r = await validate(
      mailboxTree({ [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(5, 2) }),
      {
        priorFiles: mailboxTree({
          [WORKFLOW_RUN_MAILBOX_INDEX_FILE]: mailboxIndex(5, 1),
        }),
      },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/changes uidValidity from 1 to 2/);
  });
});

describe("workflowRunAuthorize — repoId guard", () => {
  test("rejects calls when repoId.kind is not workflow-run", () => {
    const r = workflowRunAuthorize(
      { kind: "hub" } as Principal,
      { kind: "skill", id: "dep-1" } as RepoId,
      REF,
      "createPack",
    );
    expect(r.allowed).toBe(false);
    if (r.allowed) throw new Error("unreachable");
    expect(r.reason).toMatch(/non-workflow-run repo/);
  });
});

describe("workflowRunAuthorize — hub principal", () => {
  test("allowed for every action", () => {
    const repo: RepoId = { kind: "workflow-run", id: "dep-1" };
    for (const action of [
      "init",
      "writeTree",
      "receivePack",
      "createPack",
      "resolveRef",
    ] as const) {
      const r = workflowRunAuthorize(
        { kind: "hub" } as Principal,
        repo,
        REF,
        action,
      );
      expect(r.allowed).toBe(true);
    }
  });
});

describe("workflowRunAuthorize — workflow-process principal", () => {
  const REPO: RepoId = { kind: "workflow-run", id: "dep-1" };

  test("allowed for full read+write on its own deployment", () => {
    const principal = {
      kind: "workflow-process",
      anchorRunId: "dep-1",
      runId: "run-a",
    } as Principal;
    for (const action of [
      "init",
      "writeTree",
      "receivePack",
      "createPack",
      "resolveRef",
    ] as const) {
      const r = workflowRunAuthorize(principal, REPO, REF, action);
      expect(r.allowed).toBe(true);
    }
  });

  test("allowed without runId field (the per-call runId is optional)", () => {
    const principal = {
      kind: "workflow-process",
      anchorRunId: "dep-1",
    } as Principal;
    const r = workflowRunAuthorize(principal, REPO, REF, "writeTree");
    expect(r.allowed).toBe(true);
  });

  test("denied when targeting another deployment's repo", () => {
    const principal = {
      kind: "workflow-process",
      anchorRunId: "dep-other",
    } as Principal;
    const r = workflowRunAuthorize(principal, REPO, REF, "writeTree");
    expect(r.allowed).toBe(false);
    if (r.allowed) throw new Error("unreachable");
    expect(r.reason).toMatch(/cannot access workflow-run/);
  });

  test("malformed workflow-process principal is denied", () => {
    const principal = { kind: "workflow-process" } as Principal;
    const r = workflowRunAuthorize(principal, REPO, REF, "writeTree");
    expect(r.allowed).toBe(false);
    if (r.allowed) throw new Error("unreachable");
    expect(r.reason).toMatch(/workflow-process principal is malformed/);
  });
});

describe("workflowRunKindHandler.validatePush — workflow-process path-scope fail-closed", () => {
  // The production substrate is wired against `workflowRunAuthorize`,
  // which rejects malformed workflow-process principals at
  // `gateAccess` BEFORE `validatePush` runs. A substrate wired with a
  // permissive authorize (e.g. test harnesses using `allowAll`) can
  // let a malformed principal reach `validatePush`; the path-scope
  // helper must fail closed there instead of silently waving the
  // principal through, since the runId scoping below depends on the
  // parsed principal carrying a valid `anchorRunId`.
  test("a malformed workflow-process principal reaching validatePush rejects with a structured reason", async () => {
    const principal: Principal = { kind: "workflow-process" };
    const events = {
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
        { consumedMessageId: "msg-1" },
      ),
    };
    const result = await workflowRunKindHandler.validatePush(
      validatePushArgs({
        repoId: uniqueRepoId("wfr"),
        ref: REF,
        principal,
        files: events,
      }),
    );
    expect(result.ok).toBe(false);
    if (result.ok) throw new Error("unreachable");
    expect(result.reason).toMatch(/workflow-process principal is malformed/);
  });
});

describe("workflowRunAuthorize — supervisor principal", () => {
  const REPO: RepoId = { kind: "workflow-run", id: "dep-1" };

  test("allowed for full read+write on its own deployment", () => {
    const principal = {
      kind: "supervisor",
      anchorRunId: "dep-1",
    } as Principal;
    for (const action of [
      "init",
      "writeTree",
      "receivePack",
      "createPack",
      "resolveRef",
    ] as const) {
      const r = workflowRunAuthorize(principal, REPO, REF, action);
      expect(r.allowed).toBe(true);
    }
  });

  test("denied when targeting another deployment's repo", () => {
    const principal = {
      kind: "supervisor",
      anchorRunId: "dep-other",
    } as Principal;
    const r = workflowRunAuthorize(principal, REPO, REF, "writeTree");
    expect(r.allowed).toBe(false);
    if (r.allowed) throw new Error("unreachable");
    expect(r.reason).toMatch(/cannot access workflow-run/);
  });

  test("malformed supervisor principal is denied", () => {
    const principal = { kind: "supervisor" } as Principal;
    const r = workflowRunAuthorize(principal, REPO, REF, "writeTree");
    expect(r.allowed).toBe(false);
    if (r.allowed) throw new Error("unreachable");
    expect(r.reason).toMatch(/supervisor principal is malformed/);
  });
});

describe("workflowRunAuthorize — sidecar principal", () => {
  const REPO: RepoId = { kind: "workflow-run", id: "dep-1" };

  test("createPack / resolveRef allowed", () => {
    const sidecar = { kind: "sidecar", agentId: "agent-1" } as Principal;
    expect(workflowRunAuthorize(sidecar, REPO, REF, "createPack").allowed).toBe(
      true,
    );
    expect(workflowRunAuthorize(sidecar, REPO, REF, "resolveRef").allowed).toBe(
      true,
    );
  });

  test("writeTree / receivePack / init denied", () => {
    const sidecar = { kind: "sidecar", agentId: "agent-1" } as Principal;
    for (const action of ["init", "writeTree", "receivePack"] as const) {
      const r = workflowRunAuthorize(sidecar, REPO, REF, action);
      expect(r.allowed).toBe(false);
      if (r.allowed) throw new Error("unreachable");
      expect(r.reason).toMatch(/sidecars may only read workflow-run/);
    }
  });

  test("malformed sidecar principal is denied", () => {
    const malformed = { kind: "sidecar" } as Principal;
    const r = workflowRunAuthorize(malformed, REPO, REF, "createPack");
    expect(r.allowed).toBe(false);
    if (r.allowed) throw new Error("unreachable");
    expect(r.reason).toMatch(/sidecar principal is malformed/);
  });
});

describe("workflowRunAuthorize — user principal", () => {
  const REPO: RepoId = { kind: "workflow-run", id: "dep-1" };

  function farFuture(): number {
    return Date.now() + 60_000;
  }

  function userPrincipal(
    overrides: {
      effect?: "allow" | "deny";
      resource?: string;
      grantVerb?: string;
      refPattern?: string;
      actions?: string[];
      expiresAt?: number;
    } = {},
  ): Principal {
    return {
      kind: "user",
      principalId: "user-1",
      tenantId: "tenant-1",
      authz: {
        effect: overrides.effect ?? "allow",
        resource: overrides.resource ?? "workflow-run:dep-1",
        grantVerb: overrides.grantVerb ?? "read",
      },
      tokenClaims: {
        refPattern: overrides.refPattern ?? "refs/heads/**",
        actions: overrides.actions ?? ["createPack", "resolveRef"],
        expiresAt: overrides.expiresAt ?? farFuture(),
      },
    } as Principal;
  }

  test("allowed when claims and verdict agree", () => {
    const r = workflowRunAuthorize(userPrincipal(), REPO, REF, "createPack");
    expect(r.allowed).toBe(true);
  });

  test("bulk read uses '*' ref and bypasses refPattern check", () => {
    const r = workflowRunAuthorize(
      userPrincipal({ refPattern: "refs/heads/release-*" }),
      REPO,
      "*",
      "resolveRef",
    );
    expect(r.allowed).toBe(true);
  });

  test("malformed user principal is denied", () => {
    const badPrincipal = { kind: "user", principalId: "u" } as Principal;
    const r = workflowRunAuthorize(badPrincipal, REPO, REF, "createPack");
    expect(r.allowed).toBe(false);
    if (r.allowed) throw new Error("unreachable");
    expect(r.reason).toMatch(/user principal is malformed/);
  });

  test("denied when tokenClaims.actions does not include the requested action", () => {
    const r = workflowRunAuthorize(
      userPrincipal({ actions: ["resolveRef"] }),
      REPO,
      REF,
      "createPack",
    );
    expect(r.allowed).toBe(false);
    if (r.allowed) throw new Error("unreachable");
    expect(r.reason).toMatch(/token does not grant action createPack/);
  });

  test("denied when refPattern does not match the requested ref", () => {
    const r = workflowRunAuthorize(
      userPrincipal({ refPattern: "refs/heads/release-*" }),
      REPO,
      REF,
      "createPack",
    );
    expect(r.allowed).toBe(false);
    if (r.allowed) throw new Error("unreachable");
    expect(r.reason).toMatch(/refPattern .* does not match/);
  });

  test("denied when the token is expired", () => {
    const r = workflowRunAuthorize(
      userPrincipal({ expiresAt: Date.now() - 1 }),
      REPO,
      REF,
      "createPack",
    );
    expect(r.allowed).toBe(false);
    if (r.allowed) throw new Error("unreachable");
    expect(r.reason).toMatch(/token expired/);
  });

  test("denied when verdict.resource targets a different workflow-run id", () => {
    const r = workflowRunAuthorize(
      userPrincipal({ resource: "workflow-run:dep-other" }),
      REPO,
      REF,
      "createPack",
    );
    expect(r.allowed).toBe(false);
    if (r.allowed) throw new Error("unreachable");
    expect(r.reason).toMatch(/authz verdict resource .* does not match/);
  });

  test("denied when verdict.resource has the wrong kind prefix", () => {
    const r = workflowRunAuthorize(
      userPrincipal({ resource: "workflow:dep-1" }),
      REPO,
      REF,
      "createPack",
    );
    expect(r.allowed).toBe(false);
    if (r.allowed) throw new Error("unreachable");
    expect(r.reason).toMatch(/authz verdict resource .* does not match/);
  });

  test("denied when verdict.grantVerb does not match the action's verb", () => {
    const r = workflowRunAuthorize(
      userPrincipal({ grantVerb: "write" }),
      REPO,
      REF,
      "createPack",
    );
    expect(r.allowed).toBe(false);
    if (r.allowed) throw new Error("unreachable");
    expect(r.reason).toMatch(/authz verdict grantVerb .* does not match/);
  });

  test("denied when verdict effect is deny even though all sanity checks pass", () => {
    const r = workflowRunAuthorize(
      userPrincipal({ effect: "deny" }),
      REPO,
      REF,
      "createPack",
    );
    expect(r.allowed).toBe(false);
    if (r.allowed) throw new Error("unreachable");
    expect(r.reason).toMatch(/authz verdict denied/);
  });

  test("write action requires write grantVerb and matching claims", () => {
    const r = workflowRunAuthorize(
      userPrincipal({ actions: ["receivePack"], grantVerb: "write" }),
      REPO,
      REF,
      "receivePack",
    );
    expect(r.allowed).toBe(true);
  });
});

describe("workflowRunAuthorize — unknown principal", () => {
  test("denied with a generic reason", () => {
    const r = workflowRunAuthorize(
      { kind: "robot" } as Principal,
      { kind: "workflow-run", id: "dep-1" },
      REF,
      "createPack",
    );
    expect(r.allowed).toBe(false);
    if (r.allowed) throw new Error("unreachable");
    expect(r.reason).toMatch(/unknown principal kind/);
  });
});

// ---------------------------------------------------------------------
// Claim-check substrate tests.

const ADDRESS = "alice@example.com";
const ADDRESS_SEG = encodeURIComponent(ADDRESS);
// The authenticated sender of the mail that the claim-check API tests enqueue.
const SENDER = "bob@example.com";

/** The delivery key that `enqueueInbox` files a mail from `sender` under. */
function keyOf(messageId: string, sender = SENDER): Promise<string> {
  return deriveDeliveryKey(sender, messageId);
}

function inboxPathFor(seg: string, receivedAt: number, messageId: string) {
  return `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${seg}/${WORKFLOW_RUN_INBOX_DIR}/${String(receivedAt)}-${messageId}.json`;
}

function processingPathFor(seg: string, receivedAt: number, messageId: string) {
  return `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${seg}/${WORKFLOW_RUN_PROCESSING_DIR}/${String(receivedAt)}-${messageId}.json`;
}

function consumedPathFor(seg: string, messageId: string) {
  return `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${seg}/${WORKFLOW_RUN_CONSUMED_DIR}/${messageId}.json`;
}

function watermarkPathFor(seg: string) {
  return `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${seg}/${WORKFLOW_RUN_WATERMARK_FILE}`;
}

function watermarkBody(watermark: number): string {
  return JSON.stringify({ watermark });
}

function inboxBody(
  messageId: string,
  receivedAt: number,
  address = ADDRESS,
): string {
  return JSON.stringify({
    messageId,
    receivedAt,
    address,
  });
}

function consumedBody(
  messageId: string,
  receivedAt: number,
  runId: string,
  consumedAt: number,
  address = ADDRESS,
): string {
  return JSON.stringify({
    messageId,
    receivedAt,
    address,
    runId,
    consumedAt,
  });
}

describe("workflowRunKindHandler.validatePush — claim-check subtree shape", () => {
  test("accepts an inbox entry carrying a since-removed envelope field", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [inboxPathFor(ADDRESS_SEG, 100, "msg-1")]: JSON.stringify({
        messageId: "msg-1",
        receivedAt: 100,
        address: ADDRESS,
        mailAuditRef: { store: "audit", path: "mail/msg-1" },
      }),
    });
    expect(r.ok).toBe(true);
  });

  test("accepts a single inbox entry with a well-formed envelope", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [inboxPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxBody("msg-1", 100),
    });
    expect(r.ok).toBe(true);
  });

  test("accepts inbox + a future processing entry only when prior tree carried the inbox", async () => {
    const inboxEntry = inboxBody("msg-1", 100);
    const prior = {
      [inboxPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxEntry,
    };
    const prospective = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [processingPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxEntry,
    };
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(true);
  });

  test("rejects an address segment that does not round-trip URL-encoding", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_ADDRESSES_PREFIX}/raw@addr/${WORKFLOW_RUN_INBOX_DIR}/100-msg-1.json`]:
        inboxBody("msg-1", 100, "raw@addr"),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/does not round-trip URL-encoding/);
  });

  test("rejects an unexpected subdirectory under an address", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_ADDRESSES_PREFIX}/${ADDRESS_SEG}/stray/x.json`]: "{}",
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/contains unexpected entry "stray"/);
  });

  test("rejects an inbox filename that does not match <receivedAt>-<identity>.json", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_ADDRESSES_PREFIX}/${ADDRESS_SEG}/${WORKFLOW_RUN_INBOX_DIR}/no-receivedat.json`]:
        inboxBody("msg-1", 100),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /inbox filename .* does not match <receivedAt>-<identity>\.json/,
    );
  });

  test("rejects an inbox body whose receivedAt does not match its filename", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [inboxPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxBody("msg-1", 999),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/body\.receivedAt .* does not match filename/);
  });

  test("rejects an inbox body whose messageId does not match its filename", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [inboxPathFor(ADDRESS_SEG, 100, "msg-A")]: inboxBody("msg-B", 100),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /body identity .* does not match filename identity/,
    );
  });

  test("rejects an inbox body whose address does not match the decoded segment", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [inboxPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxBody(
        "msg-1",
        100,
        "different@example.com",
      ),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/body\.address .* does not match decoded address/);
  });

  test("rejects a consumed filename that is not <identity>.json shape", async () => {
    // Lay out a valid processing entry in the prior tree so we can
    // exercise the consumed-only filename check rather than the
    // transition check.
    const prior = {
      [processingPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxBody("msg-1", 100),
    };
    const prospective = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_ADDRESSES_PREFIX}/${ADDRESS_SEG}/${WORKFLOW_RUN_CONSUMED_DIR}/no.dot.json.bogus`]:
        consumedBody("msg-1", 100, "run-1", 200),
    };
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    // The malformed filename either trips the filename regex (no `.json`
    // suffix) or trips the messageId-mismatch — either is a structural
    // rejection at the consumed boundary.
    expect(r.reason).toMatch(/consumed filename|consumed .* does not match/);
  });

  test("rejects a tree where the same messageId appears in inbox and processing", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [inboxPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxBody("msg-1", 100),
      [processingPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxBody("msg-1", 100),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/appears in multiple queue states/);
  });

  test("rejects a tree where the same messageId appears in inbox and consumed", async () => {
    // Need a prior processing entry so the consumed entry passes the
    // transition check long enough to fail the atomicity check.
    const prior = {
      [processingPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxBody("msg-1", 100),
    };
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [inboxPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxBody("msg-1", 100),
        [consumedPathFor(ADDRESS_SEG, "msg-1")]: consumedBody(
          "msg-1",
          100,
          "run-1",
          200,
        ),
      },
      { priorFiles: prior },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/appears in multiple queue states/);
  });

  test("rejects a processing entry that has no matching prior-tree inbox entry", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [processingPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxBody("msg-1", 100),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /processing .* prior tree has no matching inbox entry/,
    );
  });

  test("rejects a consumed entry that has no matching prior-tree processing entry", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [consumedPathFor(ADDRESS_SEG, "msg-1")]: consumedBody(
        "msg-1",
        100,
        "run-1",
        200,
      ),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /consumed .* prior tree has no matching processing entry/,
    );
  });

  test("rejects a consumed envelope whose receivedAt diverges from the prior processing entry", async () => {
    const prior = {
      [processingPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxBody("msg-1", 100),
    };
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [consumedPathFor(ADDRESS_SEG, "msg-1")]: consumedBody(
          "msg-1",
          999,
          "run-1",
          200,
        ),
      },
      { priorFiles: prior },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /body\.receivedAt .* does not match the prior processing entry's receivedAt/,
    );
  });

  test("rejects a mutation to a consumed entry that already exists in the prior tree", async () => {
    const prior = {
      [consumedPathFor(ADDRESS_SEG, "msg-1")]: consumedBody(
        "msg-1",
        100,
        "run-1",
        200,
      ),
    };
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [consumedPathFor(ADDRESS_SEG, "msg-1")]: consumedBody(
          "msg-1",
          100,
          "run-2",
          200,
        ),
      },
      { priorFiles: prior },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/consumed .* bytes diverge from the prior tree/);
  });

  test("accepts a clean inbox→processing transition (atomic move via prospective tree)", async () => {
    const inboxEntry = inboxBody("msg-1", 100);
    const prior = {
      [inboxPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxEntry,
    };
    const prospective = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [processingPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxEntry,
    };
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(true);
  });

  test("accepts a clean processing→consumed transition with matching receivedAt", async () => {
    const prior = {
      [processingPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxBody("msg-1", 100),
    };
    const prospective = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [consumedPathFor(ADDRESS_SEG, "msg-1")]: consumedBody(
        "msg-1",
        100,
        "run-1",
        200,
      ),
    };
    const r = await validate(prospective, { priorFiles: prior });
    expect(r.ok).toBe(true);
  });

  test("reports as dispatch evidence only the consumed entries a push adds", async () => {
    const kept = consumedBody("msg-1", 100, "run-1", 200);
    const prior = {
      [consumedPathFor(ADDRESS_SEG, "msg-1")]: kept,
      [processingPathFor(ADDRESS_SEG, 101, "msg-2")]: inboxBody("msg-2", 101),
    };
    const prospective = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [consumedPathFor(ADDRESS_SEG, "msg-1")]: kept,
      [consumedPathFor(ADDRESS_SEG, "msg-2")]: consumedBody(
        "msg-2",
        101,
        "run-2",
        201,
      ),
    };
    const r = await validate(prospective, { priorFiles: prior });
    expect(r).toEqual({
      ok: true,
      dispatchEvidence: {
        consumed: [{ messageId: "msg-2", address: ADDRESS }],
        accepted: [],
        pruned: [],
      },
    });
  });
});

describe("workflowRunKindHandler.validatePush — unchanged subtrees", () => {
  const OTHER_ADDRESS = "carol@example.com";
  const OTHER_SEG = encodeURIComponent(OTHER_ADDRESS);
  const RUN_FILES = {
    [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
      1,
      "RunStarted",
    ),
    [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/${WORKFLOW_RUN_PARTS_DIR}/${encodeURIComponent("<msg-1@host>")}/0-body`]:
      "part",
    [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/${WORKFLOW_RUN_BLOBS_DIR}/${"a".repeat(64)}`]:
      "blob",
  };

  test("a dequeue reads only the entry it moved", async () => {
    const prior = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [inboxPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxBody("msg-1", 100),
      [inboxPathFor(ADDRESS_SEG, 200, "msg-2")]: inboxBody("msg-2", 200),
      [inboxPathFor(OTHER_SEG, 100, "msg-9")]: inboxBody(
        "msg-9",
        100,
        OTHER_ADDRESS,
      ),
      ...RUN_FILES,
    };
    const { [inboxPathFor(ADDRESS_SEG, 100, "msg-1")]: moved, ...rest } = prior;
    if (moved === undefined) throw new Error("seed is missing msg-1");
    const read: string[] = [];
    const r = await validate(
      { ...rest, [processingPathFor(ADDRESS_SEG, 100, "msg-1")]: moved },
      { priorFiles: prior, read },
    );
    expect(r.ok).toBe(true);
    expect(read).toEqual([processingPathFor(ADDRESS_SEG, 100, "msg-1")]);
  });

  test("an event append walks nothing outside the run's events", async () => {
    const prior = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [inboxPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxBody("msg-1", 100),
      ...RUN_FILES,
    };
    const read: string[] = [];
    const listed: string[] = [];
    const r = await validate(
      {
        ...prior,
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/2.json`]: eventBody(
          2,
          "RunCompleted",
        ),
      },
      { priorFiles: prior, read, listed },
    );
    expect(r.ok).toBe(true);
    const outsideEvents = (p: string) =>
      !p.startsWith(`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events`);
    expect(read.filter(outsideEvents)).toEqual([]);
    expect(
      listed
        .filter((p) => p.startsWith(`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/`))
        .filter(outsideEvents),
    ).toEqual([]);
  });

  // Each change sits next to a sibling the push leaves unchanged, which is
  // where a skip could hide it.
  const RUN_A = `${WORKFLOW_RUN_RUNS_PREFIX}/run-a`;
  const PARTS_A = `${RUN_A}/${WORKFLOW_RUN_PARTS_DIR}`;
  const MESSAGE_1 = encodeURIComponent("<msg-1@host>");
  const MESSAGE_2 = encodeURIComponent("<msg-2@host>");
  const BLOB_KEY = "b".repeat(64);
  const SIBLINGS: Record<string, string> = {
    [WORKFLOW_RUN_GITIGNORE_PATH]: "",
    [inboxPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxBody("msg-1", 100),
    [processingPathFor(ADDRESS_SEG, 50, "msg-0")]: inboxBody("msg-0", 50),
    [inboxPathFor(OTHER_SEG, 100, "msg-9")]: inboxBody(
      "msg-9",
      100,
      OTHER_ADDRESS,
    ),
    [`${RUN_A}/events/1.json`]: eventBody(1, "RunStarted"),
    [`${PARTS_A}/${MESSAGE_1}/0-body`]: "part one",
    [`${PARTS_A}/${MESSAGE_2}/0-body`]: "part two",
    [`${RUN_A}/${WORKFLOW_RUN_BLOBS_DIR}/${BLOB_KEY}`]: "blob",
    [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/1.json`]: eventBody(
      1,
      "RunStarted",
    ),
  };

  function without(
    files: Record<string, string>,
    ...paths: string[]
  ): Record<string, string> {
    for (const path of paths) {
      if (!(path in files)) throw new Error(`fixture is missing ${path}`);
    }
    return Object.fromEntries(
      Object.entries(files).filter(([path]) => !paths.includes(path)),
    );
  }

  async function rejection(
    files: Record<string, string>,
    prior: Record<string, string> = SIBLINGS,
  ): Promise<string> {
    const r = await validate(files, { priorFiles: prior });
    if (r.ok) throw new Error("expected the push to be rejected");
    return r.reason;
  }

  test("the sibling fixture is a valid tree on its own", async () => {
    const r = await validate(SIBLINGS, { priorFiles: SIBLINGS });
    expect(r.ok).toBe(true);
  });

  test("rejects deleting one mail-part message directory next to an unchanged one", async () => {
    const reason = await rejection(
      without(SIBLINGS, `${PARTS_A}/${MESSAGE_2}/0-body`),
    );
    expect(reason).toMatch(/mail part .* present in the prior tree is missing/);
  });

  test("rejects changing a mail part next to an unchanged message directory", async () => {
    const reason = await rejection({
      ...SIBLINGS,
      [`${PARTS_A}/${MESSAGE_2}/0-body`]: "part two, changed",
    });
    expect(reason).toMatch(/mail part .* bytes diverge from the prior tree/);
  });

  test("rejects an invalid inbox entry in one address next to an unchanged address", async () => {
    const reason = await rejection({
      ...SIBLINGS,
      [`${WORKFLOW_RUN_ADDRESSES_PREFIX}/${ADDRESS_SEG}/${WORKFLOW_RUN_INBOX_DIR}/no-receivedat.json`]:
        inboxBody("msg-2", 200),
    });
    expect(reason).toMatch(
      /inbox filename .* does not match <receivedAt>-<identity>\.json/,
    );
  });

  test("rejects deleting a processing entry from an address whose sibling address is unchanged", async () => {
    const reason = await rejection(
      without(SIBLINGS, processingPathFor(ADDRESS_SEG, 50, "msg-0")),
    );
    expect(reason).toMatch(
      /processing .* present in the prior tree is missing .* cannot be silently dropped/,
    );
  });

  test("rejects a move from inbox to processing that names another message", async () => {
    // A legacy Message-ID can be the very string of a delivery key, so the
    // filenames agree while the two entries name different messages.
    const { key, body } = await scopedBody(SENDER_A, "<m@x>", 100);
    const prior = {
      ...SIBLINGS,
      [inboxPathFor(ADDRESS_SEG, 100, key)]: inboxBody(key, 100),
    };
    const reason = await rejection(
      {
        ...without(prior, inboxPathFor(ADDRESS_SEG, 100, key)),
        [processingPathFor(ADDRESS_SEG, 100, key)]: body,
      },
      prior,
    );
    expect(reason).toMatch(
      /does not name the same message as the prior inbox entry/,
    );
  });

  test("rejects deleting a run blob while the run's mail parts stay unchanged", async () => {
    const reason = await rejection(
      without(SIBLINGS, `${RUN_A}/${WORKFLOW_RUN_BLOBS_DIR}/${BLOB_KEY}`),
    );
    expect(reason).toMatch(/blob .* present in the prior tree is missing/);
  });

  test("rejects removing a whole run next to an unchanged run", async () => {
    const reason = await rejection(
      without(SIBLINGS, `${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/1.json`),
    );
    expect(reason).toMatch(
      /event runs\/run-b\/events\/1\.json present in the prior tree is missing/,
    );
  });
});

// ---------------------------------------------------------------------
// End-to-end claim-check API tests against a real on-disk RepoStore.

const claimCheckTempDirs: string[] = [];

async function makeClaimCheckTempDir(prefix: string): Promise<string> {
  const d = await fs.promises.mkdtemp(path.join(os.tmpdir(), prefix));
  claimCheckTempDirs.push(d);
  return d;
}

let claimCheckSigningKey: KeyPair;

beforeAll(async () => {
  claimCheckSigningKey = await generateKeyPair();
});

afterAll(async () => {
  for (const d of claimCheckTempDirs.splice(0)) {
    await fs.promises.rm(d, { recursive: true, force: true }).catch((_e) => {
      /* best effort cleanup */
    });
  }
});

async function makeClaimCheckStore(prefix: string): Promise<{
  store: ReturnType<typeof createRepoStore>;
  repoId: RepoId;
  principal: Principal;
}> {
  const dataDir = await makeClaimCheckTempDir(prefix);
  const store = createRepoStore({
    runtime: createNodeStorageRuntime(),
    dataDir,
    signingKey: claimCheckSigningKey,
    handlers: { "workflow-run": workflowRunKindHandler },
    authorize: () => ({ allowed: true }),
  });
  const repoId: RepoId = {
    kind: "workflow-run",
    id: `dep-${Math.random().toString(36).slice(2, 10)}`,
  };
  await store.initRepo(repoId);
  return { store, repoId, principal: HUB_PRINCIPAL };
}

describe("claim-check API — enqueueInbox", () => {
  test("writes a sender-scoped inbox entry under the delivery key", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore("cc-enq-");
    const result = await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-1",
      authenticatedSender: SENDER,
      receivedAt: 100,
      rawMessage: "cmF3",
    });
    expect(result.outcome).toBe("enqueued");
    if (result.outcome !== "enqueued") throw new Error("expected enqueued");
    const key = await keyOf("msg-1");
    expect(result.inboxKey).toBe(`100-${key}`);
    const expected = {
      messageId: "msg-1",
      authenticatedSender: SENDER,
      deliveryKey: key,
      receivedAt: 100,
      address: ADDRESS,
      rawMessage: "cmF3",
    };
    expect(result.envelope).toEqual(expected);

    const repoDir = store.getRepoDir(repoId);
    const blob = await fs.promises.readFile(
      path.join(repoDir, inboxPathFor(ADDRESS_SEG, 100, key)),
      "utf-8",
    );
    const parsed: unknown = JSON.parse(blob);
    expect(parsed).toEqual(expected);
  });

  test("two enqueueInbox calls coexist in the inbox subtree", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore("cc-enq2-");
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-1",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-2",
      authenticatedSender: SENDER,
      receivedAt: 200,
    });
    const repoDir = store.getRepoDir(repoId);
    const inboxDir = path.join(
      repoDir,
      `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${ADDRESS_SEG}/${WORKFLOW_RUN_INBOX_DIR}`,
    );
    const entries = await fs.promises.readdir(inboxDir);
    expect(entries.sort()).toEqual(
      [
        `100-${await keyOf("msg-1")}.json`,
        `200-${await keyOf("msg-2")}.json`,
      ].sort(),
    );
  });

  test("returns already-present for a messageId already in processing", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-enq-dup-");
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-1",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    const outcome = await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-1",
      authenticatedSender: SENDER,
      receivedAt: 300,
    });
    expect(outcome).toEqual({
      outcome: "already-present",
      reason: "processing",
    });
  });

  // A caller acks on already-present, so the ref it read must be durable.
  test("a retry after an enqueue whose ref did not sync syncs the ref before it reports already-present", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-enq-sync-");
    const args = {
      address: ADDRESS,
      messageId: "msg-1",
      authenticatedSender: SENDER,
      receivedAt: 100,
    };
    // Create the events ref first, so the failing enqueue below syncs only
    // its directory.
    await enqueueInbox(store, principal, repoId, {
      ...args,
      messageId: "msg-0",
    });
    const refDir = path.join(store.getRepoDir(repoId), ".git", "refs", "heads");
    const synced: string[] = [];
    let failing: string | null = refDir;
    const open = fs.promises.open;
    const spy = spyOn(fs.promises, "open").mockImplementation(
      async (target, flags, mode) => {
        const handle = await open(target, flags, mode);
        const sync = handle.sync.bind(handle);
        spyOn(handle, "sync").mockImplementation(async () => {
          if (String(target) === failing) throw new Error("sync failed");
          synced.push(String(target));
          await sync();
        });
        return handle;
      },
    );
    try {
      await expect(
        enqueueInbox(store, principal, repoId, args),
      ).rejects.toThrow("not durable");
      failing = null;
      synced.length = 0;
      expect(await enqueueInbox(store, principal, repoId, args)).toEqual({
        outcome: "already-present",
        reason: "duplicate",
      });
    } finally {
      spy.mockRestore();
    }
    expect(synced).toContain(refDir);
  });
});

describe("claim-check API — hasInboxEntries", () => {
  test("reports mail no dispatch has taken yet", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-has-inbox-");
    expect(await hasInboxEntries(store, principal, repoId, ADDRESS)).toBe(
      false,
    );
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-1",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    expect(await hasInboxEntries(store, principal, repoId, ADDRESS)).toBe(true);
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    expect(await hasInboxEntries(store, principal, repoId, ADDRESS)).toBe(
      false,
    );
  });

  test("reads the committed inbox, not the checkout", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore(
      "cc-has-inbox-committed-",
    );
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-1",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    // A write that failed after deleting the checkout file leaves the entry in
    // Git alone, and one that failed before committing leaves only the file.
    const repoDir = store.getRepoDir(repoId);
    await fs.promises.rm(
      path.join(repoDir, inboxPathFor(ADDRESS_SEG, 100, await keyOf("msg-1"))),
    );
    expect(await hasInboxEntries(store, principal, repoId, ADDRESS)).toBe(true);
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    await fs.promises.writeFile(
      path.join(repoDir, inboxPathFor(ADDRESS_SEG, 200, "msg-2")),
      "{}",
    );
    expect(await hasInboxEntries(store, principal, repoId, ADDRESS)).toBe(
      false,
    );
  });
});

describe("claim-check API — markConsumed", () => {
  test("entries written with a since-removed envelope field keep moving", async () => {
    // The real handler refuses a consumed entry with no prior processing
    // entry, so seed through a permissive one.
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: await makeClaimCheckTempDir("cc-old-entries-"),
      signingKey: claimCheckSigningKey,
      handlers: {
        "workflow-run": {
          kind: "workflow-run",
          directoryPrefix: "workflow-runs",
          validatePush: () => ({ ok: true }),
          onRefUpdated: () => undefined,
        },
      },
      authorize: () => ({ allowed: true }),
    });
    const repoId: RepoId = { kind: "workflow-run", id: "dep-oldentries" };
    await store.initRepo(repoId);
    const removedField = { mailAuditRef: { store: "audit", path: "mail/x" } };
    await store.writeTree(HUB_PRINCIPAL, repoId, "refs/heads/events", {
      files: {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [inboxPathFor(ADDRESS_SEG, 100, "msg-old")]: JSON.stringify({
          messageId: "msg-old",
          receivedAt: 100,
          address: ADDRESS,
          ...removedField,
        }),
        [consumedPathFor(ADDRESS_SEG, "msg-older")]: JSON.stringify({
          messageId: "msg-older",
          receivedAt: 50,
          address: ADDRESS,
          runId: "run-W",
          consumedAt: 60,
          ...removedField,
        }),
      },
      message: "seed entries from before the field was removed",
    });

    await dequeueToProcessing(store, HUB_PRINCIPAL, repoId, ADDRESS);
    const consumed = await markConsumed(store, HUB_PRINCIPAL, repoId, {
      address: ADDRESS,
      identity: "msg-old",
      runId: "run-X",
      consumedAt: 500,
    });
    expect(consumed.envelope.receivedAt).toBe(100);

    const redelivered = await enqueueInbox(store, HUB_PRINCIPAL, repoId, {
      address: ADDRESS,
      messageId: "msg-older",
      authenticatedSender: SENDER,
      receivedAt: 50,
    });
    expect(redelivered.outcome).toBe("already-present");
  });

  test("atomic move from processing to consumed preserves originating receivedAt", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore("cc-mark-");
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-1",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    const result = await markConsumed(store, principal, repoId, {
      address: ADDRESS,
      identity: await keyOf("msg-1"),
      runId: "run-X",
      consumedAt: 500,
    });
    expect(result.envelope.runId).toBe("run-X");
    expect(result.envelope.receivedAt).toBe(100);

    const repoDir = store.getRepoDir(repoId);
    const processingDir = path.join(
      repoDir,
      `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${ADDRESS_SEG}/${WORKFLOW_RUN_PROCESSING_DIR}`,
    );
    const remaining: string[] = await fs.promises
      .readdir(processingDir)
      .catch((): string[] => []);
    expect(remaining).toEqual([]);

    const consumedPath = path.join(
      repoDir,
      consumedPathFor(ADDRESS_SEG, await keyOf("msg-1")),
    );
    await fs.promises.access(consumedPath);
  });

  test("rejects a consume without a matching processing entry", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-mark-bad-");
    await expect(
      markConsumed(store, principal, repoId, {
        address: ADDRESS,
        identity: "absent",
        runId: "run-X",
        consumedAt: 500,
      }),
    ).rejects.toThrow(NotInProcessingError);
  });

  test("rejects a second consume of the same message", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-mark-twice-");
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-1",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    const args = {
      address: ADDRESS,
      identity: await keyOf("msg-1"),
      runId: "run-X",
      consumedAt: 500,
    };
    await markConsumed(store, principal, repoId, args);
    await expect(markConsumed(store, principal, repoId, args)).rejects.toThrow(
      NotInProcessingError,
    );
  });

  test("a consume does not re-read the consumed entries it retains", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-mark-reads-");
    let reads = 0;
    const counted: RepoStore = {
      ...store,
      writeTreeDelta: (p, id, ref, args) =>
        store.writeTreeDelta(p, id, ref, {
          ...args,
          computeDelta: (parentCommitSha, prior) =>
            args.computeDelta(parentCommitSha, {
              listDirOids: prior.listDirOids,
              readBlobByOid: (oid) => {
                reads++;
                return prior.readBlobByOid(oid);
              },
            }),
        }),
    };
    const counts: number[] = [];
    for (let i = 0; i < 8; i++) {
      const messageId = `msg-${String(i)}`;
      await enqueueInbox(store, principal, repoId, {
        address: ADDRESS,
        messageId,
        authenticatedSender: SENDER,
        receivedAt: 100 + i,
      });
      await dequeueToProcessing(store, principal, repoId, ADDRESS);
      reads = 0;
      await markConsumed(counted, principal, repoId, {
        address: ADDRESS,
        identity: await keyOf(messageId),
        runId: "run-X",
        consumedAt: 500 + i,
      });
      counts.push(reads);
    }
    // Every entry is retained, so re-reading them would grow the count.
    expect(new Set(counts.slice(2)).size).toBe(1);
  });
});

// ---------------------------------------------------------------------
// Substrate-level FIFO unit test — validation criterion 4 (substrate
// half). Two messages enqueued in order, dequeued twice, then a
// mid-FIFO "crash" leaves a processing entry behind;
// `replayProcessingToInbox` must restore it under its original key so
// the next dequeue picks the same entry that the crashed worker had
// claimed.

describe("claim-check substrate FIFO invariant", () => {
  test("dequeues two messages in receivedAt order and re-dequeues after crash replay with the original key", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore("cc-fifo-");

    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-1",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-2",
      authenticatedSender: SENDER,
      receivedAt: 200,
    });

    const first = await dequeueToProcessing(store, principal, repoId, ADDRESS);
    expect(first).not.toBeNull();
    if (first === null) throw new Error("unreachable");
    expect(first.envelope.messageId).toBe("msg-1");
    expect(first.key).toBe(`100-${await keyOf("msg-1")}`);

    await markConsumed(store, principal, repoId, {
      address: ADDRESS,
      identity: await keyOf("msg-1"),
      runId: "run-1",
      consumedAt: 150,
    });

    const second = await dequeueToProcessing(store, principal, repoId, ADDRESS);
    expect(second).not.toBeNull();
    if (second === null) throw new Error("unreachable");
    expect(second.envelope.messageId).toBe("msg-2");
    expect(second.key).toBe(`200-${await keyOf("msg-2")}`);

    // Mid-FIFO crash: msg-2 stays in processing, no consumed entry
    // landed. The worker process is gone. The recovery path moves
    // processing entries back to inbox preserving the filename key.
    const replay = await replayProcessingToInbox(
      store,
      principal,
      repoId,
      ADDRESS,
    );
    expect(replay.replayedKeys).toEqual([`200-${await keyOf("msg-2")}`]);

    const reDequeue = await dequeueToProcessing(
      store,
      principal,
      repoId,
      ADDRESS,
    );
    expect(reDequeue).not.toBeNull();
    if (reDequeue === null) throw new Error("unreachable");
    expect(reDequeue.envelope.messageId).toBe("msg-2");
    expect(reDequeue.key).toBe(`200-${await keyOf("msg-2")}`);

    await markConsumed(store, principal, repoId, {
      address: ADDRESS,
      identity: await keyOf("msg-2"),
      runId: "run-2",
      consumedAt: 300,
    });

    const tipBeforeEmptyDequeue = await store.resolveRef(
      principal,
      repoId,
      WORKFLOW_RUN_CLAIM_CHECK_REF,
    );
    const finalDequeue = await dequeueToProcessing(
      store,
      principal,
      repoId,
      ADDRESS,
    );
    expect(finalDequeue).toBeNull();
    expect(
      await store.resolveRef(principal, repoId, WORKFLOW_RUN_CLAIM_CHECK_REF),
    ).toBe(tipBeforeEmptyDequeue);
  });

  test("replayProcessingToInbox is a no-op when processing is empty", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-replay-noop-");
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-1",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    const tipBeforeReplay = await store.resolveRef(
      principal,
      repoId,
      WORKFLOW_RUN_CLAIM_CHECK_REF,
    );
    const replay = await replayProcessingToInbox(
      store,
      principal,
      repoId,
      ADDRESS,
    );
    expect(replay.replayedKeys).toEqual([]);
    expect(
      await store.resolveRef(principal, repoId, WORKFLOW_RUN_CLAIM_CHECK_REF),
    ).toBe(tipBeforeReplay);
    // The inbox entry is untouched.
    const next = await dequeueToProcessing(store, principal, repoId, ADDRESS);
    expect(next).not.toBeNull();
    if (next === null) throw new Error("unreachable");
    expect(next.envelope.messageId).toBe("msg-1");
  });

  test("replayProcessingToInbox limited to some identities leaves the other processing entries alone", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-replay-only-");
    for (const [messageId, receivedAt] of [
      ["msg-1", 100],
      ["msg-2", 200],
    ] as const) {
      await enqueueInbox(store, principal, repoId, {
        address: ADDRESS,
        messageId,
        authenticatedSender: SENDER,
        receivedAt,
      });
      await dequeueToProcessing(store, principal, repoId, ADDRESS);
    }

    const replay = await replayProcessingToInbox(
      store,
      principal,
      repoId,
      ADDRESS,
      { onlyIdentities: new Set([await keyOf("msg-2")]) },
    );
    expect(replay.replayedKeys).toEqual([`200-${await keyOf("msg-2")}`]);
    expect(replay.retainedIdentities).toEqual([]);

    const back = await dequeueToProcessing(store, principal, repoId, ADDRESS);
    expect(back?.envelope.messageId).toBe("msg-2");
    expect(
      await dequeueToProcessing(store, principal, repoId, ADDRESS),
    ).toBeNull();
    // msg-1 is still in processing/, where a consume finds it.
    await markConsumed(store, principal, repoId, {
      address: ADDRESS,
      identity: await keyOf("msg-1"),
      runId: "run-1",
      consumedAt: 300,
    });
  });

  test("a dequeue whose move lands but cannot sync still hands on the entry it moved", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore(
      "cc-dequeue-unsynced-",
    );
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-A",
      authenticatedSender: SENDER,
      receivedAt: 1,
    });
    const unsynced = {
      ...store,
      writeTreeDelta: async (
        ...args: Parameters<typeof store.writeTreeDelta>
      ) => {
        const written = await store.writeTreeDelta(...args);
        throw new RefNotDurableError(
          args[2],
          written.commitSha,
          new Error("sync failed"),
        );
      },
    };

    const dequeued = await dequeueToProcessing(
      unsynced,
      principal,
      repoId,
      ADDRESS,
    );
    expect(dequeued?.envelope.messageId).toBe("msg-A");
    expect(
      await dequeueToProcessing(store, principal, repoId, ADDRESS),
    ).toBeNull();
  });

  // Regression: lexicographic-sort FIFO bug. Before the fix,
  // dequeueToProcessing sorted inbox filenames as strings, so a
  // later-received message with a longer receivedAt prefix dequeued
  // ahead of an earlier-received message with a shorter prefix
  // (e.g. `100-<key of msg-B>` < `99-<key of msg-A>` because
  // '1' < '9'). After the fix the substrate sorts by parsed numeric
  // receivedAt and the earlier message wins.
  test("non-uniform receivedAt widths still respect FIFO (msg-A at 99 dequeues before msg-B at 100)", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-fifo-width-");
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-A",
      authenticatedSender: SENDER,
      receivedAt: 99,
    });
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-B",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    const first = await dequeueToProcessing(store, principal, repoId, ADDRESS);
    expect(first).not.toBeNull();
    if (first === null) throw new Error("unreachable");
    expect(first.envelope.messageId).toBe("msg-A");
    expect(first.key).toBe(`99-${await keyOf("msg-A")}`);
    const second = await dequeueToProcessing(store, principal, repoId, ADDRESS);
    expect(second).not.toBeNull();
    if (second === null) throw new Error("unreachable");
    expect(second.envelope.messageId).toBe("msg-B");
    expect(second.key).toBe(`100-${await keyOf("msg-B")}`);
  });
});

// A `processing/` entry whose run is still live (non-terminal durable
// log) is owned by the recovery re-drive of that run after a crash.
// `scanRunsForBoot` finds those runs' messageIds so the spawn-time
// replay leaves them in `processing/` rather than re-admitting them to
// `inbox/` and dispatching a colliding second run on the same runId. The
// run logs live on the run-event ref (`refs/heads/main`); the claim-check
// ref (`refs/heads/events`) cannot see them, so the caller reads them from
// that ref's committed history and hands the owned set to
// `replayProcessingToInbox`.
describe("claim-check API — resume-owned processing entries survive replay", () => {
  function runStartedBody(
    runId: string,
    consumed:
      | { consumedDeliveryKey: string }
      | { consumedMessageId: string } = { consumedMessageId: runId },
  ): string {
    return JSON.stringify({
      type: "RunStarted",
      seq: 0,
      at: "2026-01-01T00:00:00.000Z",
      runId,
      definitionHash: "x",
      trigger: { type: "mail" },
      ...consumed,
    });
  }

  function runCompletedBody(seq: number): string {
    return JSON.stringify({
      type: "RunCompleted",
      seq,
      at: "2026-01-01T00:00:01.000Z",
    });
  }

  test("scanRunsForBoot returns non-terminal run messageIds and excludes terminal ones", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore("cc-owned-");
    // A mail-triggered run's runId is its messageId. `live` is parked
    // (RunStarted only); `done` reached RunCompleted.
    await store.writeTree(principal, repoId, "refs/heads/main", {
      files: {
        [`${WORKFLOW_RUN_RUNS_PREFIX}/live/events/0.json`]:
          runStartedBody("live"),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/done/events/0.json`]:
          runStartedBody("done"),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/done/events/1.json`]: runCompletedBody(1),
      },
      message: "seed one live and one terminal run",
    });
    const { ownedIdentities: owned } = await scanRunsForBoot(
      store,
      principal,
      repoId,
      "refs/heads/main",
    );
    expect(owned.has("live")).toBe(true);
    expect(owned.has("done")).toBe(false);
  });

  test("scanRunsForBoot limited to one run reads only that run", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-owned-one-");
    await store.writeTree(principal, repoId, "refs/heads/main", {
      files: {
        [`${WORKFLOW_RUN_RUNS_PREFIX}/live/events/0.json`]:
          runStartedBody("live"),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/other/events/0.json`]:
          runStartedBody("other"),
      },
      message: "seed two live runs",
    });
    const { ownedIdentities } = await scanRunsForBoot(
      store,
      principal,
      repoId,
      "refs/heads/main",
      {
        runId: "live",
      },
    );
    expect(ownedIdentities).toEqual(new Set(["live"]));
  });

  // The store with committed reads that fail where `fails` says, as a faulty
  // object store would.
  function withFailingReads(
    store: ReturnType<typeof createRepoStore>,
    fails: { dir?: string; blobs?: boolean },
  ): ReturnType<typeof createRepoStore> {
    return {
      ...store,
      async openCommittedReads(...args) {
        const reads = await store.openCommittedReads(...args);
        if (reads === null) return null;
        return {
          ...reads,
          async listDir(relPath) {
            if (relPath === fails.dir) throw new Error("EIO: read failed");
            return reads.listDir(relPath);
          },
          async readBlobByOid(oid) {
            if (fails.blobs === true) throw new Error("EIO: read failed");
            return reads.readBlobByOid(oid);
          },
        };
      },
    };
  }

  test("scanRunsForBoot skips a run it cannot read, and rejects when that run is the only one asked for", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore(
      "cc-owned-unreadable-",
    );
    await store.writeTree(principal, repoId, "refs/heads/main", {
      files: {
        [`${WORKFLOW_RUN_RUNS_PREFIX}/live/events/0.json`]:
          runStartedBody("live"),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/other/events/0.json`]:
          runStartedBody("other"),
      },
      message: "seed two live runs",
    });
    const faulty = withFailingReads(store, {
      dir: `${WORKFLOW_RUN_RUNS_PREFIX}/live`,
    });

    const { ownedIdentities } = await scanRunsForBoot(
      faulty,
      principal,
      repoId,
      "refs/heads/main",
    );
    expect(ownedIdentities).toEqual(new Set(["other"]));

    await expect(
      scanRunsForBoot(faulty, principal, repoId, "refs/heads/main", {
        runId: "live",
      }),
    ).rejects.toThrow(/reading events for run live failed/);
  });

  test("scanRunsForBoot limited to one run rejects on an event it cannot read", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore(
      "cc-owned-unreadable-event-",
    );
    await store.writeTree(principal, repoId, "refs/heads/main", {
      files: {
        [`${WORKFLOW_RUN_RUNS_PREFIX}/live/events/0.json`]:
          runStartedBody("live"),
      },
      message: "seed one live run",
    });

    await expect(
      scanRunsForBoot(
        withFailingReads(store, { blobs: true }),
        principal,
        repoId,
        "refs/heads/main",
        { runId: "live" },
      ),
    ).rejects.toThrow(/reading event 0\.json for run live failed/);
  });

  test("scanRunsForBoot treats a file in a run's events that is not an event as unreadable", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore(
      "cc-owned-foreign-name-",
    );
    await store.writeTree(principal, repoId, "refs/heads/main", {
      files: {
        [`${WORKFLOW_RUN_RUNS_PREFIX}/live/events/0.json`]:
          runStartedBody("live"),
      },
      message: "seed one live run",
    });
    // The push validator refuses such a name, so the committed tree that
    // holds one is served by a store whose reads add it.
    const eventsPath = `${WORKFLOW_RUN_RUNS_PREFIX}/live/events`;
    const corrupt: ReturnType<typeof createRepoStore> = {
      ...store,
      async openCommittedReads(...args) {
        const reads = await store.openCommittedReads(...args);
        if (reads === null) return null;
        return {
          ...reads,
          async listDir(relPath) {
            const entries = await reads.listDir(relPath);
            if (relPath !== eventsPath) return entries;
            const first = entries[0];
            if (first === undefined) throw new Error("no seeded event");
            return [...entries, { ...first, name: "notes.txt" }];
          },
        };
      },
    };

    const { ownedIdentities } = await scanRunsForBoot(
      corrupt,
      principal,
      repoId,
      "refs/heads/main",
    );
    expect(ownedIdentities).toEqual(new Set(["live"]));

    const rejection = scanRunsForBoot(
      corrupt,
      principal,
      repoId,
      "refs/heads/main",
      { runId: "live" },
    );
    await expect(rejection).rejects.toThrow(
      /reading event notes\.txt for run live failed/,
    );
    await expect(rejection).rejects.toHaveProperty(
      "cause.message",
      `event_filename_invalid: ${eventsPath}/notes.txt`,
    );
  });

  test("scanRunsForBoot counts each turn a live run received as owned", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-owned-turns-");
    await store.writeTree(principal, repoId, "refs/heads/main", {
      files: {
        [`${WORKFLOW_RUN_RUNS_PREFIX}/live/events/0.json`]:
          runStartedBody("live"),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/live/events/1.json`]: JSON.stringify({
          type: "SignalReceived",
          seq: 1,
          at: "2026-01-01T00:00:01.000Z",
          signalName: "input",
          signalId: "follow-up",
          payload: null,
        }),
      },
      message: "seed a live run that received a follow-up turn",
    });
    const { ownedIdentities } = await scanRunsForBoot(
      store,
      principal,
      repoId,
      "refs/heads/main",
    );
    expect(ownedIdentities).toEqual(new Set(["live", "follow-up"]));
  });

  test("scanRunsForBoot ignores events the checkout holds that never committed", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore(
      "cc-owned-uncommitted-",
    );
    await store.writeTree(principal, repoId, "refs/heads/main", {
      files: {
        [`${WORKFLOW_RUN_RUNS_PREFIX}/live/events/0.json`]:
          runStartedBody("live"),
      },
      message: "seed a live run",
    });
    // A write lays its files in the checkout before it commits, so one that
    // failed in between leaves these behind.
    const runsDir = path.join(
      store.getRepoDir(repoId),
      WORKFLOW_RUN_RUNS_PREFIX,
    );
    await fs.promises.writeFile(
      path.join(runsDir, "live", "events", "1.json"),
      JSON.stringify({
        type: "SignalReceived",
        seq: 1,
        at: "2026-01-01T00:00:01.000Z",
        signalName: "input",
        signalId: "follow-up",
        payload: null,
      }),
    );
    await fs.promises.mkdir(path.join(runsDir, "lost", "events"), {
      recursive: true,
    });
    await fs.promises.writeFile(
      path.join(runsDir, "lost", "events", "0.json"),
      runStartedBody("lost"),
    );

    const { ownedIdentities } = await scanRunsForBoot(
      store,
      principal,
      repoId,
      "refs/heads/main",
    );
    expect(ownedIdentities).toEqual(new Set(["live"]));
  });

  test("scanRunsForBoot proposes a terminal per-event run for sealing and drops it from owned", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore("cc-scan-");
    // `live` is parked (RunStarted only). `done` reached RunCompleted but is
    // still in per-event form -- the crash window an interrupted fold leaves
    // behind. A single terminal run must appear in `pendingSealRunIds` and be
    // absent from `ownedIdentities`: the same event that ends a run stops it
    // owning its message and makes it a seal candidate.
    await store.writeTree(principal, repoId, "refs/heads/main", {
      files: {
        [`${WORKFLOW_RUN_RUNS_PREFIX}/live/events/0.json`]:
          runStartedBody("live"),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/done/events/0.json`]:
          runStartedBody("done"),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/done/events/1.json`]: runCompletedBody(1),
      },
      message: "seed one live and one terminal per-event run",
    });
    const { ownedIdentities, pendingSealRunIds } = await scanRunsForBoot(
      store,
      principal,
      repoId,
      "refs/heads/main",
    );
    expect(pendingSealRunIds).toEqual(["done"]);
    expect(ownedIdentities.has("done")).toBe(false);
    expect(ownedIdentities.has("live")).toBe(true);
  });

  test("scanRunsForBoot excludes an already-sealed run from pendingSealRunIds", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-scan-sealed-");
    // A sealed run (combined events.jsonl, no per-event directory) is already
    // folded, so it is not a seal candidate.
    const sealed =
      [runStartedBody("sealed"), runCompletedBody(1)].join("\n") + "\n";
    await store.writeTree(principal, repoId, "refs/heads/main", {
      files: {
        [`${WORKFLOW_RUN_RUNS_PREFIX}/sealed/events.jsonl`]: sealed,
      },
      message: "seed a sealed (terminated, compacted) run",
    });
    const { pendingSealRunIds } = await scanRunsForBoot(
      store,
      principal,
      repoId,
      "refs/heads/main",
    );
    expect(pendingSealRunIds).toEqual([]);
  });

  test("readCommittedWorkflowRunLifecycle reads the Git ref without a checkout", async () => {
    const reads = {
      async treeOid() {
        return null;
      },
      async listDir(dirPath: string) {
        if (dirPath === "runs/stable") {
          return [{ name: "events", oid: "events", type: "tree" as const }];
        }
        if (dirPath === "runs/stable/events") {
          return [
            { name: "0.json", oid: "started", type: "blob" as const },
            { name: "1.json", oid: "terminal", type: "blob" as const },
          ];
        }
        return [];
      },
      async readBlobByOid(oid: string) {
        return new TextEncoder().encode(
          JSON.stringify(
            oid === "terminal"
              ? { type: "RunCompleted", seq: 1 }
              : { type: "RunStarted", seq: 0 },
          ),
        );
      },
    };

    await expect(
      readCommittedWorkflowRunLifecycle(reads, "stable"),
    ).resolves.toBe("terminal");
    await expect(
      readCommittedWorkflowRunLifecycle(reads, "missing"),
    ).resolves.toBe("absent");
  });

  test("readCommittedWorkflowRunLifecycle distinguishes grants-only, live, terminal, and sealed logs", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore("cc-equiv-");
    const sealedLog =
      [runStartedBody("sealed"), runCompletedBody(1)].join("\n") + "\n";
    await store.writeTree(principal, repoId, "refs/heads/main", {
      files: {
        [`${WORKFLOW_RUN_RUNS_PREFIX}/staged/grants.json`]: JSON.stringify({
          stepGrants: [],
        }),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/live/events/0.json`]:
          runStartedBody("live-message"),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/done/events/0.json`]:
          runStartedBody("done-message"),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/done/events/1.json`]: runCompletedBody(1),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/sealed/events.jsonl`]: sealedLog,
      },
      message: "seed lifecycle states",
    });

    const reads = await store.openCommittedReads(
      principal,
      repoId,
      "refs/heads/main",
    );
    expect(reads).not.toBeNull();

    const cases = [
      ["missing", "absent"],
      ["staged", "absent"],
      ["live", "live"],
      ["done", "terminal"],
      ["sealed", "terminal"],
    ] as const;
    for (const [runId, expected] of cases) {
      await expect(
        readCommittedWorkflowRunLifecycle(reads, runId),
      ).resolves.toBe(expected);
    }
  });

  test("readCommittedWorkflowRunLifecycle wraps an unreadable latest event", async () => {
    // The committed reader reads git objects, so inject the corruption through
    // a reads stub whose latest blob will not parse.
    const reads = {
      async treeOid() {
        return null;
      },
      async listDir(dirPath: string) {
        if (dirPath === "runs/corrupt/events") {
          return [{ name: "0.json", oid: "corrupt", type: "blob" as const }];
        }
        return [];
      },
      async readBlobByOid(_oid: string) {
        return new TextEncoder().encode("not valid json{");
      },
    };

    await expect(
      readCommittedWorkflowRunLifecycle(reads, "corrupt"),
    ).rejects.toThrow(/workflow_run_event_unreadable/);
  });

  test("a CancelRequested-without-finalizer run is still owned (its message stays suppressed)", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore(
      "cc-owned-cancelling-",
    );
    // A cancelling run: the operator requested cancel (CancelRequested)
    // but the run has not yet reached its RunCancelled finalizer.
    // CancelRequested is NOT terminal -- only RunCancelled is -- so the
    // run still owns its message and must stay in the owned set, keeping
    // its message suppressed on replay until the finalizer lands.
    await store.writeTree(principal, repoId, "refs/heads/main", {
      files: {
        [`${WORKFLOW_RUN_RUNS_PREFIX}/cancelling/events/0.json`]:
          runStartedBody("cancelling"),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/cancelling/events/1.json`]:
          JSON.stringify({
            type: "CancelRequested",
            seq: 1,
            at: "2026-01-01T00:00:00.500Z",
            origin: "hub-admin",
            reason: "operator pressed stop",
          }),
      },
      message: "seed a run with a pending cancel but no finalizer",
    });
    const { ownedIdentities: owned } = await scanRunsForBoot(
      store,
      principal,
      repoId,
      "refs/heads/main",
    );
    expect(owned.has("cancelling")).toBe(true);
  });

  test("a run whose RunStarted omits consumedMessageId contributes nothing to the owned set", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-owned-no-msgid-");
    // A child run (e.g. a spawned sub-run) starts without a
    // consumedMessageId: it was not triggered by an inbound claim-check
    // message. scanRunsForBoot only adds when consumedMessageId is a
    // string, so this live run contributes no messageId to suppress.
    await store.writeTree(principal, repoId, "refs/heads/main", {
      files: {
        [`${WORKFLOW_RUN_RUNS_PREFIX}/child/events/0.json`]: JSON.stringify({
          type: "RunStarted",
          seq: 0,
          at: "2026-01-01T00:00:00.000Z",
          runId: "child",
          definitionHash: "x",
          trigger: { type: "spawn" },
        }),
      },
      message: "seed a live child run with no consumedMessageId",
    });
    const { ownedIdentities: owned } = await scanRunsForBoot(
      store,
      principal,
      repoId,
      "refs/heads/main",
    );
    expect(owned.size).toBe(0);
  });

  test("a sealed run (combined events.jsonl) is excluded from the owned set", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-owned-sealed-");
    // A terminated run is sealed: its per-event `events/<seq>.json` blobs
    // are folded into one combined `events.jsonl` file. Only a terminated
    // run may be sealed, so a sealed run owns nothing even though its
    // RunStarted still carries a consumedMessageId. scanRunsForBoot
    // detects the sealed run by the combined file's presence and skips it
    // without reading the (absent) per-event directory.
    const sealed =
      [runStartedBody("sealed"), runCompletedBody(1)].join("\n") + "\n";
    await store.writeTree(principal, repoId, "refs/heads/main", {
      files: {
        [`${WORKFLOW_RUN_RUNS_PREFIX}/sealed/events.jsonl`]: sealed,
      },
      message: "seed a sealed (terminated, compacted) run",
    });
    const { ownedIdentities: owned } = await scanRunsForBoot(
      store,
      principal,
      repoId,
      "refs/heads/main",
    );
    expect(owned.has("sealed")).toBe(false);
    expect(owned.size).toBe(0);
  });

  test("an absent runs directory yields an empty owned set", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-owned-no-runs-");
    // A freshly-initialised repo has only a `.gitignore` genesis tree and
    // no `runs/` directory, which scanRunsForBoot treats as an empty owned
    // set rather than throwing.
    const { ownedIdentities: owned } = await scanRunsForBoot(
      store,
      principal,
      repoId,
      "refs/heads/main",
    );
    expect(owned.size).toBe(0);
  });

  test("replay leaves an owned entry in processing and re-admits the rest", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-owned-replay-");
    // Two messages dequeued to processing (a crash mid-processing left
    // both claimed). `live` is owned by a non-terminal run; `orphan` has
    // no run. Route through the real enqueue+dequeue so the processing
    // entries originate from prior-tree inbox entries.
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "live",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "orphan",
      authenticatedSender: SENDER,
      receivedAt: 200,
    });
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    const liveKey = await keyOf("live");
    const orphanKey = await keyOf("orphan");
    await store.writeTree(principal, repoId, "refs/heads/main", {
      files: {
        [`${WORKFLOW_RUN_RUNS_PREFIX}/live/events/0.json`]: runStartedBody(
          "live",
          { consumedDeliveryKey: liveKey },
        ),
      },
      message: "seed the live run for the owned entry",
    });

    const { ownedIdentities: owned } = await scanRunsForBoot(
      store,
      principal,
      repoId,
      "refs/heads/main",
    );
    expect(owned).toEqual(new Set([liveKey]));

    const replay = await replayProcessingToInbox(
      store,
      principal,
      repoId,
      ADDRESS,
      { ownedIdentities: owned },
    );
    // Only the orphan is re-admitted; the owned entry stays in processing.
    expect(replay.replayedKeys).toEqual([`200-${orphanKey}`]);
    expect(replay.retainedIdentities).toEqual([liveKey]);

    const repoDir = store.getRepoDir(repoId);
    const processingDir = path.join(
      repoDir,
      `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${ADDRESS_SEG}/${WORKFLOW_RUN_PROCESSING_DIR}`,
    );
    const inboxDir = path.join(
      repoDir,
      `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${ADDRESS_SEG}/${WORKFLOW_RUN_INBOX_DIR}`,
    );
    expect((await fs.promises.readdir(processingDir)).sort()).toEqual([
      `100-${liveKey}.json`,
    ]);
    expect((await fs.promises.readdir(inboxDir)).sort()).toEqual([
      `200-${orphanKey}.json`,
    ]);
  });

  test("without the owned set (default), replay re-admits every processing entry", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-owned-default-");
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "live",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    await store.writeTree(principal, repoId, "refs/heads/main", {
      files: {
        [`${WORKFLOW_RUN_RUNS_PREFIX}/live/events/0.json`]:
          runStartedBody("live"),
      },
      message: "seed the live run",
    });
    // A caller that does not supply the owned set replays everything --
    // the pre-existing recover-all-orphans behaviour is unchanged.
    const replay = await replayProcessingToInbox(
      store,
      principal,
      repoId,
      ADDRESS,
    );
    expect(replay.replayedKeys).toEqual([`100-${await keyOf("live")}`]);
  });
});

// ---------------------------------------------------------------------
// Regression: per-messageId atomicity gap. Before the fix,
// enqueueInbox only rejected a same-receivedAt collision and a
// processing/consumed scan for the messageId — it did NOT scan the
// inbox prefix for a same-messageId-at-different-receivedAt match.
// The validatePush atomicity Set was keyed by kind, so two inbox
// entries with the same messageId and different receivedAt produced
// a single-element {"inbox"} Set and did not trip the check.
// After the fix, the second enqueue is caught as already-present
// (reason "already_inbox") and the inbox directory holds exactly one entry.

describe("claim-check API — enqueueInbox per-messageId atomicity in inbox", () => {
  test("returns already-present for a second enqueue of the same messageId at a different receivedAt", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-enq-dup-inbox-");
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-X",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    const outcome = await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-X",
      authenticatedSender: SENDER,
      receivedAt: 200,
    });
    expect(outcome).toEqual({
      outcome: "already-present",
      reason: "already_inbox",
    });
    const repoDir = store.getRepoDir(repoId);
    const inboxDir = path.join(
      repoDir,
      `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${ADDRESS_SEG}/${WORKFLOW_RUN_INBOX_DIR}`,
    );
    const entries = await fs.promises.readdir(inboxDir);
    expect(entries.sort()).toEqual([`100-${await keyOf("msg-X")}.json`]);
  });

  test("returns already-present for a duplicate enqueue of the same messageId at the same receivedAt", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-enq-dup-key-");
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-D",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    const outcome = await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-D",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    expect(outcome).toEqual({
      outcome: "already-present",
      reason: "duplicate",
    });
  });
});

// Regression at the validatePush layer for the same intra-state
// atomicity gap. A prospective tree carrying two inbox entries for
// the same messageId at distinct receivedAt values is structurally
// invalid; the rejection lands on the same code path that catches
// inbox+processing collisions.
describe("workflowRunKindHandler.validatePush — claim-check intra-state atomicity", () => {
  test("rejects a tree with two inbox entries sharing a messageId at different receivedAt", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [inboxPathFor(ADDRESS_SEG, 100, "msg-X")]: inboxBody("msg-X", 100),
      [inboxPathFor(ADDRESS_SEG, 200, "msg-X")]: inboxBody("msg-X", 200),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/appears at multiple inbox positions/);
  });
});

describe("claim-check API — replayProcessingToInbox collision guard", () => {
  test("rejects when a processing entry collides with an existing inbox entry", async () => {
    // The real handler's atomicity check forbids the same key in both
    // inbox/ and processing/, so seed that (impossible-in-practice) state
    // through a permissive handler and confirm replay refuses rather than
    // clobbering the inbox entry.
    const dataDir = await makeClaimCheckTempDir("cc-replay-collide-");
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey: claimCheckSigningKey,
      handlers: {
        "workflow-run": {
          kind: "workflow-run",
          directoryPrefix: "workflow-runs",
          validatePush: () => ({ ok: true }),
          onRefUpdated: () => undefined,
        },
      },
      authorize: () => ({ allowed: true }),
    });
    const repoId: RepoId = { kind: "workflow-run", id: "dep-replaycollide" };
    await store.initRepo(repoId);
    const body = inboxBody("msg-1", 100);
    await store.writeTree(HUB_PRINCIPAL, repoId, "refs/heads/events", {
      files: {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [inboxPathFor(ADDRESS_SEG, 100, "msg-1")]: body,
        [processingPathFor(ADDRESS_SEG, 100, "msg-1")]: body,
      },
      message: "seed colliding inbox+processing state",
    });
    await expect(
      replayProcessingToInbox(store, HUB_PRINCIPAL, repoId, ADDRESS),
    ).rejects.toThrow(/claim_check_replay_collision/);
  });
});

describe("claim-check API — dequeueToProcessing filename guard", () => {
  test("rejects an inbox entry whose filename is not <receivedAt>-<identity>.json", async () => {
    // Seed a malformed inbox filename via a permissive handler (the real
    // handler's shape check would reject it), then confirm the FIFO
    // dequeue refuses it rather than mis-parsing.
    const dataDir = await makeClaimCheckTempDir("cc-bad-inbox-fname-");
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey: claimCheckSigningKey,
      handlers: {
        "workflow-run": {
          kind: "workflow-run",
          directoryPrefix: "workflow-runs",
          validatePush: () => ({ ok: true }),
          onRefUpdated: () => undefined,
        },
      },
      authorize: () => ({ allowed: true }),
    });
    const repoId: RepoId = { kind: "workflow-run", id: "dep-badinboxfname" };
    await store.initRepo(repoId);
    await store.writeTree(HUB_PRINCIPAL, repoId, "refs/heads/events", {
      files: {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [`${WORKFLOW_RUN_ADDRESSES_PREFIX}/${ADDRESS_SEG}/${WORKFLOW_RUN_INBOX_DIR}/bad.json`]:
          "{}",
      },
      message: "seed malformed inbox filename",
    });
    await expect(
      dequeueToProcessing(store, HUB_PRINCIPAL, repoId, ADDRESS),
    ).rejects.toThrow(/claim_check_invalid_inbox_filename/);
  });
});

// Regression for per-commit-walk pack validation. A single pack
// carrying [enqueue, dequeue] commits — produced by the supervisor's
// first-mail bootstrap — must validate cleanly against a fresh target
// repo. Before the substrate walked per-commit, both commits were
// validated against the ref's pre-pack tip (here: just the genesis),
// so the dequeue commit's "newly added" processing entry had no
// matching prior inbox entry and tripped a path_violation. After the
// fix the dequeue's prior tree is the enqueue commit's tree, so the
// inbox→processing transition lands inside the validator's
// well-formed branch.
describe("workflow-run substrate — per-commit pack validation", () => {
  test("single pack with enqueue + dequeue validates cleanly on a fresh target", async () => {
    const sourceDataDir = await makeClaimCheckTempDir("wfr-percommit-src-");
    const sourceStore = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: sourceDataDir,
      signingKey: claimCheckSigningKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: () => ({ allowed: true }),
    });
    const repoId: RepoId = {
      kind: "workflow-run",
      id: `dep-${Math.random().toString(36).slice(2, 10)}`,
    };
    await sourceStore.initRepo(repoId);
    const enqueueResult = await enqueueInbox(
      sourceStore,
      HUB_PRINCIPAL,
      repoId,
      {
        address: ADDRESS,
        messageId: "msg-1",
        authenticatedSender: SENDER,
        receivedAt: 100,
      },
    );
    if (enqueueResult.outcome !== "enqueued") {
      throw new Error("expected enqueued outcome");
    }
    const dequeued = await dequeueToProcessing(
      sourceStore,
      HUB_PRINCIPAL,
      repoId,
      ADDRESS,
    );
    if (dequeued === null) {
      throw new Error("expected dequeue to find the enqueued entry");
    }

    const ref = "refs/heads/events";
    const sourceDir = sourceStore.getRepoDir(repoId);
    const tipSha = await sourceStore.resolveRef(HUB_PRINCIPAL, repoId, ref);
    if (tipSha === null) {
      throw new Error("expected source ref to resolve");
    }
    // Build a pack carrying BOTH the enqueue and the dequeue commits.
    // `collectReachableObjects` walks one commit's tree (not its
    // ancestor commits), so to feed the per-commit walker on the
    // target a pack with every parent it needs, also include the
    // genesis commit `initRepo` produced -- both the enqueue and
    // the dequeue commits chain back to it. Mirrors the supervisor
    // bootstrap shape the per-commit walker has to handle.
    const genesisSha = await git.resolveRef({
      fs,
      dir: sourceDir,
      ref: "HEAD",
    });
    const enqueueObjects = await collectReachableObjects(
      sourceDir,
      enqueueResult.commitSha,
    );
    const dequeueObjects = await collectReachableObjects(
      sourceDir,
      dequeued.commitSha,
    );
    const genesisObjects = await collectReachableObjects(sourceDir, genesisSha);
    const oids = Array.from(
      new Set([...genesisObjects, ...enqueueObjects, ...dequeueObjects]),
    );
    const packResult = await git.packObjects({
      fs,
      dir: sourceDir,
      oids,
      write: false,
    });
    if (packResult.packfile === undefined) {
      throw new Error("git.packObjects returned no packfile");
    }
    const pack = packResult.packfile;

    const targetDataDir = await makeClaimCheckTempDir("wfr-percommit-tgt-");
    const targetStore = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: targetDataDir,
      signingKey: claimCheckSigningKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: () => ({ allowed: true }),
    });
    await targetStore.initRepo(repoId);
    await targetStore.receivePack(
      HUB_PRINCIPAL,
      repoId,
      ref,
      pack,
      dequeued.commitSha,
      null,
    );

    const targetTip = await targetStore.resolveRef(HUB_PRINCIPAL, repoId, ref);
    expect(targetTip).toBe(dequeued.commitSha);
  });
});

// B3.3 per-run validatePush scoping. The substrate bounds a
// prefix-preserving commit's change set via `changedPathPrefixes`; the
// handler scopes its per-run event/blob walks to the runs under those
// prefixes. These cases pin two properties: (1) scoping does not change
// the verdict for the touched run -- every per-run violation still
// rejects when the violating run is in scope; (2) the prospective tree a
// scoped run-event commit produces validates identically whether the
// substrate bounds the change set or not, so the commit the substrate
// signs is byte-identical either way.
describe("workflowRunKindHandler.validatePush — per-run scoping", () => {
  const TWO_RUN_TREE: Record<string, string> = {
    [WORKFLOW_RUN_GITIGNORE_PATH]: "",
    [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
      0,
      "RunStarted",
    ),
    [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
      1,
      "StepCompleted",
    ),
    [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/0.json`]: eventBody(
      0,
      "RunStarted",
    ),
  };

  test("a valid two-run tree is accepted under undefined and scoped change sets alike", async () => {
    const unscoped = await validate(TWO_RUN_TREE);
    expect(unscoped.ok).toBe(true);

    const scopedToA = await validate(TWO_RUN_TREE, {
      priorFiles: {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
          0,
          "RunStarted",
        ),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/0.json`]: eventBody(
          0,
          "RunStarted",
        ),
      },
      changedPathPrefixes: new Set([
        `${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/`,
      ]),
    });
    expect(scopedToA.ok).toBe(true);
  });

  test("an append-only overwrite in the TOUCHED run is still rejected under scoping", async () => {
    const prior = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
    };
    const prospective = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
        { tampered: true },
      ),
    };
    const r = await validate(prospective, {
      priorFiles: prior,
      changedPathPrefixes: new Set([
        `${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/`,
      ]),
    });
    expect(r.ok).toBe(false);
  });

  test("a sequence gap in the TOUCHED run is still rejected under scoping", async () => {
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
          0,
          "RunStarted",
        ),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/2.json`]: eventBody(
          2,
          "StepCompleted",
        ),
      },
      {
        changedPathPrefixes: new Set([
          `${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/`,
        ]),
      },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toContain("sequence gap");
  });

  test("a post-terminal event in the TOUCHED run is still rejected under scoping", async () => {
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
          0,
          "RunCompleted",
        ),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
          1,
          "StepStarted",
        ),
      },
      {
        changedPathPrefixes: new Set([
          `${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/`,
        ]),
      },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toContain("after terminal");
  });

  test("dropping a prior event blob in the TOUCHED run is still rejected under scoping", async () => {
    const prior = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/1.json`]: eventBody(
        1,
        "StepCompleted",
      ),
    };
    const prospective = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
    };
    const r = await validate(prospective, {
      priorFiles: prior,
      changedPathPrefixes: new Set([
        `${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/`,
      ]),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toContain("append-only");
  });

  test("a mutated content-addressed blob in the TOUCHED run is still rejected under scoping", async () => {
    const sha = "a".repeat(64);
    const prior = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/${WORKFLOW_RUN_BLOBS_DIR}/${sha}`]:
        "original",
    };
    const prospective = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
        0,
        "RunStarted",
      ),
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/${WORKFLOW_RUN_BLOBS_DIR}/${sha}`]:
        "mutated",
    };
    const r = await validate(prospective, {
      priorFiles: prior,
      changedPathPrefixes: new Set([
        `${WORKFLOW_RUN_RUNS_PREFIX}/run-a/${WORKFLOW_RUN_BLOBS_DIR}/`,
      ]),
    });
    expect(r.ok).toBe(false);
  });

  test("a bare runs/ change prefix falls back to validating every run", async () => {
    // When the substrate can only say "runs/ changed" without naming the
    // run, the scope must widen to validate-all so a violation in any run
    // is still caught.
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
          0,
          "RunStarted",
        ),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/0.json`]: eventBody(
          0,
          "RunStarted",
        ),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/2.json`]: eventBody(
          2,
          "StepCompleted",
        ),
      },
      { changedPathPrefixes: new Set([`${WORKFLOW_RUN_RUNS_PREFIX}/`]) },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toContain("sequence gap");
  });

  test("a claim-check-only change set scopes the run walk to nothing", async () => {
    // A commit whose change prefix is entirely under addresses/ touches
    // no run; the per-run walk legitimately validates nothing while the
    // pre-existing runs are carried forward by the substrate.
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
          0,
          "RunStarted",
        ),
      },
      {
        priorFiles: {
          [WORKFLOW_RUN_GITIGNORE_PATH]: "",
          [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
            0,
            "RunStarted",
          ),
        },
        changedPathPrefixes: new Set([
          `${WORKFLOW_RUN_ADDRESSES_PREFIX}/some-address/`,
        ]),
      },
    );
    expect(r.ok).toBe(true);
  });
});

// B3.3 byte-identical-commit equivalence. validatePush only accepts or
// rejects -- it never alters the tree git.commit builds -- so any commit
// the scoped handler accepts is byte-identical to the same commit the
// validate-all handler accepts. This drives the real substrate end to
// end: an identical multi-run, multi-commit run-event sequence is
// replayed into two stores, one running the production (scoped) handler
// and one running a handler whose `changedPathPrefixes` is forced to
// `undefined` (validate-all), and asserts every commit's tree object id
// matches. A divergence would mean the scoping changed which writes were
// accepted, hence the committed history -- the failure mode the gate
// guards against.
describe("workflowRunKindHandler — scoped vs validate-all byte-identity", () => {
  const equivTempDirs: string[] = [];
  let equivKey: KeyPair;

  beforeAll(async () => {
    equivKey = await generateKeyPair();
  });
  afterAll(async () => {
    for (const d of equivTempDirs.splice(0)) {
      await fs.promises.rm(d, { recursive: true, force: true }).catch(() => {
        /* best effort */
      });
    }
  });

  const validateAllHandler: KindHandler = {
    ...workflowRunKindHandler,
    validatePush(args) {
      // Force the validate-all path regardless of what the substrate
      // computed, so this store is the un-scoped reference.
      return workflowRunKindHandler.validatePush({
        ...args,
        changedPathPrefixes: undefined,
      });
    },
  };

  async function makeStore(
    handler: KindHandler,
  ): Promise<{ store: ReturnType<typeof createRepoStore>; dir: string }> {
    const dataDir = await fs.promises.mkdtemp(
      path.join(os.tmpdir(), "wfr-equiv-"),
    );
    equivTempDirs.push(dataDir);
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey: equivKey,
      handlers: { "workflow-run": handler },
      authorize: () => ({ allowed: true }),
    });
    return { store, dir: path.join(dataDir, handler.directoryPrefix, "") };
  }

  test("identical run-event sequences across two runs produce identical commit trees", async () => {
    const repoId: RepoId = { kind: "workflow-run", id: "equiv-dep" };
    const ref = REF;

    // Each entry is one run-event bracket commit: the run whose
    // `events/` prefix is preserved, plus the full event set for that
    // run at that point. Interleaving run-a and run-b exercises the
    // scoping deciding "this commit touched only run-X".
    const commits: { runId: string; files: Record<string, string> }[] = [
      {
        runId: "run-a",
        files: { "runs/run-a/events/0.json": eventBody(0, "RunStarted") },
      },
      {
        runId: "run-b",
        files: { "runs/run-b/events/0.json": eventBody(0, "RunStarted") },
      },
      {
        runId: "run-a",
        files: {
          "runs/run-a/events/0.json": eventBody(0, "RunStarted"),
          "runs/run-a/events/1.json": eventBody(1, "StepCompleted"),
        },
      },
      {
        runId: "run-b",
        files: {
          "runs/run-b/events/0.json": eventBody(0, "RunStarted"),
          "runs/run-b/events/1.json": eventBody(1, "RunCompleted"),
        },
      },
      {
        runId: "run-a",
        files: {
          "runs/run-a/events/0.json": eventBody(0, "RunStarted"),
          "runs/run-a/events/1.json": eventBody(1, "StepCompleted"),
          "runs/run-a/events/2.json": eventBody(2, "RunCompleted"),
        },
      },
    ];

    const scoped = await makeStore(workflowRunKindHandler);
    const reference = await makeStore(validateAllHandler);
    await scoped.store.initRepo(repoId);
    await reference.store.initRepo(repoId);

    const scopedDir = path.join(scoped.dir, repoId.id);
    const refDir = path.join(reference.dir, repoId.id);

    for (const c of commits) {
      const args = {
        preservePrefix: `runs/${c.runId}/events/`,
        merge: () => Promise.resolve(c.files),
        message: `bracket ${c.runId}`,
      };
      const s = await scoped.store.writeTreePreservingPrefix(
        HUB_PRINCIPAL,
        repoId,
        ref,
        args,
      );
      const r = await reference.store.writeTreePreservingPrefix(
        HUB_PRINCIPAL,
        repoId,
        ref,
        args,
      );
      const { commit: sCommit } = await git.readCommit({
        fs,
        dir: scopedDir,
        oid: s.commitSha,
      });
      const { commit: rCommit } = await git.readCommit({
        fs,
        dir: refDir,
        oid: r.commitSha,
      });
      // The tree object id is the content hash of the whole tree; equal
      // tree oids means byte-identical trees.
      expect(sCommit.tree).toBe(rCommit.tree);
    }
  });
});

// Write `files` (flat path -> content) as nested trees, with an empty tree
// at each path in `emptyTrees`, and return the root tree's entries.
async function writeEntries(
  dir: string,
  files: Record<string, string>,
  emptyTrees: readonly string[],
): Promise<TreeEntry[]> {
  const blobs = new Map<string, string>();
  const subtrees = new Map<
    string,
    { files: Record<string, string>; emptyTrees: string[] }
  >();
  const subtree = (name: string) => {
    let nested = subtrees.get(name);
    if (nested === undefined) {
      nested = { files: {}, emptyTrees: [] };
      subtrees.set(name, nested);
    }
    return nested;
  };
  for (const [filePath, content] of Object.entries(files)) {
    const slash = filePath.indexOf("/");
    if (slash === -1) {
      blobs.set(filePath, content);
      continue;
    }
    subtree(filePath.slice(0, slash)).files[filePath.slice(slash + 1)] =
      content;
  }
  for (const treePath of emptyTrees) {
    const slash = treePath.indexOf("/");
    if (slash === -1) {
      subtree(treePath);
      continue;
    }
    subtree(treePath.slice(0, slash)).emptyTrees.push(
      treePath.slice(slash + 1),
    );
  }
  const entries: TreeEntry[] = [];
  for (const [name, content] of blobs) {
    const oid = await git.writeBlob({
      fs,
      dir,
      blob: new TextEncoder().encode(content),
    });
    entries.push({ mode: "100644", path: name, oid, type: "blob" });
  }
  for (const [name, nested] of subtrees) {
    const oid = await git.writeTree({
      fs,
      dir,
      tree: await writeEntries(dir, nested.files, nested.emptyTrees),
    });
    entries.push({ mode: "040000", path: name, oid, type: "tree" });
  }
  return entries;
}

// Receive a parent holding `files`, then a tip whose root tree holds the
// entries `tipEntries` returns, and return the tip receive's error.
async function receiveTip(
  files: Record<string, string>,
  tipEntries: (dir: string, parentEntries: TreeEntry[]) => Promise<TreeEntry[]>,
): Promise<{ error: unknown; parent: string; tipRef: string | null }> {
  const srcDir = await makeClaimCheckTempDir("wfr-tip-src-");
  await git.init({ fs, dir: srcDir, defaultBranch: "events" });
  const author = { name: "probe", email: "probe@example.com" };
  const parentEntries = await writeEntries(srcDir, files, []);
  const parent = await git.commit({
    fs,
    dir: srcDir,
    message: "parent",
    author,
    tree: await git.writeTree({ fs, dir: srcDir, tree: parentEntries }),
    parent: [],
    ref: REF,
  });
  const tip = await git.commit({
    fs,
    dir: srcDir,
    message: "tip",
    author,
    tree: await git.writeTree({
      fs,
      dir: srcDir,
      tree: await tipEntries(srcDir, parentEntries),
    }),
    parent: [parent],
    ref: REF,
  });

  const store = createRepoStore({
    runtime: createNodeStorageRuntime(),
    dataDir: await makeClaimCheckTempDir("wfr-tip-tgt-"),
    signingKey: claimCheckSigningKey,
    handlers: { "workflow-run": workflowRunKindHandler },
    authorize: () => ({ allowed: true }),
  });
  const repoId: RepoId = {
    kind: "workflow-run",
    id: `dep-${Math.random().toString(36).slice(2, 10)}`,
  };
  await store.initRepo(repoId);
  await store.receivePack(
    HUB_PRINCIPAL,
    repoId,
    REF,
    await packOids(srcDir, [parent]),
    parent,
    null,
  );
  let error: unknown;
  try {
    await store.receivePack(
      HUB_PRINCIPAL,
      repoId,
      REF,
      await packOids(srcDir, [tip]),
      tip,
      parent,
    );
  } catch (cause) {
    error = cause;
  }
  return {
    error,
    parent,
    tipRef: await store.resolveRef(HUB_PRINCIPAL, repoId, REF),
  };
}

describe("workflow-run substrate — a subtree that keeps its OID but turns into a file", () => {
  // Receive a parent holding `files`, then a tip that records `retyped`
  // as a file with the parent's tree OID, and return the receive's error.
  function receiveRetyped(files: Record<string, string>, retyped: string) {
    return receiveTip(files, async (_dir, parentEntries) =>
      parentEntries.map((e) =>
        e.path === retyped ? { ...e, mode: "100644", type: "blob" } : e,
      ),
    );
  }

  test("a mailbox kept as a file is rejected as a dropped index", async () => {
    const { error, parent, tipRef } = await receiveRetyped(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [`${WORKFLOW_RUN_MAILBOX_PREFIX}/${WORKFLOW_RUN_MAILBOX_INBOX_DIR}/${WORKFLOW_RUN_MAILBOX_INDEX_FILE}`]:
          JSON.stringify({
            version: MAILBOX_INDEX_VERSION,
            uidValidity: 1,
            uidNext: 2,
            highestModSeq: 0,
            messages: [],
            expunged: [],
          }),
        [`${WORKFLOW_RUN_MAILBOX_PREFIX}/${WORKFLOW_RUN_MAILBOX_INBOX_DIR}/1.eml`]:
          "Subject: one\r\n\r\nbody\r\n",
      },
      WORKFLOW_RUN_MAILBOX_PREFIX,
    );
    expect(String(error)).toContain(
      `${WORKFLOW_RUN_MAILBOX_INDEX_FILE} present in the prior tree is missing`,
    );
    expect(tipRef).toBe(parent);
  });

  test("an addresses subtree kept as a file is rejected as dropped pending mail", async () => {
    const { error, parent, tipRef } = await receiveRetyped(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [inboxPathFor(ADDRESS_SEG, 1, "m1")]: inboxBody("m1", 1),
      },
      WORKFLOW_RUN_ADDRESSES_PREFIX,
    );
    expect(String(error)).toContain(
      "present in the prior tree is missing from the prospective tree without a matching processing or consumed transition",
    );
    expect(tipRef).toBe(parent);
  });
});

describe("workflow-run substrate — an empty tree in the mailbox", () => {
  const inbox = `${WORKFLOW_RUN_MAILBOX_PREFIX}/${WORKFLOW_RUN_MAILBOX_INBOX_DIR}`;
  const index = JSON.stringify({
    version: MAILBOX_INDEX_VERSION,
    uidValidity: 1,
    uidNext: 1,
    highestModSeq: 0,
    messages: [],
    expunged: [],
  });

  // Receive a parent holding `files`, then a tip that adds an empty tree
  // at each path in `emptyTrees`, and return the receive's error.
  function receiveWithEmptyTrees(
    files: Record<string, string>,
    emptyTrees: readonly string[],
  ) {
    return receiveTip(files, (dir) => writeEntries(dir, files, emptyTrees));
  }

  test("an empty tree in place of a message is rejected", async () => {
    const { error, parent, tipRef } = await receiveWithEmptyTrees(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [`${inbox}/${WORKFLOW_RUN_MAILBOX_INDEX_FILE}`]: index,
      },
      [`${inbox}/1.eml`],
    );
    expect(String(error)).toContain(
      `mailbox message ${inbox}/1.eml is a directory; each message must be a single .eml file`,
    );
    expect(tipRef).toBe(parent);
  });

  test("an empty tree in place of the index is rejected", async () => {
    const { error, parent, tipRef } = await receiveWithEmptyTrees(
      { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      [`${inbox}/${WORKFLOW_RUN_MAILBOX_INDEX_FILE}`],
    );
    expect(String(error)).toContain(
      `mailbox ${inbox}/${WORKFLOW_RUN_MAILBOX_INDEX_FILE} is a directory; the mailbox index must be a single file`,
    );
    expect(tipRef).toBe(parent);
  });

  test("an empty INBOX is rejected as an empty directory", async () => {
    const { error, parent, tipRef } = await receiveWithEmptyTrees(
      { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      [inbox],
    );
    expect(String(error)).toContain(`mailbox ${inbox} is an empty directory`);
    expect(tipRef).toBe(parent);
  });
});

// B3.3 pack-path per-run scope completeness. The byte-identity test
// above drives single-run writeTree commits; production writes one run
// per commit today, so the multi-run *pack* path -- where
// computeChangedPathPrefixes derives the touched-run SET from a tree
// OID diff (design 56c/61) -- is the load-bearing derivation site that
// no other test exercises. These author commits directly into a source
// git repo, pack them, and receivePack into the real scoped handler.
describe("workflow-run substrate — pack-path per-run scope completeness", () => {
  function makeTargetStore() {
    const repoId: RepoId = {
      kind: "workflow-run",
      id: `dep-${Math.random().toString(36).slice(2, 10)}`,
    };
    return { repoId };
  }

  test("a seq gap in the SECOND run of a two-run pack commit is rejected", async () => {
    // If computeChangedPathPrefixes under-reported run-b (the second
    // changed run), the scoped walk would skip it and accept the gap.
    const srcDir = await makeClaimCheckTempDir("wfr-multirun-src-");
    await git.init({ fs, dir: srcDir, defaultBranch: "events" });
    const genesis = await authorCommit(
      REF,
      srcDir,
      { ".gitignore": "" },
      [],
      "g",
    );
    const tip = await authorCommit(
      REF,
      srcDir,
      {
        ".gitignore": "",
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
          0,
          "RunStarted",
        ),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/0.json`]: eventBody(
          0,
          "RunStarted",
        ),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/2.json`]: eventBody(
          2,
          "StepCompleted",
        ),
      },
      [genesis],
      "two runs, gap in run-b",
    );
    const pack = await packOids(srcDir, [genesis, tip]);

    const tgtDataDir = await makeClaimCheckTempDir("wfr-multirun-tgt-");
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: tgtDataDir,
      signingKey: claimCheckSigningKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: () => ({ allowed: true }),
    });
    const { repoId } = makeTargetStore();
    await store.initRepo(repoId);

    let reason = "";
    try {
      await store.receivePack(HUB_PRINCIPAL, repoId, REF, pack, tip, null);
      throw new Error("expected receivePack to reject the seq gap in run-b");
    } catch (err) {
      reason = err instanceof Error ? err.message : String(err);
    }
    expect(reason).toContain("sequence gap");
    // The ref must not advance.
    const tipAfter = await store.resolveRef(HUB_PRINCIPAL, repoId, REF);
    expect(tipAfter).toBe(null);
  });

  test("a valid two-run pack commit is accepted (scope does not over-reject)", async () => {
    const srcDir = await makeClaimCheckTempDir("wfr-multirun-ok-src-");
    await git.init({ fs, dir: srcDir, defaultBranch: "events" });
    const genesis = await authorCommit(
      REF,
      srcDir,
      { ".gitignore": "" },
      [],
      "g",
    );
    const tip = await authorCommit(
      REF,
      srcDir,
      {
        ".gitignore": "",
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
          0,
          "RunStarted",
        ),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/0.json`]: eventBody(
          0,
          "RunStarted",
        ),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/1.json`]: eventBody(
          1,
          "StepCompleted",
        ),
      },
      [genesis],
      "two valid runs",
    );
    const pack = await packOids(srcDir, [genesis, tip]);

    const tgtDataDir = await makeClaimCheckTempDir("wfr-multirun-ok-tgt-");
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: tgtDataDir,
      signingKey: claimCheckSigningKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: () => ({ allowed: true }),
    });
    const { repoId } = makeTargetStore();
    await store.initRepo(repoId);
    await store.receivePack(HUB_PRINCIPAL, repoId, REF, pack, tip, null);
    expect(await store.resolveRef(HUB_PRINCIPAL, repoId, REF)).toBe(tip);
  });

  test("dropping a prior run while adding to another is rejected with the clean append-only reason", async () => {
    // computeChangedPathPrefixes flags run-a (its subtree OID went
    // present->absent), putting it in scope so the deletion-direction
    // guard fires. The scoped prospective walk lists the now-absent
    // run-a as empty -- via buildTreeReadClosures.listDir returning []
    // for a missing dir -- and skips it, so the rejection surfaces as the
    // clean append-only path_violation rather than a raw substrate throw.
    const srcDir = await makeClaimCheckTempDir("wfr-drop-src-");
    await git.init({ fs, dir: srcDir, defaultBranch: "events" });
    const parent = await authorExactTree(
      REF,
      srcDir,
      {
        ".gitignore": "",
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/0.json`]: eventBody(
          0,
          "RunStarted",
        ),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/0.json`]: eventBody(
          0,
          "RunStarted",
        ),
      },
      [],
      "two runs",
    );
    const tip = await authorExactTree(
      REF,
      srcDir,
      {
        ".gitignore": "",
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/0.json`]: eventBody(
          0,
          "RunStarted",
        ),
        [`${WORKFLOW_RUN_RUNS_PREFIX}/run-b/events/1.json`]: eventBody(
          1,
          "StepCompleted",
        ),
      },
      [parent],
      "drop run-a, grow run-b",
    );

    const tgtDataDir = await makeClaimCheckTempDir("wfr-drop-tgt-");
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: tgtDataDir,
      signingKey: claimCheckSigningKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: () => ({ allowed: true }),
    });
    const { repoId } = makeTargetStore();
    await store.initRepo(repoId);

    // Land the valid two-run parent first.
    const parentPack = await packOids(srcDir, [parent]);
    await store.receivePack(
      HUB_PRINCIPAL,
      repoId,
      REF,
      parentPack,
      parent,
      null,
    );

    // Push the tip that drops run-a. It must be rejected, fail-closed,
    // with the clean append-only reason (not a raw listDir throw).
    const tipPack = await packOids(srcDir, [tip]);
    let reason = "";
    try {
      await store.receivePack(HUB_PRINCIPAL, repoId, REF, tipPack, tip, parent);
      throw new Error("expected receivePack to reject the dropped run-a");
    } catch (err) {
      reason = err instanceof Error ? err.message : String(err);
    }
    // The ref must not advance past the parent.
    expect(await store.resolveRef(HUB_PRINCIPAL, repoId, REF)).toBe(parent);
    // The clean contract reason, not a raw "is not a directory" throw.
    expect(reason).toContain("append-only");
    expect(reason).not.toContain("is not a directory");
  });

  test("an empty tree at a mail part path is rejected", async () => {
    // An empty tree lists as empty, as a blob does, so only the listing's
    // entry type tells them apart.
    type TreeSpec = { [name: string]: string | TreeSpec };
    async function writeSpecTree(dir: string, spec: TreeSpec): Promise<string> {
      const entries: TreeEntry[] = [];
      for (const [name, value] of Object.entries(spec)) {
        if (typeof value === "string") {
          const oid = await git.writeBlob({
            fs,
            dir,
            blob: new TextEncoder().encode(value),
          });
          entries.push({ mode: "100644", path: name, oid, type: "blob" });
        } else {
          const oid = await writeSpecTree(dir, value);
          entries.push({ mode: "040000", path: name, oid, type: "tree" });
        }
      }
      return git.writeTree({ fs, dir, tree: entries });
    }
    async function commitSpec(
      dir: string,
      spec: TreeSpec,
      parent: string[],
    ): Promise<string> {
      return git.commit({
        fs,
        dir,
        message: "spec",
        author: { name: "probe", email: "probe@example.com" },
        tree: await writeSpecTree(dir, spec),
        parent,
        ref: REF,
      });
    }

    const segment = encodeURIComponent("<msg-1@host>");
    const runA = (events: TreeSpec): TreeSpec => ({
      ".gitignore": "",
      [WORKFLOW_RUN_RUNS_PREFIX]: {
        "run-a": {
          events,
          [WORKFLOW_RUN_PARTS_DIR]: { [segment]: { "0-photo.png": {} } },
        },
      },
    });
    const srcDir = await makeClaimCheckTempDir("wfr-tree-part-src-");
    await git.init({ fs, dir: srcDir, defaultBranch: "events" });
    const tip = await commitSpec(
      srcDir,
      runA({ "0.json": eventBody(0, "RunStarted") }),
      [],
    );

    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: await makeClaimCheckTempDir("wfr-tree-part-tgt-"),
      signingKey: claimCheckSigningKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: () => ({ allowed: true }),
    });
    const { repoId } = makeTargetStore();
    await store.initRepo(repoId);
    await expect(
      store.receivePack(
        HUB_PRINCIPAL,
        repoId,
        REF,
        await packOids(srcDir, [tip]),
        tip,
        null,
      ),
    ).rejects.toThrow(/mail part runs\/run-a\/parts\/.* is a directory/);
    expect(await store.resolveRef(HUB_PRINCIPAL, repoId, REF)).toBe(null);
  });
});

// =====================================================================
// P2 — retention watermark: bound the consumed/ dedup index.
//
// The watermark is a per-address monotonic receivedAt horizon. A
// markConsumed commit advances it and prunes consumed entries below it
// (the oldest tail only); enqueueInbox refuses any inbound below it as
// definitively-stale. These tests prove the gate items: the structural
// contract relaxation (validate-level: below-watermark prune,
// monotonic watermark, retained-floor) and the end-to-end
// exactly-once + bounded behaviour against a real on-disk store.

describe("workflowRunKindHandler.validatePush — retention watermark contract", () => {
  // Gate 3: a watermark regression is rejected.
  test("rejects a watermark that moves backward", async () => {
    const prior = {
      [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(500),
      [consumedPathFor(ADDRESS_SEG, "msg-1")]: consumedBody(
        "msg-1",
        600,
        "run-1",
        700,
      ),
    };
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(400),
        [consumedPathFor(ADDRESS_SEG, "msg-1")]: consumedBody(
          "msg-1",
          600,
          "run-1",
          700,
        ),
      },
      { priorFiles: prior },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/watermark regressed/);
  });

  test("reports the consumed entries a push prunes as dispatch evidence", async () => {
    const prior = {
      [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(0),
      [consumedPathFor(ADDRESS_SEG, "msg-old")]: consumedBody(
        "msg-old",
        100,
        "run-old",
        150,
      ),
    };
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(101),
      },
      { priorFiles: prior },
    );
    if (!r.ok) throw new Error(`expected ok, got: ${r.reason}`);
    expect(r.dispatchEvidence?.pruned).toEqual([
      { address: ADDRESS, identity: "msg-old" },
    ]);
  });

  // A non-suffix deletion (drop a recent consumed entry while keeping
  // an older one) is ACCEPTED when both entries sit below the
  // watermark. The suffix relation is not enforced; a retained entry
  // below the watermark only adds dedup (every resubmit in that region
  // is stale-rejected at enqueue), so the prune opens no reprocess. The
  // production markConsumed writer still prunes only the oldest tail,
  // so a non-suffix tree never arises in practice.
  test("accepts a non-suffix consumed prune below the watermark and locks the boundary", async () => {
    const prior = {
      [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(0),
      [consumedPathFor(ADDRESS_SEG, "msg-old")]: consumedBody(
        "msg-old",
        100,
        "run-old",
        150,
      ),
      [consumedPathFor(ADDRESS_SEG, "msg-recent")]: consumedBody(
        "msg-recent",
        200,
        "run-recent",
        250,
      ),
    };
    // Drop msg-recent (the younger one), keep msg-old (the older one).
    // The writer claims a watermark above 200 so the dropped 200 is
    // below it; the retained 100 is below it too. Both sit below the
    // watermark, so every resubmit in that region is stale-rejected.
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(201),
        [consumedPathFor(ADDRESS_SEG, "msg-old")]: consumedBody(
          "msg-old",
          100,
          "run-old",
          150,
        ),
      },
      { priorFiles: prior },
    );
    // The consumed walk does NOT enforce the suffix relation: computing
    // the min receivedAt over all retained entries would require
    // reading every retained consumed blob, the O(retained) work the
    // delta walk exists to avoid. Both the dropped (receivedAt 200) and
    // retained (receivedAt 100) entries are strictly below the stored
    // watermark (201), so `claim_check_stale_enqueue` refuses every
    // resubmit in that region at the enqueue boundary regardless of the
    // consumed/ shape -- the retained entry only adds dedup, so a
    // non-suffix prune below the watermark cannot open a reprocess.
    expect(r.ok).toBe(true);

    // Boundary lock. The removed-check rejects a dropped entry at
    // receivedAt >= watermark (strict, mirroring the strict
    // `receivedAt < watermark` stale-reject so the entry AT the
    // watermark is both retained and not stale-rejected -- no gap).
    // Assert BOTH sides of the boundary so a later refactor cannot
    // silently widen `>=` to `>` and drop the entry sitting exactly at
    // the watermark, which would let a resubmit at that receivedAt miss
    // dedup.
    // (a) strictly above the watermark -> rejected.
    const droppedAbove = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(200),
      },
      {
        priorFiles: {
          [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(200),
          [consumedPathFor(ADDRESS_SEG, "msg-above")]: consumedBody(
            "msg-above",
            300,
            "run-above",
            350,
          ),
        },
      },
    );
    expect(droppedAbove.ok).toBe(false);
    if (droppedAbove.ok) throw new Error("unreachable");
    expect(droppedAbove.reason).toMatch(/not below the retention watermark/);

    // (b) exactly equal to the watermark -> rejected (the off-by-one
    // that widening `>=` to `>` would open).
    const droppedAtBoundary = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(200),
      },
      {
        priorFiles: {
          [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(200),
          [consumedPathFor(ADDRESS_SEG, "msg-at")]: consumedBody(
            "msg-at",
            200,
            "run-at",
            250,
          ),
        },
      },
    );
    expect(droppedAtBoundary.ok).toBe(false);
    if (droppedAtBoundary.ok) throw new Error("unreachable");
    expect(droppedAtBoundary.reason).toMatch(
      /not below the retention watermark/,
    );
  });

  // A dropped entry that the watermark has NOT passed is rejected (you
  // may only prune what the watermark cleared).
  test("rejects pruning a consumed entry the watermark has not passed", async () => {
    const prior = {
      [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(0),
      [consumedPathFor(ADDRESS_SEG, "msg-1")]: consumedBody(
        "msg-1",
        100,
        "run-1",
        150,
      ),
    };
    // Watermark stays at 0; dropping msg-1 (receivedAt 100 >= 0) is not
    // a watermark-passed prune.
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(0),
      },
      { priorFiles: prior },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /may be pruned only once the watermark has passed/,
    );
  });

  // The suffix prune IS permitted: drop the oldest tail (below the
  // advanced watermark), keep the rest at-or-above it.
  test("accepts pruning the oldest consumed tail below the advanced watermark", async () => {
    const prior = {
      [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(0),
      [consumedPathFor(ADDRESS_SEG, "msg-old")]: consumedBody(
        "msg-old",
        100,
        "run-old",
        150,
      ),
      [consumedPathFor(ADDRESS_SEG, "msg-new")]: consumedBody(
        "msg-new",
        300,
        "run-new",
        350,
      ),
    };
    // Advance watermark to 200: prune msg-old (100 < 200), retain
    // msg-new (300 >= 200).
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(200),
        [consumedPathFor(ADDRESS_SEG, "msg-new")]: consumedBody(
          "msg-new",
          300,
          "run-new",
          350,
        ),
      },
      { priorFiles: prior },
    );
    expect(r.ok).toBe(true);
  });

  // The freshly-written consumed entry is exempt from the retained
  // floor: a message consumed long after receipt may land below an
  // already-advanced watermark (it is pruned on the next commit).
  test("accepts a newly-added consumed entry below the watermark (slow-consumed message)", async () => {
    const prior = {
      [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(500),
      [processingPathFor(ADDRESS_SEG, 100, "msg-slow")]: inboxBody(
        "msg-slow",
        100,
      ),
    };
    // processing -> consumed for msg-slow whose receivedAt (100) is
    // below the prior watermark (500). The transition is legal and the
    // new entry is exempt from the floor.
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(500),
        [consumedPathFor(ADDRESS_SEG, "msg-slow")]: consumedBody(
          "msg-slow",
          100,
          "run-slow",
          600,
        ),
      },
      { priorFiles: prior },
    );
    expect(r.ok).toBe(true);
  });

  // The address may carry a watermark.json file without tripping the
  // unexpected-entry guard.
  test("accepts a watermark.json file as a permitted address child", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [watermarkPathFor(ADDRESS_SEG)]: watermarkBody(0),
      [inboxPathFor(ADDRESS_SEG, 100, "msg-1")]: inboxBody("msg-1", 100),
    });
    expect(r.ok).toBe(true);
  });
});

// End-to-end retention against a real on-disk store.
function isEnoent(cause: unknown): boolean {
  return cause instanceof Error && "code" in cause && cause.code === "ENOENT";
}

async function consumedCount(repoDir: string, seg: string): Promise<number> {
  const dir = path.join(
    repoDir,
    WORKFLOW_RUN_ADDRESSES_PREFIX,
    seg,
    WORKFLOW_RUN_CONSUMED_DIR,
  );
  try {
    const names = await fs.promises.readdir(dir);
    return names.filter((n) => n.endsWith(".json")).length;
  } catch (cause) {
    if (isEnoent(cause)) return 0;
    throw cause;
  }
}

async function readWatermarkOnDisk(
  repoDir: string,
  seg: string,
): Promise<number | null> {
  const file = path.join(
    repoDir,
    WORKFLOW_RUN_ADDRESSES_PREFIX,
    seg,
    WORKFLOW_RUN_WATERMARK_FILE,
  );
  let raw: string;
  try {
    raw = await fs.promises.readFile(file, "utf8");
  } catch (cause) {
    if (isEnoent(cause)) return null;
    throw cause;
  }
  const parsed: unknown = JSON.parse(raw);
  if (
    typeof parsed === "object" &&
    parsed !== null &&
    "watermark" in parsed &&
    typeof parsed.watermark === "number"
  ) {
    return parsed.watermark;
  }
  throw new Error("watermark.json shape invalid");
}

describe("claim-check API — retention watermark exactly-once + bounded", () => {
  // Gate 1(a): a duplicate WITHIN the window is still deduped (the
  // consumed/ entry is retained, so a re-enqueue is rejected).
  test("a duplicate within the retention window is deduped at enqueue", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-dup-window-");
    const horizon = 10_000;
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-1",
      authenticatedSender: SENDER,
      receivedAt: 1000,
    });
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    await markConsumed(store, principal, repoId, {
      address: ADDRESS,
      identity: await keyOf("msg-1"),
      runId: "run-1",
      consumedAt: 2000,
      retentionHorizonMs: horizon,
    });
    // Re-submit the same messageId still within the window (its
    // consumed/ entry is retained). receivedAt is a fresh, later value
    // but >= watermark, so the stale-reject does NOT fire; the
    // consumed-dedup does, surfacing as an already-present outcome.
    const outcome = await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-1",
      authenticatedSender: SENDER,
      receivedAt: 3000,
    });
    expect(outcome).toEqual({ outcome: "already-present", reason: "consumed" });
  });

  // Gate 1(b): a message whose receivedAt is below the watermark (its
  // dedup entry may have been pruned) is rejected at enqueue as stale,
  // NOT silently reprocessed.
  test("a message below the watermark is rejected at enqueue as stale", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore("cc-stale-");
    const horizon = 1000;
    // Drive a message at a late time so the watermark advances well
    // past an old receivedAt.
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-driver",
      authenticatedSender: SENDER,
      receivedAt: 100_000,
    });
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    const consumed = await markConsumed(store, principal, repoId, {
      address: ADDRESS,
      identity: await keyOf("msg-driver"),
      runId: "run-driver",
      consumedAt: 100_000,
      retentionHorizonMs: horizon,
    });
    // Watermark advanced to consumedAt - horizon = 99_000.
    expect(consumed.watermark).toBe(99_000);
    // A stale message arriving with an old receivedAt (50_000 < 99_000)
    // is refused loudly -- never reprocessed.
    await expect(
      enqueueInbox(store, principal, repoId, {
        address: ADDRESS,
        messageId: "msg-stale",
        authenticatedSender: SENDER,
        receivedAt: 50_000,
      }),
    ).rejects.toThrow(/claim_check_stale_enqueue/);
  });

  // Gate 1(c): a brand-new message with receivedAt >= watermark is
  // accepted normally.
  test("a fresh message at or above the watermark is accepted", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore("cc-fresh-");
    const horizon = 1000;
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-driver",
      authenticatedSender: SENDER,
      receivedAt: 100_000,
    });
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    await markConsumed(store, principal, repoId, {
      address: ADDRESS,
      identity: await keyOf("msg-driver"),
      runId: "run-driver",
      consumedAt: 100_000,
      retentionHorizonMs: horizon,
    });
    // watermark = 99_000; a new message at 100_500 is fine.
    const r = await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-fresh",
      authenticatedSender: SENDER,
      receivedAt: 100_500,
    });
    expect(r.outcome).toBe("enqueued");
    if (r.outcome !== "enqueued") throw new Error("expected enqueued");
    expect(r.inboxKey).toBe(`100500-${await keyOf("msg-fresh")}`);
  });

  // Gate 4: after N >> horizon-worth of messages with advancing time,
  // consumed/ holds ~one horizon's worth, not N.
  // This case drives ~180 real isogit commits (60 messages, each through
  // enqueue/dequeue/markConsumed). The boundedness logic keeps the work
  // per commit small -- that is what it asserts -- but the commit count
  // alone can exceed the 5s fast-suite default on a loaded machine, where
  // pure-JS git commits slow down. Give it an explicit ceiling well above
  // its normal sub-second runtime so load cannot turn a passing assertion
  // into a timeout.
  test("consumed/ stays bounded under many messages with advancing time", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-bounded-");
    const repoDir = store.getRepoDir(repoId);
    const seg = ADDRESS_SEG;
    const horizon = 1000; // retain ~1000ms worth of entries
    const step = 100; // a message every 100ms
    const n = 60; // 60 messages span 6000ms >> horizon
    for (let i = 0; i < n; i++) {
      const t = 10_000 + i * step;
      const messageId = `m-${String(i)}`;
      await enqueueInbox(store, principal, repoId, {
        address: ADDRESS,
        messageId,
        authenticatedSender: SENDER,
        receivedAt: t,
      });
      await dequeueToProcessing(store, principal, repoId, ADDRESS);
      await markConsumed(store, principal, repoId, {
        address: ADDRESS,
        identity: await keyOf(messageId),
        runId: `r-${String(i)}`,
        consumedAt: t,
        retentionHorizonMs: horizon,
      });
    }
    const count = await consumedCount(repoDir, seg);
    // Bounded: at most ceil(horizon/step)+1 entries are retained
    // (entries within [watermark, now]). It must NOT be ~N.
    const bound = Math.ceil(horizon / step) + 2;
    expect(count).toBeLessThanOrEqual(bound);
    expect(count).toBeLessThan(n);
    // The watermark advanced and tracks the prune boundary.
    const wm = await readWatermarkOnDisk(repoDir, seg);
    expect(wm).not.toBeNull();
    if (wm === null) throw new Error("unreachable");
    expect(wm).toBeGreaterThan(10_000);
  }, 30_000);

  // The watermark is monotonic across real commits: a later commit
  // with an earlier consumedAt does not move it backward.
  test("the watermark never regresses across markConsumed commits", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore("cc-mono-");
    const repoDir = store.getRepoDir(repoId);
    const horizon = 1000;
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "a",
      authenticatedSender: SENDER,
      receivedAt: 50_000,
    });
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    await markConsumed(store, principal, repoId, {
      address: ADDRESS,
      identity: await keyOf("a"),
      runId: "ra",
      consumedAt: 50_000,
      retentionHorizonMs: horizon,
    });
    const wmAfterA = await readWatermarkOnDisk(repoDir, ADDRESS_SEG);
    expect(wmAfterA).toBe(49_000);
    // A second message that arrived earlier (clock skew) and is
    // consumed with an earlier consumedAt must not drag the watermark
    // back. Its receivedAt (49_500) is >= the current watermark so the
    // enqueue is accepted.
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "b",
      authenticatedSender: SENDER,
      receivedAt: 49_500,
    });
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    const consumedB = await markConsumed(store, principal, repoId, {
      address: ADDRESS,
      identity: await keyOf("b"),
      runId: "rb",
      consumedAt: 49_600,
      retentionHorizonMs: horizon,
    });
    // horizonBoundary for b = 48_600 < priorWatermark 49_000, so the
    // watermark holds at 49_000.
    expect(consumedB.watermark).toBe(49_000);
    const wmAfterB = await readWatermarkOnDisk(repoDir, ADDRESS_SEG);
    expect(wmAfterB).toBe(49_000);
  });

  // Replay-vs-watermark regression (the path that becomes a silent
  // message-loss bug if someone "tightens" replay with a watermark
  // stale-check). A message that is already in processing/ -- past
  // dedup -- whose receivedAt has fallen BELOW an advanced watermark
  // must be re-admitted to inbox/ by replayProcessingToInbox (NOT
  // rejected as stale), then dequeued and consumed exactly once (not
  // lost, not double-processed).
  test("replay re-admits a below-watermark in-flight message and it completes exactly once", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-replay-wm-");
    const repoDir = store.getRepoDir(repoId);
    const horizon = 1000;

    // 1. An in-flight message: enqueued at receivedAt 10_000 and moved
    //    to processing (past dedup), left there to simulate a crash
    //    mid-handling.
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "inflight",
      authenticatedSender: SENDER,
      receivedAt: 10_000,
    });
    const inflightDequeue = await dequeueToProcessing(
      store,
      principal,
      repoId,
      ADDRESS,
    );
    expect(inflightDequeue?.envelope.messageId).toBe("inflight");

    // 2. Advance the watermark well past 10_000 by consuming a much
    //    newer message. consumedAt 100_000, horizon 1000 -> watermark
    //    99_000. The in-flight processing entry (10_000) is now below
    //    the watermark.
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "newer",
      authenticatedSender: SENDER,
      receivedAt: 100_000,
    });
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    const newerConsumed = await markConsumed(store, principal, repoId, {
      address: ADDRESS,
      identity: await keyOf("newer"),
      runId: "r-newer",
      consumedAt: 100_000,
      retentionHorizonMs: horizon,
    });
    expect(newerConsumed.watermark).toBe(99_000);
    const wm = await readWatermarkOnDisk(repoDir, ADDRESS_SEG);
    expect(wm).toBe(99_000);

    // 3. Replay must re-admit the below-watermark in-flight entry to
    //    inbox -- NOT reject it as stale. (A fresh enqueue at 10_000
    //    WOULD be refused; replay is intentionally exempt.)
    const replay = await replayProcessingToInbox(
      store,
      principal,
      repoId,
      ADDRESS,
    );
    expect(replay.replayedKeys).toContain(`10000-${await keyOf("inflight")}`);
    // The entry is back in inbox at its original filename key.
    const inboxDir = path.join(
      repoDir,
      WORKFLOW_RUN_ADDRESSES_PREFIX,
      ADDRESS_SEG,
      WORKFLOW_RUN_INBOX_DIR,
    );
    const inboxEntries = await fs.promises.readdir(inboxDir);
    expect(inboxEntries).toContain(`10000-${await keyOf("inflight")}.json`);

    // 4. It can be dequeued and consumed exactly once.
    const reDequeue = await dequeueToProcessing(
      store,
      principal,
      repoId,
      ADDRESS,
    );
    expect(reDequeue?.envelope.messageId).toBe("inflight");
    await markConsumed(store, principal, repoId, {
      address: ADDRESS,
      identity: await keyOf("inflight"),
      runId: "r-inflight",
      consumedAt: 101_000,
      retentionHorizonMs: horizon,
    });
    const consumedPath = path.join(
      repoDir,
      WORKFLOW_RUN_ADDRESSES_PREFIX,
      ADDRESS_SEG,
      WORKFLOW_RUN_CONSUMED_DIR,
      `${await keyOf("inflight")}.json`,
    );
    await fs.promises.access(consumedPath);

    // 5. No double-process: nothing remains to dequeue, and a
    //    re-enqueue of the same content (fresh receivedAt >= watermark)
    //    is now deduped by the retained consumed entry, surfacing as an
    //    already-present outcome.
    const drained = await dequeueToProcessing(
      store,
      principal,
      repoId,
      ADDRESS,
    );
    expect(drained).toBeNull();
    const outcome = await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "inflight",
      authenticatedSender: SENDER,
      receivedAt: 102_000,
    });
    expect(outcome).toEqual({ outcome: "already-present", reason: "consumed" });
  });
});

// A push that replaces the watermark makes the handler read the parent's
// watermark, which only the parent names. A receiver that lost it must
// fail the push as missing objects, which makes the sender resend the
// full history, not reject the push's content.
describe("claim-check API — a receive whose prior watermark the receiver lost", () => {
  test("rejects as missing_objects, and the full history restores the watermark", async () => {
    const hub = await makeClaimCheckStore("cc-lost-hub-");
    const { repoId, principal } = hub;
    await enqueueInbox(hub.store, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-1",
      authenticatedSender: SENDER,
      receivedAt: 1000,
    });
    await dequeueToProcessing(hub.store, principal, repoId, ADDRESS);
    await markConsumed(hub.store, principal, repoId, {
      address: ADDRESS,
      identity: await keyOf("msg-1"),
      runId: "run-1",
      consumedAt: 100_000,
      retentionHorizonMs: 1000,
    });
    const hubDir = hub.store.getRepoDir(repoId);
    const ackedSha = await hub.store.resolveRef(principal, repoId, REF);
    if (ackedSha === null) throw new Error("no claim-check commit");

    // The sender starts from a copy of the receiver's repository, so the
    // two share the history up to `ackedSha`.
    const sender = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: await makeClaimCheckTempDir("cc-lost-sender-"),
      signingKey: claimCheckSigningKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: () => ({ allowed: true }),
    });
    await fs.promises.cp(hubDir, sender.getRepoDir(repoId), {
      recursive: true,
    });
    sender.commitPackedTip(repoId, REF, ackedSha);
    const ship = async (priorSha: string) => {
      const { pack, commitSha } = await sender.createPack(
        principal,
        repoId,
        REF,
      );
      await hub.store.receivePack(
        principal,
        repoId,
        REF,
        pack,
        commitSha,
        priorSha,
      );
      sender.commitPackedTip(repoId, REF, commitSha);
      return commitSha;
    };

    await enqueueInbox(sender, principal, repoId, {
      address: ADDRESS,
      messageId: "msg-2",
      authenticatedSender: SENDER,
      receivedAt: 150_000,
    });
    await dequeueToProcessing(sender, principal, repoId, ADDRESS);
    const parentSha = await ship(ackedSha);
    const { oid: lostWatermark } = await git.readBlob({
      fs,
      dir: hubDir,
      oid: parentSha,
      filepath: watermarkPathFor(ADDRESS_SEG),
    });
    await fs.promises.rm(
      path.join(
        hubDir,
        ".git",
        "objects",
        lostWatermark.slice(0, 2),
        lostWatermark.slice(2),
      ),
    );

    await markConsumed(sender, principal, repoId, {
      address: ADDRESS,
      identity: await keyOf("msg-2"),
      runId: "run-2",
      consumedAt: 200_000,
      retentionHorizonMs: 1000,
    });
    await expect(ship(parentSha)).rejects.toThrow(
      /^missing_objects: commit [0-9a-f]{40} needs an object that is neither in the receiver's store nor in the pack$/,
    );
    expect(await hub.store.resolveRef(principal, repoId, REF)).toBe(parentSha);

    sender.forgetPackedTip(repoId, REF);
    const tipSha = await ship(parentSha);
    expect(await hub.store.resolveRef(principal, repoId, REF)).toBe(tipSha);
    await git.readBlob({ fs, dir: hubDir, oid: lostWatermark });
  });
});

const SENDER_A = "run_a@acme.localhost";
const SENDER_B = "run_b@acme.localhost";

async function scopedBody(
  sender: string,
  messageId: string,
  receivedAt: number,
  extra: Record<string, unknown> = {},
): Promise<{ key: string; body: string }> {
  const key = await deriveDeliveryKey(sender, messageId);
  return {
    key,
    body: JSON.stringify({
      messageId,
      authenticatedSender: sender,
      deliveryKey: key,
      receivedAt,
      address: ADDRESS,
      ...extra,
    }),
  };
}

describe("workflowRunKindHandler.validatePush -- dispatch evidence", () => {
  const eventPath = (seq: number) =>
    `${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events/${String(seq)}.json`;
  const received = (seq: number, signalId: unknown) =>
    eventBody(seq, "SignalReceived", { signalName: "continue", signalId });

  test("reports the dispatches only of the events a push adds", async () => {
    const prior = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [eventPath(0)]: eventBody(0, "RunStarted", {
        consumedDeliveryKey: "dk1:old",
      }),
    };
    const r = await validate(
      { ...prior, [eventPath(1)]: received(1, "sig-1") },
      { priorFiles: prior },
    );
    if (!r.ok) throw new Error(`expected ok, got: ${r.reason}`);
    expect(r.dispatchEvidence).toEqual({
      consumed: [],
      accepted: [
        { runId: "run-a", kind: "signal", id: "sig-1", legacy: false },
      ],
      pruned: [],
    });
  });

  test("reports the dispatches of a run log that arrives already sealed", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [`${WORKFLOW_RUN_RUNS_PREFIX}/run-a/events.jsonl`]: [
        eventBody(0, "RunStarted", { consumedDeliveryKey: "dk1:mail" }),
        received(1, "sig-1"),
        eventBody(2, "RunCompleted"),
        "",
      ].join("\n"),
    });
    if (!r.ok) throw new Error(`expected ok, got: ${r.reason}`);
    expect(r.dispatchEvidence?.accepted).toEqual([
      { runId: "run-a", kind: "mail", id: "dk1:mail", legacy: false },
      { runId: "run-a", kind: "signal", id: "sig-1", legacy: false },
    ]);
  });

  test("rejects a push that adds a malformed SignalReceived", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [eventPath(0)]: eventBody(0, "RunStarted"),
      [eventPath(1)]: received(1, 7),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/workflow_dispatch_signal_invalid/);
  });

  test("rejects a push that adds a RunStarted with a malformed consumed mail", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [eventPath(0)]: eventBody(0, "RunStarted", { consumedDeliveryKey: 7 }),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/workflow_dispatch_run_started_invalid/);
  });

  test("accepts a push over a malformed SignalReceived the store already holds", async () => {
    const prior = {
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [eventPath(0)]: eventBody(0, "RunStarted"),
      [eventPath(1)]: received(1, 7),
    };
    const r = await validate(
      {
        ...prior,
        [eventPath(2)]: eventBody(2, "SignalAwaited", {
          stepId: "ask",
          signalName: "continue",
        }),
      },
      { priorFiles: prior },
    );
    if (!r.ok) throw new Error(`expected ok, got: ${r.reason}`);
    expect(r.dispatchEvidence?.accepted).toEqual([]);
  });
});

describe("workflowRunKindHandler.validatePush — sender-scoped claim-check entries", () => {
  test("accepts an inbox entry filed under its delivery key", async () => {
    const { key, body } = await scopedBody(SENDER_A, "<m@x>", 100);
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [inboxPathFor(ADDRESS_SEG, 100, key)]: body,
    });
    expect(r).toEqual({
      ok: true,
      dispatchEvidence: { consumed: [], accepted: [], pruned: [] },
    });
  });

  test("accepts two senders' entries that share one Message-ID", async () => {
    const a = await scopedBody(SENDER_A, "<m@x>", 100);
    const b = await scopedBody(SENDER_B, "<m@x>", 101);
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [inboxPathFor(ADDRESS_SEG, 100, a.key)]: a.body,
      [inboxPathFor(ADDRESS_SEG, 101, b.key)]: b.body,
    });
    expect(r).toEqual({
      ok: true,
      dispatchEvidence: { consumed: [], accepted: [], pruned: [] },
    });
  });

  test("rejects a delivery key that is not the key of its sender and Message-ID", async () => {
    const { key } = await scopedBody(SENDER_A, "<m@x>", 100);
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [inboxPathFor(ADDRESS_SEG, 100, key)]: JSON.stringify({
        messageId: "<m@x>",
        authenticatedSender: SENDER_B,
        deliveryKey: key,
        receivedAt: 100,
        address: ADDRESS,
      }),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/is not the key of its authenticatedSender/);
  });

  test("rejects an entry that carries only one of the sender and the key", async () => {
    const { key } = await scopedBody(SENDER_A, "<m@x>", 100);
    for (const fields of [
      { deliveryKey: key },
      { authenticatedSender: SENDER_A },
    ]) {
      const identity = "deliveryKey" in fields ? key : "<m@x>";
      const r = await validate({
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [inboxPathFor(ADDRESS_SEG, 100, identity)]: JSON.stringify({
          messageId: "<m@x>",
          ...fields,
          receivedAt: 100,
          address: ADDRESS,
        }),
      });
      expect(r.ok).toBe(false);
      if (r.ok) throw new Error("unreachable");
      expect(r.reason).toMatch(/carries only one of/);
    }
  });

  test("rejects a scoped consumed entry backed by a legacy processing entry of the same name", async () => {
    // A legacy Message-ID can be the very string of a delivery key, so the
    // filenames agree while the two entries name different messages.
    const { key } = await scopedBody(SENDER_A, "<m@x>", 100);
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [consumedPathFor(ADDRESS_SEG, key)]: JSON.stringify({
          messageId: "<m@x>",
          authenticatedSender: SENDER_A,
          deliveryKey: key,
          receivedAt: 100,
          address: ADDRESS,
          runId: "run-1",
          consumedAt: 200,
        }),
      },
      {
        priorFiles: {
          [WORKFLOW_RUN_GITIGNORE_PATH]: "",
          [processingPathFor(ADDRESS_SEG, 100, key)]: inboxBody(key, 100),
        },
      },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /does not name the same message as the prior processing entry/,
    );
  });

  test("rejects a legacy consumed entry backed by a scoped processing entry of the same name", async () => {
    const { key, body } = await scopedBody(SENDER_A, "<m@x>", 100);
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [consumedPathFor(ADDRESS_SEG, key)]: consumedBody(
          key,
          100,
          "run-1",
          200,
        ),
      },
      {
        priorFiles: {
          [WORKFLOW_RUN_GITIGNORE_PATH]: "",
          [processingPathFor(ADDRESS_SEG, 100, key)]: body,
        },
      },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /does not name the same message as the prior processing entry/,
    );
  });

  test("rejects a legacy processing entry backed by a scoped inbox entry of the same name", async () => {
    const { key, body } = await scopedBody(SENDER_A, "<m@x>", 100);
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [processingPathFor(ADDRESS_SEG, 100, key)]: inboxBody(key, 100),
      },
      {
        priorFiles: {
          [WORKFLOW_RUN_GITIGNORE_PATH]: "",
          [inboxPathFor(ADDRESS_SEG, 100, key)]: body,
        },
      },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /does not name the same message as the prior inbox entry/,
    );
  });

  test("rejects a sender that contains NUL without throwing", async () => {
    const r = await validate({
      [WORKFLOW_RUN_GITIGNORE_PATH]: "",
      [inboxPathFor(ADDRESS_SEG, 100, "mail-00")]: JSON.stringify({
        messageId: "<m@x>",
        authenticatedSender: "a\u0000b",
        deliveryKey: "mail-00",
        receivedAt: 100,
        address: ADDRESS,
      }),
    });
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(/authenticatedSender contains NUL/);
  });

  test("rejects a scoped processing entry backed by a legacy inbox entry of the same name", async () => {
    const { key, body } = await scopedBody(SENDER_A, "<m@x>", 100);
    const r = await validate(
      {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [processingPathFor(ADDRESS_SEG, 100, key)]: body,
      },
      {
        priorFiles: {
          [WORKFLOW_RUN_GITIGNORE_PATH]: "",
          [inboxPathFor(ADDRESS_SEG, 100, key)]: inboxBody(key, 100),
        },
      },
    );
    expect(r.ok).toBe(false);
    if (r.ok) throw new Error("unreachable");
    expect(r.reason).toMatch(
      /does not name the same message as the prior inbox entry/,
    );
  });
});

describe("claim-check API — sender-scoped entries", () => {
  test("consumes a scoped entry under its key and keeps its sender and Message-ID", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-scoped-");
    const { key, body } = await scopedBody(SENDER_A, "<m@x>", 100);
    await store.writeTree(principal, repoId, "refs/heads/events", {
      files: {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [inboxPathFor(ADDRESS_SEG, 100, key)]: body,
      },
      message: "seed a sender-scoped inbox entry",
    });
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    const processing = await readProcessingEntry(
      store,
      principal,
      repoId,
      ADDRESS,
      key,
    );
    expect(processing?.envelope.authenticatedSender).toBe(SENDER_A);

    const consumed = await markConsumed(store, principal, repoId, {
      address: ADDRESS,
      identity: key,
      runId: "run-1",
      consumedAt: 200,
    });
    expect(consumed.envelope).toMatchObject({
      messageId: "<m@x>",
      authenticatedSender: SENDER_A,
      deliveryKey: key,
      receivedAt: 100,
    });
    const onDisk = await fs.promises.readFile(
      path.join(store.getRepoDir(repoId), consumedPathFor(ADDRESS_SEG, key)),
      "utf-8",
    );
    expect(JSON.parse(onDisk)).toMatchObject({ deliveryKey: key });
  });

  test("an identity that ends another identity does not match it", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore("cc-exact-");
    // A legacy entry is filed under its bare Message-ID, so its identity can
    // end with another Message-ID.
    await store.writeTree(principal, repoId, REF, {
      files: {
        [WORKFLOW_RUN_GITIGNORE_PATH]: "",
        [inboxPathFor(ADDRESS_SEG, 100, "x-abc")]: inboxBody("x-abc", 100),
      },
      message: "seed a legacy inbox entry",
    });
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    const second = await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "abc",
      authenticatedSender: SENDER,
      receivedAt: 101,
    });
    expect(second.outcome).toBe("enqueued");
    expect(
      await readProcessingEntry(store, principal, repoId, ADDRESS, "abc"),
    ).toBeNull();
    await expect(
      markConsumed(store, principal, repoId, {
        address: ADDRESS,
        identity: "abc",
        runId: "run-1",
        consumedAt: 200,
      }),
    ).rejects.toThrow(/claim_check_processing_not_found/);
  });
});

// The sender-scoped de-duplication of `enqueueInbox`. A legacy entry cannot
// be added through the real handler in every state these cases need, so they
// seed it through a permissive one.
describe("claim-check API — enqueueInbox sender-scoped de-duplication", () => {
  const OTHER_SENDER = "carol@example.com";

  // The store accepts every push until `enforce` is called, and from then on
  // validates each push with the real kind handler.
  async function makePermissiveStore(prefix: string): Promise<{
    store: ReturnType<typeof createRepoStore>;
    repoId: RepoId;
    enforce: () => void;
  }> {
    let enforced = false;
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: await makeClaimCheckTempDir(prefix),
      signingKey: claimCheckSigningKey,
      handlers: {
        "workflow-run": {
          kind: "workflow-run",
          directoryPrefix: "workflow-runs",
          validatePush: (args) =>
            enforced ? workflowRunKindHandler.validatePush(args) : { ok: true },
          onRefUpdated: () => undefined,
        },
      },
      authorize: () => ({ allowed: true }),
    });
    const repoId: RepoId = {
      kind: "workflow-run",
      id: `dep-${Math.random().toString(36).slice(2, 10)}`,
    };
    await store.initRepo(repoId);
    return {
      store,
      repoId,
      enforce: () => {
        enforced = true;
      },
    };
  }

  async function seed(
    store: ReturnType<typeof createRepoStore>,
    repoId: RepoId,
    files: Record<string, string>,
  ): Promise<void> {
    await store.writeTree(HUB_PRINCIPAL, repoId, REF, {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "", ...files },
      message: "seed claim-check entries",
    });
  }

  async function inboxNames(
    store: ReturnType<typeof createRepoStore>,
    repoId: RepoId,
  ): Promise<string[]> {
    const dir = path.join(
      store.getRepoDir(repoId),
      WORKFLOW_RUN_ADDRESSES_PREFIX,
      ADDRESS_SEG,
      WORKFLOW_RUN_INBOX_DIR,
    );
    return (await fs.promises.readdir(dir)).sort();
  }

  test("two senders with one Message-ID both enqueue", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore("cc-two-");
    const first = await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "<m@x>",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    const second = await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "<m@x>",
      authenticatedSender: OTHER_SENDER,
      receivedAt: 101,
    });
    expect(first.outcome).toBe("enqueued");
    expect(second.outcome).toBe("enqueued");
    expect(await inboxNames(store, repoId)).toEqual(
      [
        `100-${await keyOf("<m@x>")}.json`,
        `101-${await keyOf("<m@x>", OTHER_SENDER)}.json`,
      ].sort(),
    );
  });

  test("a redelivery from the same sender is already present in each state", async () => {
    const { store, repoId, principal } = await makeClaimCheckStore("cc-same-");
    const redeliver = (receivedAt: number) =>
      enqueueInbox(store, principal, repoId, {
        address: ADDRESS,
        messageId: "<m@x>",
        authenticatedSender: SENDER,
        receivedAt,
      });
    expect((await redeliver(100)).outcome).toBe("enqueued");
    expect(await redeliver(100)).toEqual({
      outcome: "already-present",
      reason: "duplicate",
    });
    expect(await redeliver(200)).toEqual({
      outcome: "already-present",
      reason: "already_inbox",
    });
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    expect(await redeliver(300)).toEqual({
      outcome: "already-present",
      reason: "processing",
    });
    await markConsumed(store, principal, repoId, {
      address: ADDRESS,
      identity: await keyOf("<m@x>"),
      runId: "run-1",
      consumedAt: 400,
    });
    expect(await redeliver(500)).toEqual({
      outcome: "already-present",
      reason: "consumed",
    });
  });

  test("a legacy consumed entry for the Message-ID makes the enqueue already present", async () => {
    const { store, repoId } = await makePermissiveStore("cc-legacy-hit-");
    await seed(store, repoId, {
      [consumedPathFor(ADDRESS_SEG, "<m@x>")]: consumedBody(
        "<m@x>",
        100,
        "run-old",
        150,
      ),
    });
    const outcome = await enqueueInbox(store, HUB_PRINCIPAL, repoId, {
      address: ADDRESS,
      messageId: "<m@x>",
      authenticatedSender: SENDER,
      receivedAt: 200,
    });
    expect(outcome).toEqual({ outcome: "already-present", reason: "consumed" });
  });

  test("legacy inbox and processing entries for the Message-ID make the enqueue already present", async () => {
    const { store, repoId } = await makePermissiveStore("cc-legacy-queue-");
    await seed(store, repoId, {
      [processingPathFor(ADDRESS_SEG, 100, "<p@x>")]: inboxBody("<p@x>", 100),
      [inboxPathFor(ADDRESS_SEG, 100, "<i@x>")]: inboxBody("<i@x>", 100),
    });
    const enqueue = (messageId: string) =>
      enqueueInbox(store, HUB_PRINCIPAL, repoId, {
        address: ADDRESS,
        messageId,
        authenticatedSender: SENDER,
        receivedAt: 200,
      });
    expect(await enqueue("<p@x>")).toEqual({
      outcome: "already-present",
      reason: "processing",
    });
    expect(await enqueue("<i@x>")).toEqual({
      outcome: "already-present",
      reason: "already_inbox",
    });
  });

  test("a legacy consumed entry named as the delivery key does not block the enqueue", async () => {
    const { store, repoId } = await makePermissiveStore("cc-legacy-named-k-");
    const key = await keyOf("<m@x>");
    // A legacy entry carries no key, so its name is a Message-ID that only
    // looks like a delivery key.
    await seed(store, repoId, {
      [consumedPathFor(ADDRESS_SEG, key)]: consumedBody(
        key,
        100,
        "run-old",
        150,
      ),
    });
    const outcome = await enqueueInbox(store, HUB_PRINCIPAL, repoId, {
      address: ADDRESS,
      messageId: "<m@x>",
      authenticatedSender: SENDER,
      receivedAt: 200,
    });
    expect(outcome.outcome).toBe("enqueued");
    expect(await inboxNames(store, repoId)).toEqual([`200-${key}.json`]);
  });

  test("legacy processing and inbox entries named as the delivery key do not make the enqueue already present", async () => {
    const key = await keyOf("<m@x>");
    // A legacy entry carries no key, so its name is a Message-ID that only
    // looks like a delivery key. It still holds that identity, so the
    // validator refuses the new entry, and the mail stays unacknowledged.
    for (const [seedPath, refusal] of [
      [
        processingPathFor(ADDRESS_SEG, 100, key),
        /appears in multiple queue states/,
      ],
      [
        inboxPathFor(ADDRESS_SEG, 100, key),
        /appears at multiple inbox positions/,
      ],
    ] as const) {
      const { store, repoId, enforce } = await makePermissiveStore(
        "cc-legacy-queue-named-k-",
      );
      await seed(store, repoId, { [seedPath]: inboxBody(key, 100) });
      enforce();
      await expect(
        enqueueInbox(store, HUB_PRINCIPAL, repoId, {
          address: ADDRESS,
          messageId: "<m@x>",
          authenticatedSender: SENDER,
          receivedAt: 200,
        }),
      ).rejects.toThrow(refusal);
    }
  });

  test("a sender-scoped consumed entry does not block another sender's mail whose Message-ID is its key", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-scoped-key-id-");
    const key = await keyOf("<m@x>");
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "<m@x>",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    await markConsumed(store, principal, repoId, {
      address: ADDRESS,
      identity: key,
      runId: "run-1",
      consumedAt: 150,
    });
    // The consumed entry is filed under the key, but it carries the key, so
    // it is not the legacy entry of a mail whose Message-ID is the key.
    const other = await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: key,
      authenticatedSender: OTHER_SENDER,
      receivedAt: 200,
    });
    expect(other.outcome).toBe("enqueued");
  });

  test("a sender-scoped consumed entry does not block another sender's mail with the Message-ID", async () => {
    const { store, repoId, principal } =
      await makeClaimCheckStore("cc-scoped-");
    await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "<m@x>",
      authenticatedSender: SENDER,
      receivedAt: 100,
    });
    await dequeueToProcessing(store, principal, repoId, ADDRESS);
    await markConsumed(store, principal, repoId, {
      address: ADDRESS,
      identity: await keyOf("<m@x>"),
      runId: "run-1",
      consumedAt: 150,
    });
    const other = await enqueueInbox(store, principal, repoId, {
      address: ADDRESS,
      messageId: "<m@x>",
      authenticatedSender: OTHER_SENDER,
      receivedAt: 200,
    });
    expect(other.outcome).toBe("enqueued");
  });

  test("a legacy entry de-duplicates the Message-ID for every sender", async () => {
    // A legacy entry names no sender, so its de-duplication is by
    // Message-ID alone: it blocks the mail of each sender.
    const { store, repoId } = await makePermissiveStore("cc-legacy-all-");
    await seed(store, repoId, {
      [consumedPathFor(ADDRESS_SEG, "<m@x>")]: consumedBody(
        "<m@x>",
        100,
        "run-old",
        150,
      ),
    });
    for (const sender of [SENDER, OTHER_SENDER]) {
      const outcome = await enqueueInbox(store, HUB_PRINCIPAL, repoId, {
        address: ADDRESS,
        messageId: "<m@x>",
        authenticatedSender: sender,
        receivedAt: 200,
      });
      expect(outcome).toEqual({
        outcome: "already-present",
        reason: "consumed",
      });
    }
  });

  test("refuses to write over a legacy inbox entry that holds the new entry's path", async () => {
    const { store, repoId } = await makePermissiveStore("cc-path-taken-");
    const key = await keyOf("<m@x>");
    await seed(store, repoId, {
      [inboxPathFor(ADDRESS_SEG, 200, key)]: inboxBody(key, 200),
    });
    await expect(
      enqueueInbox(store, HUB_PRINCIPAL, repoId, {
        address: ADDRESS,
        messageId: "<m@x>",
        authenticatedSender: SENDER,
        receivedAt: 200,
      }),
    ).rejects.toThrow(/claim_check_inbox_path_taken/);
  });
});
