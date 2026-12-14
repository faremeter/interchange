// `loadParkedApproval` durable reads: the sidecar binding recovers a parked
// correlation's approval snapshot for the child's re-registration enumeration.
//
// The snapshot lives in the step's committed state in the workflow-run
// substrate, under the top-level run at the key of the step's place, stamped
// with the invocation that parked; the read reconstructs it and ignores
// another invocation's state. A read for a park's gate also takes state with
// no stamp parked on that gate. A park held only in a step's local
// per-attempt store is not read.

import { afterAll, describe, expect, test } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import type { ApprovalSnapshot } from "@intx/types/tool-execution";
import type { PendingOperation } from "@intx/types/reactor";
import { generateKeyPair } from "@intx/crypto";
import {
  createRepoStore,
  workflowRunKindHandler,
  WORKFLOW_RUN_GITIGNORE_PATH,
  type RepoId,
  type RepoStore,
  type WorkflowRunWorkflowProcessPrincipal,
} from "@intx/hub-sessions";
import { defineAgent } from "@intx/agent";
import {
  createIsogitStore,
  createNodeStorageRuntime,
  createIsogitStorage,
} from "@intx/storage-isogit/node";
import { signalName } from "@intx/types/signals";
import { stepPlaceKey, type StepPlace } from "@intx/types/step-place";
import {
  defineWorkflow,
  loop,
  loopBodyRunId,
  sectionBodyRunId,
  step,
  type LoadParkedApproval,
  type WorkflowDefinition,
} from "@intx/workflow";
import { commitBuffered, dropChain } from "@intx/workflow/runtime";
import { waitForEvent } from "@intx/workflow/testing";
import { createDurableConversationStore } from "@intx/workflow-host";
import { commitStepStateDelta } from "@intx/workflow-host/testing";

import { createWorkflowRunRepoStore } from "../adapters/repo-store";
import type { ControlChannelSender } from "../ipc/control-sender";
import { createParkReleases } from "./park-releases";
import {
  createDeploymentHostScheduler,
  createLoadParkedApproval,
  readParkedApprovalSnapshot,
  stepStorageRoot,
} from "./substrate-factory";

const WORKFLOW_RUN_REPO_ID: RepoId = {
  kind: "workflow-run",
  id: "parked-approval",
};
const WORKFLOW_RUN_REF = "refs/heads/main";
const RUN_ID = "run_parked";
const PRINCIPAL: WorkflowRunWorkflowProcessPrincipal = {
  kind: "workflow-process",
  anchorRunId: WORKFLOW_RUN_REPO_ID.id,
};
const COMMITTED_READS = {
  workflowRunRef: WORKFLOW_RUN_REF,
  principal: PRINCIPAL,
};
const EMPTY_USAGE = {
  input: 0,
  output: 0,
  cacheRead: 0,
  cacheWrite: 0,
  thinking: 0,
};

const snapshot: ApprovalSnapshot = {
  name: "charge_card",
  description: "Charge the customer's card",
  inputSchema: { type: "object" },
  arguments: { amount: 100 },
};

function pendingApproval(
  correlationId: string,
  approvalSnapshot?: ApprovalSnapshot,
): PendingOperation {
  return {
    correlationId,
    kind: "approval",
    registeredAt: 0,
    gateId: `gate-${correlationId}`,
    turnId: `turn-${correlationId}`,
    gated: true,
    ...(approvalSnapshot !== undefined ? { approvalSnapshot } : {}),
  };
}

const tempDirs: string[] = [];

afterAll(async () => {
  for (const dir of tempDirs.splice(0)) {
    await fs.rm(dir, { recursive: true, force: true });
  }
});

async function makeTempDir(): Promise<string> {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "parked-approval-"));
  tempDirs.push(dir);
  return dir;
}

/**
 * A workflow-run substrate with the production kind handler validating every
 * write, rooted beside the host data dir `dataDir` so a step's local stores
 * never land in the repo's working tree.
 */
async function createSubstrate(dataDir: string): Promise<RepoStore> {
  const substrate = createRepoStore({
    runtime: createNodeStorageRuntime(),
    dataDir: path.join(dataDir, "substrate"),
    signingKey: await generateKeyPair(),
    handlers: { "workflow-run": workflowRunKindHandler },
    authorize: () => ({ allowed: true }),
  });
  await substrate.writeTree(
    { kind: "hub" },
    WORKFLOW_RUN_REPO_ID,
    WORKFLOW_RUN_REF,
    { files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" }, message: "genesis" },
  );
  return substrate;
}

const testSigner = (payload: string): Promise<string> =>
  Promise.resolve(`sig:${payload.length}`);

/**
 * Park attempt `attempt` of step "s" in `runId`, at `stepPath`, the way a
 * step invocation does: its durable store commits the pending operations to the
 * state of the step's place under the top-level run.
 */
async function parkStep(
  substrate: RepoStore,
  runId: string,
  attempt: number,
  pendingOperations: PendingOperation[],
  stepPath: readonly string[] = ["s"],
): Promise<void> {
  const store = await createDurableConversationStore({
    isogit: createIsogitStorage(createNodeStorageRuntime()),
    localStoreDir: await makeTempDir(),
    signer: testSigner,
    substrate,
    workflowRunRepoId: WORKFLOW_RUN_REPO_ID,
    workflowRunRef: WORKFLOW_RUN_REF,
    principal: PRINCIPAL,
    runId: RUN_ID,
    stepId: stepPlaceKey({ stepPath }),
    lifetime: {
      invocation: { runId, stepId: "s", attempt },
    },
    mailboxAddress: "agent@example.com",
  });
  await store.restoreFromSubstrate();
  await store.storage.writeMetadata({
    pendingOperations,
    tokenUsage: EMPTY_USAGE,
  });
  await commitStepStateDelta(
    {
      substrate,
      workflowRunRepoId: WORKFLOW_RUN_REPO_ID,
      workflowRunRef: WORKFLOW_RUN_REF,
      principal: PRINCIPAL,
    },
    await store.settle(),
  );
}

describe("readParkedApprovalSnapshot", () => {
  async function coordinate(correlationId: string) {
    return {
      substrate: await createSubstrate(await makeTempDir()),
      workflowRunRepoId: WORKFLOW_RUN_REPO_ID,
      ...COMMITTED_READS,
      topLevelRunId: RUN_ID,
      runId: "run-1",
      stepId: "s",
      attempt: 1,
      place: { stepPath: ["s"] },
      correlationId,
    };
  }

  test("reconstructs the snapshot from the step's committed state", async () => {
    const at = await coordinate("corr-1");
    await parkStep(at.substrate, "run-1", 1, [
      pendingApproval("corr-1", snapshot),
    ]);

    expect(await readParkedApprovalSnapshot(at)).toEqual(snapshot);
  });

  test("returns undefined when the step has no committed state", async () => {
    const at = await coordinate("corr-x");

    expect(await readParkedApprovalSnapshot(at)).toBeUndefined();
  });

  test("returns undefined for a correlation with no matching pending op", async () => {
    const at = await coordinate("corr-other");
    await parkStep(at.substrate, "run-1", 1, [
      pendingApproval("corr-a", snapshot),
    ]);

    expect(await readParkedApprovalSnapshot(at)).toBeUndefined();
  });

  test("returns undefined for a matching op that carries no snapshot", async () => {
    const at = await coordinate("corr-1");
    await parkStep(at.substrate, "run-1", 1, [pendingApproval("corr-1")]);

    expect(await readParkedApprovalSnapshot(at)).toBeUndefined();
  });
});

// Which of a step's stores answers for a park, and which invocation's state.
describe("readParkedApprovalSnapshot over a step's stores", () => {
  async function coordinate(
    runId: string,
    attempt: number,
    place: StepPlace = { stepPath: ["s"] },
  ) {
    const dataDir = await makeTempDir();
    const isogit = createIsogitStorage(createNodeStorageRuntime());
    return {
      dataDir,
      path: isogit.normalizedRuntime.path,
      substrate: await createSubstrate(dataDir),
      workflowRunRepoId: WORKFLOW_RUN_REPO_ID,
      ...COMMITTED_READS,
      topLevelRunId: RUN_ID,
      runId,
      stepId: "s",
      attempt,
      place,
      correlationId: "corr-1",
    };
  }

  /**
   * Park a step in its local per-attempt store only, the way a sidecar from
   * before committed step state did.
   */
  async function parkLocally(
    at: Awaited<ReturnType<typeof coordinate>>,
    pendingOperations: PendingOperation[],
  ): Promise<void> {
    const store = await createIsogitStore(stepStorageRoot(at), testSigner);
    await store.writeMetadata({ pendingOperations, tokenUsage: EMPTY_USAGE });
  }

  test("ignores another attempt's committed state", async () => {
    const at = await coordinate("run-1", 2);
    await parkStep(at.substrate, "run-1", 1, [
      pendingApproval("corr-1", snapshot),
    ]);

    expect(await readParkedApprovalSnapshot(at)).toBeUndefined();
  });

  test("reads a body step's park from the key of its place", async () => {
    const stepPath = ["section", "s"];
    const at = await coordinate("run-body-1", 1, { stepPath });
    await parkStep(
      at.substrate,
      "run-body-1",
      1,
      [pendingApproval("corr-1", snapshot)],
      stepPath,
    );

    expect(await readParkedApprovalSnapshot(at)).toEqual(snapshot);
    expect(
      await readParkedApprovalSnapshot(
        await coordinate("run-body-1", 1, { stepPath: ["other", "s"] }),
      ),
    ).toBeUndefined();
  });

  test("ignores a park another invocation of the same place committed", async () => {
    const stepPath = ["section", "s"];
    const at = await coordinate("run-body-2", 1, { stepPath });
    await parkStep(
      at.substrate,
      "run-body-1",
      1,
      [pendingApproval("corr-1", snapshot)],
      stepPath,
    );

    expect(await readParkedApprovalSnapshot(at)).toBeUndefined();
  });

  test("does not read a park held only in the local store", async () => {
    const at = await coordinate("run-1", 1);
    await parkLocally(at, [pendingApproval("corr-1", snapshot)]);

    expect(await readParkedApprovalSnapshot(at)).toBeUndefined();
  });

  test("reads the committed state, not the local store", async () => {
    const at = await coordinate("run-1", 1);
    await parkStep(at.substrate, "run-1", 1, [
      pendingApproval("corr-1", snapshot),
    ]);
    await parkLocally(at, [pendingApproval("stale", snapshot)]);

    expect(await readParkedApprovalSnapshot(at)).toEqual(snapshot);
  });
});

describe("createLoadParkedApproval", () => {
  const agent = defineAgent({
    id: "a",
    systemPrompt: "s",
    tools: [],
    capabilities: [],
    inference: { sources: [{ provider: "anthropic", model: "m" }] },
  });
  const agentBody = (id: string): WorkflowDefinition =>
    defineWorkflow({
      id,
      trigger: { type: "manual" },
      steps: { s: step({ agent }) },
    });

  // A deployment whose park read reads the parks of its runs.
  async function deployment(): Promise<{
    substrate: RepoStore;
    loadParkedApproval: LoadParkedApproval;
  }> {
    const substrate = await createSubstrate(await makeTempDir());
    const loadParkedApproval = createLoadParkedApproval({
      substrate,
      workflowRunRepoId: WORKFLOW_RUN_REPO_ID,
      ...COMMITTED_READS,
      topLevelRunId: RUN_ID,
    });
    return { substrate, loadParkedApproval };
  }

  test.each([
    ["the top-level run", RUN_ID, ["s"]],
    ["a childWorkflow child", "run-child", ["child", "s"]],
    [
      "an onTrigger body",
      sectionBodyRunId(RUN_ID, "section", 0),
      ["section", "s"],
    ],
    [
      "a loop iteration inside a child",
      loopBodyRunId("run-child", "loop", 0),
      ["child", "loop", "s"],
    ],
  ])(
    "%s reads its parks from its committed step state",
    async (_name, runId, stepPath) => {
      const { substrate, loadParkedApproval } = await deployment();
      await parkStep(
        substrate,
        runId,
        1,
        [pendingApproval("corr-parked", snapshot)],
        stepPath,
      );
      const at = { runId, stepId: "s", attempt: 1, place: { stepPath } };

      expect(
        await loadParkedApproval({ ...at, correlationId: "corr-parked" }),
      ).toEqual(snapshot);
    },
  );

  test("a body does not adopt the park an earlier body of its place committed", async () => {
    const { substrate, loadParkedApproval } = await deployment();
    const stepPath = ["section", "s"];
    await parkStep(
      substrate,
      sectionBodyRunId(RUN_ID, "section", 0),
      1,
      [
        {
          ...pendingApproval("corr-stale", snapshot),
          suspendedCall: { id: "call-stale", name: "t", arguments: {} },
        },
      ],
      stepPath,
    );
    const at = {
      runId: sectionBodyRunId(RUN_ID, "section", 1),
      stepId: "s",
      attempt: 1,
      place: { stepPath },
    };

    expect(
      await loadParkedApproval({ ...at, correlationId: "corr-stale" }),
    ).toBeUndefined();
  });

  // A loop must name another step as its onExhausted, so a workflow's one
  // step cannot be a loop.
  test.each(["loop", "done"])(
    "a deployment's one step cannot be a loop, whose onExhausted names %s",
    (onExhausted) => {
      expect(() =>
        defineWorkflow({
          id: "looped",
          trigger: { type: "manual" },
          steps: {
            loop: loop({
              body: agentBody("loop-body"),
              while: "cont",
              carry: "next",
              input: { literal: 0 },
              maxIterations: 3,
              onExhausted,
            }),
          },
        }),
      ).toThrow("onExhausted");
    },
  );
});

// A place whose key "<130 c>.<130 d>.s" is longer than a state directory
// name can be. No write can store state at such a place.
const OVER_LIMIT_PATH = ["c".repeat(130), "d".repeat(130), "s"];

describe("createLoadParkedApproval at a place too long to hold state", () => {
  async function coldRead(): Promise<{
    substrate: RepoStore;
    loadParkedApproval: LoadParkedApproval;
  }> {
    const substrate = await createSubstrate(await makeTempDir());
    const loadParkedApproval = createLoadParkedApproval({
      substrate,
      workflowRunRepoId: WORKFLOW_RUN_REPO_ID,
      ...COMMITTED_READS,
      topLevelRunId: RUN_ID,
    });
    return { substrate, loadParkedApproval };
  }

  test("a park read finds no state there and does not throw", async () => {
    const { loadParkedApproval } = await coldRead();
    const at = {
      runId: "run-body",
      stepId: "s",
      attempt: 1,
      place: { stepPath: OVER_LIMIT_PATH },
    };

    expect(
      await loadParkedApproval({ ...at, correlationId: "corr-1" }),
    ).toBeUndefined();
  });
});

describe("createDeploymentHostScheduler", () => {
  test("a retire the scheduler flushes sends park.release", async () => {
    const substrate = await createSubstrate(await makeTempDir());
    const runId = "run_scheduler_flush";
    const at = "2026-01-01T00:00:00.000Z";
    const history = createWorkflowRunRepoStore({
      substrate,
      repoId: WORKFLOW_RUN_REPO_ID,
      principal: PRINCIPAL,
      ref: WORKFLOW_RUN_REF,
    });
    await history.appendBatch(runId, [
      {
        kind: "RunStarted",
        seq: 1,
        at,
        runId,
        definitionHash: "definition",
        trigger: { type: "manual", payload: null },
      },
      {
        kind: "StepStarted",
        seq: 2,
        at,
        stepId: "ask",
        attempt: 1,
        input: { ref: "inline:null" },
      },
      {
        kind: "SignalAwaited",
        seq: 3,
        at,
        stepId: "ask",
        signalName: signalName("corr-1"),
        parkKind: "approval",
      },
      // Already due, so the scheduler fires it as it starts.
      { kind: "TimerSet", seq: 4, at, timerId: "t-due", fireAt: at },
    ]);
    // The run buffers a retire that nothing has flushed when the scheduler
    // commits the timer.
    await commitBuffered({ repoStore: history }, runId, {
      kind: "SignalAwaitAbandoned",
      seq: 0,
      at,
      stepId: "ask",
      signalName: signalName("corr-1"),
    });
    const releases: unknown[] = [];
    const sender: ControlChannelSender = {
      seq: 0,
      send: (payload) => {
        if (payload.type === "park.release") releases.push(payload.data);
        return Promise.resolve();
      },
    };
    const scheduler = createDeploymentHostScheduler({
      substrate,
      principal: PRINCIPAL,
      workflowRunRepoId: WORKFLOW_RUN_REPO_ID,
      workflowRunRef: WORKFLOW_RUN_REF,
      parkReleases: createParkReleases(sender),
    });
    try {
      await scheduler.start();
      await waitForEvent(
        history,
        runId,
        (event) => event.kind === "TimerFired",
      );

      expect(releases).toEqual([{ runId, correlationId: "corr-1" }]);
      expect((await history.read(runId)).map((event) => event.kind)).toEqual([
        "RunStarted",
        "StepStarted",
        "SignalAwaited",
        "TimerSet",
        "SignalAwaitAbandoned",
        "TimerFired",
      ]);
    } finally {
      await scheduler.stop();
      dropChain(runId);
    }
  });
});
