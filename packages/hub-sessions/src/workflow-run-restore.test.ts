import { expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";

import { generateKeyPair } from "@intx/crypto";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";

import { createAgentRepoStore } from "./agent-repo";
import { enqueueInbox } from "./workflow-run-kind";
import type { Principal, RepoId } from "./repo-store";
import {
  bufferingRuntime,
  type Buffering,
} from "./repo-store/buffering-runtime.test-helpers";
import { WriteNotDurableError } from "./repo-store/types";
import type { SidecarAllocationRouter } from "./ws/sidecar-contracts";
import {
  describeUnreceivedWorkflowHistory,
  readWorkflowRunRefTips,
  restoreWorkflowRunToAllocation,
} from "./workflow-run-restore";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

test("sends the Hub's main and events refs sequentially to the exact allocation", async () => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "hub-wfr-restore-"));
  try {
    const signingKey = await generateKeyPair();
    const agentRepoStore = createAgentRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: root,
      signingKey,
    });
    const agentAddress = "run_hub_restore@workflow.test";
    const repoId: RepoId = workflowRunRepoIdForAddress(agentAddress);
    const principal: Principal = { kind: "hub" };
    await agentRepoStore.repoStore.writeTree(
      principal,
      repoId,
      "refs/heads/main",
      {
        files: { "runs/run-a/grants.json": JSON.stringify({ grants: [] }) },
        message: "Persist run grants",
      },
    );
    await enqueueInbox(agentRepoStore.repoStore, principal, repoId, {
      address: agentAddress,
      messageId: "message-1",
      authenticatedSender: "sender@example.com",
      receivedAt: 1,
    });

    const sends: {
      target: { allocationId: string; generation: number };
      agentAddress: string;
      ref: string;
      commitSha: string;
      pack: Uint8Array;
    }[] = [];
    // This focused test exercises the one allocation-router method the
    // restore helper consumes; the full router contract is tested at its
    // websocket boundary in sidecar-handler.test.ts.
    const allocationRouter: Pick<
      SidecarAllocationRouter,
      "sendWorkflowRunPackToAllocation"
    > = {
      async sendWorkflowRunPackToAllocation(
        target,
        destination,
        pack,
        ref,
        commitSha,
      ) {
        sends.push({
          target,
          agentAddress: destination,
          ref,
          commitSha,
          pack,
        });
      },
    };
    const allocationTarget = { allocationId: "alloc-restore", generation: 4 };

    await restoreWorkflowRunToAllocation({
      agentRepoStore,
      allocationRouter,
      allocationTarget,
      agentAddress,
    });

    expect(sends.map((send) => send.ref)).toEqual([
      "refs/heads/main",
      "refs/heads/events",
    ]);
    for (const send of sends) {
      expect(send.target).toEqual(allocationTarget);
      expect(send.agentAddress).toBe(agentAddress);
      expect(send.pack.byteLength).toBeGreaterThan(0);
      expect(send.commitSha).toHaveLength(40);
    }
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("does not send anything for a prepared deployment with no prior run refs", async () => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "hub-wfr-empty-"));
  try {
    const agentRepoStore = createAgentRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: root,
      signingKey: await generateKeyPair(),
    });
    let sends = 0;
    const allocationRouter: Pick<
      SidecarAllocationRouter,
      "sendWorkflowRunPackToAllocation"
    > = {
      async sendWorkflowRunPackToAllocation() {
        sends += 1;
      },
    };

    await restoreWorkflowRunToAllocation({
      agentRepoStore,
      allocationRouter,
      allocationTarget: { allocationId: "alloc-new", generation: 1 },
      agentAddress: "run_new@workflow.test",
    });

    expect(sends).toBe(0);
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});

test.each([true, false])(
  "reads each restore ref's tip with durable %p",
  async (durable) => {
    const reads: unknown[] = [];
    const tips = await readWorkflowRunRefTips(
      {
        resolveRef: async (_principal, _repoId, ref, opts) => {
          reads.push([ref, opts]);
          return "a".repeat(40);
        },
      },
      "run_hub_tips@workflow.test",
      { durable },
    );
    expect(reads).toEqual([
      ["refs/heads/main", { durable }],
      ["refs/heads/events", { durable }],
    ]);
    expect(tips).toEqual({
      "refs/heads/main": "a".repeat(40),
      "refs/heads/events": "a".repeat(40),
    });
  },
);

test("restore ships a tip a write could not flush only once its own read flushes it", async () => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "hub-wfr-durable-"));
  try {
    const state: Buffering = { log: [] };
    const agentRepoStore = createAgentRepoStore({
      runtime: bufferingRuntime(state),
      dataDir: root,
      signingKey: await generateKeyPair(),
    });
    const agentAddress = "run_hub_unflushed@workflow.test";
    const repoId: RepoId = workflowRunRepoIdForAddress(agentAddress);
    const principal: Principal = { kind: "hub" };
    await agentRepoStore.repoStore.writeTree(
      principal,
      repoId,
      "refs/heads/main",
      {
        files: { "runs/run-a/grants.json": JSON.stringify({ grants: [] }) },
        message: "Persist run grants",
      },
    );
    state.failFlushAfterRef = new Error("flush failed");
    const failed = await agentRepoStore.repoStore
      .writeTree(principal, repoId, "refs/heads/main", {
        files: { "runs/run-b/grants.json": JSON.stringify({ grants: [] }) },
        message: "Unflushed write",
      })
      .then(
        () => null,
        (cause: unknown) => cause,
      );
    if (!(failed instanceof WriteNotDurableError)) {
      throw new Error(`expected WriteNotDurableError, got ${String(failed)}`);
    }

    const shipped: string[] = [];
    const allocationRouter: Pick<
      SidecarAllocationRouter,
      "sendWorkflowRunPackToAllocation"
    > = {
      async sendWorkflowRunPackToAllocation(
        _target,
        _address,
        _pack,
        ref,
        sha,
      ) {
        shipped.push(`${ref}@${sha}`);
      },
    };
    const restore = () =>
      restoreWorkflowRunToAllocation({
        agentRepoStore,
        allocationRouter,
        allocationTarget: { allocationId: "alloc-unflushed", generation: 1 },
        agentAddress,
      });

    state.failNextFlush = new Error("the read's flush failed");
    await expect(restore()).rejects.toThrow("the read's flush failed");
    expect(shipped).toEqual([]);

    await restore();
    expect(shipped).toEqual([`refs/heads/main@${failed.result.commitSha}`]);
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});

const MAIN = "refs/heads/main";
const EVENTS = "refs/heads/events";

test("equal tips leave no history unreceived", () => {
  expect(
    describeUnreceivedWorkflowHistory(
      { [MAIN]: "a", [EVENTS]: null },
      { [MAIN]: "a", [EVENTS]: null },
    ),
  ).toBeNull();
});

test("a tip the worker reports differently names both tips", () => {
  expect(
    describeUnreceivedWorkflowHistory({ [MAIN]: "a" }, { [MAIN]: "b" }),
  ).toBe(`${MAIN} is at a on the Hub and b on the worker`);
});

test("a ref the Hub has no commit on differs from the worker's commit", () => {
  expect(
    describeUnreceivedWorkflowHistory({ [MAIN]: null }, { [MAIN]: "b" }),
  ).toBe(`${MAIN} is at no commit on the Hub and b on the worker`);
});

test("a ref the worker leaves out differs from the Hub's tip", () => {
  expect(describeUnreceivedWorkflowHistory({ [MAIN]: "a" }, {})).toBe(
    `${MAIN} is at a on the Hub and no commit on the worker`,
  );
});

test("a ref only the worker reports is ignored", () => {
  expect(
    describeUnreceivedWorkflowHistory(
      { [MAIN]: "a" },
      { [MAIN]: "a", "refs/heads/other": "c" },
    ),
  ).toBeNull();
});

test("the first differing ref in the Hub's order is described", () => {
  expect(
    describeUnreceivedWorkflowHistory(
      { [MAIN]: "a", [EVENTS]: "e" },
      { [MAIN]: "b", [EVENTS]: "f" },
    ),
  ).toBe(`${MAIN} is at a on the Hub and b on the worker`);
});

test("a ref the worker leaves out differs even where the Hub has no commit", () => {
  expect(describeUnreceivedWorkflowHistory({ [MAIN]: null }, {})).toBe(
    `${MAIN} is at no commit on the Hub and no commit on the worker`,
  );
});
