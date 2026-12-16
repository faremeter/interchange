import { describe, test, expect } from "bun:test";

import type { CredentialDelivery } from "@intx/types/credential-delivery";
import type { RepoId, RepoStore } from "@intx/hub-sessions";
import { PackRejectedError } from "@intx/pack-transport";
import { RefNotDurableError } from "@intx/storage-isogit";
import { waitUntil } from "@intx/types/testing";
import type { InboundDelivery } from "@intx/types/message-id";
import { inboundDelivery } from "@intx/workflow-host/testing";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";
import {
  createNodeStorageRuntime,
  normalizeRuntime,
} from "@intx/storage-isogit/node";
import {
  createRepoDirectoryReads,
  type LocalRepoStore,
} from "@intx/hub-sessions/substrate";
import {
  createDeploymentAddressRegistry,
  createMultistepDrainRouter,
  createMultistepMailRouter,
  createMultistepSignalRouter,
  createMultistepCredentialsRouter,
  createWorkflowRunPackClient,
  createWorkflowRunPackPushingRepoStore,
  HubRefTipAdoptedError,
  PUSH_RETRY_INITIAL_DELAY_MS,
  PUSH_RETRY_MAX_DELAY_MS,
  StalePackError,
  type PushRetryScheduler,
  type WorkflowRunPackClient,
  type WorkflowRunPackPushingRepoStore,
  type WorkflowRunPackPushingRepoStoreOpts,
} from "./workflow-run-pack-client";

function isConnectionLost(error: unknown): boolean {
  return error instanceof Error && error.message === "Connection lost";
}

// A retry scheduler whose timers never fire, for the tests that do not
// exercise backoff.
const neverRetry: PushRetryScheduler = () => () => undefined;

// A retry scheduler the test drives: it records the delay of each armed
// retry, and `fire` runs the oldest one not cancelled.
function createManualRetries() {
  const pending: { callback: () => void; cancelled: boolean }[] = [];
  const delays: number[] = [];
  const schedule: PushRetryScheduler = (callback, delayMs) => {
    const entry = { callback, cancelled: false };
    pending.push(entry);
    delays.push(delayMs);
    return () => {
      entry.cancelled = true;
    };
  };
  return {
    schedule,
    delays,
    armed: () => pending.filter((entry) => !entry.cancelled).length,
    fire(): void {
      for (;;) {
        const entry = pending.shift();
        if (entry === undefined) throw new Error("no retry is armed");
        if (entry.cancelled) continue;
        entry.callback();
        return;
      }
    },
  };
}

type StoreWithRuntime = RepoStore & Pick<LocalRepoStore, "normalizedRuntime">;

// `durableTips` are the tips storage holds, where they differ from the
// visible `refTips`, as after a write whose flush failed.
function createRecordingUnderlyingRepoStore(
  refTips: Record<string, string | null> = {},
  durableTips: Record<string, string | null> = refTips,
): {
  store: StoreWithRuntime;
  preserveCalls: {
    principal: { kind: string };
    repoId: RepoId;
    ref: string;
  }[];
  packs: { principal: { kind: string }; repoId: RepoId; ref: string }[];
  packedTipCommits: { repoId: RepoId; ref: string; commitSha: string }[];
  forgottenTips: { repoId: RepoId; ref: string }[];
} {
  const preserveCalls: {
    principal: { kind: string };
    repoId: RepoId;
    ref: string;
  }[] = [];
  const packs: {
    principal: { kind: string };
    repoId: RepoId;
    ref: string;
  }[] = [];
  const packedTipCommits: {
    repoId: RepoId;
    ref: string;
    commitSha: string;
  }[] = [];
  const forgottenTips: { repoId: RepoId; ref: string }[] = [];
  const cursors = new Map<string, string | null>();
  const stub: Partial<StoreWithRuntime> = {
    normalizedRuntime: normalizeRuntime(createNodeStorageRuntime()),
    directoryReads: createRepoDirectoryReads(createNodeStorageRuntime()),
    getRepoDir(_repoId: RepoId): string {
      return "/tmp/unused";
    },
    async writeTreePreservingPrefix(principal, repoId, ref, args) {
      preserveCalls.push({ principal, repoId, ref });
      await args.merge(new Map());
      return {
        commitSha: `sha-${String(preserveCalls.length)}`,
        newlyTerminalRuns: [],
      };
    },
    async resolveRef(_principal, _repoId, ref, opts) {
      // The client's empty-delta guard compares the current ref tip against
      // the last commit it acked. Return a fixed tip distinct from the
      // `createPack` sha so the guard never short-circuits these tests: the
      // client acks `stub-pack-sha`, so a tip of `stub-tip-sha` always has
      // un-shipped work.
      const tip = (opts?.durable === true ? durableTips : refTips)[ref];
      return tip === undefined ? "stub-tip-sha" : tip;
    },
    async createPack(principal, repoId, ref) {
      packs.push({ principal, repoId, ref });
      return {
        pack: new Uint8Array([0xab, 0xcd]),
        commitSha: "stub-pack-sha",
        ref,
      };
    },
    commitPackedTip(repoId, ref, commitSha) {
      packedTipCommits.push({ repoId, ref, commitSha });
      cursors.set(`${repoId.id}/${ref}`, commitSha);
    },
    forgetPackedTip(repoId, ref) {
      forgottenTips.push({ repoId, ref });
      cursors.set(`${repoId.id}/${ref}`, null);
    },
    packedTip(repoId, ref) {
      return cursors.get(`${repoId.id}/${ref}`) ?? null;
    },
  };
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- in-test stub; the unused RepoStore methods are guarded by the Proxy below
  const store = new Proxy(stub as StoreWithRuntime, {
    get(target, prop, receiver) {
      const value = Reflect.get(target, prop, receiver);
      if (value !== undefined) return value;
      return () => {
        throw new Error(
          `stub RepoStore: ${String(prop)} not implemented for this test`,
        );
      };
    },
  });
  return { store, preserveCalls, packs, packedTipCommits, forgottenTips };
}

// Yield to the macrotask queue so the facade's coalescing loop settles a push
// that already rejected.
//
// The loop decides how a failed push waits in a `catch` chained on the
// rejection the `packClient.push` double threw. Neither that double nor
// `createRecordingUnderlyingRepoStore` performs IO, so every hop from the
// throw to the slot's wait being set, and a retry armed, is a microtask, and
// one macrotask turn drains the queue to exhaustion however deep that chain
// runs. There is nothing to await instead: the wait has no reporter, and
// `flushWorkflowRunPushes` rejects on a slot that waits rather than resolve
// when the decision lands.
//
// The chain is currently shallow enough that the catch lands before the
// awaiting test resumes, so some callers below pass without this. The
// barrier stays because that is a fact about the facade's present await
// depth, not about its contract: one added `await` on the write path would
// silently move the decision after the assertion.
function drainPushSettle(): Promise<void> {
  return new Promise<void>((resolve) => {
    setTimeout(resolve, 0);
  });
}

describe("createWorkflowRunPackClient", () => {
  test("push builds a pack under the supervisor principal, forwards it to the hub link, and commits the packed tip on the ack", async () => {
    const { store, packs, packedTipCommits } =
      createRecordingUnderlyingRepoStore();
    const sent: {
      agentAddress: string;
      repoId: RepoId;
      pack: Uint8Array;
      ref: string;
      commitSha: string;
      oldSha: string | null;
    }[] = [];
    const client = createWorkflowRunPackClient({
      substrate: store,
      hubLink: {
        async pushWorkflowRunPack(opts) {
          sent.push(opts);
        },
      },
    });

    await client.push({
      agentAddress: "agent@example.com",
      generation: 1,
      repoId: { kind: "workflow-run", id: "agent-example-com" },
      ref: "refs/heads/main",
      current: () => true,
    });

    expect(packs).toHaveLength(1);
    expect(packs[0]?.principal.kind).toBe("supervisor");
    expect(packs[0]?.repoId.kind).toBe("workflow-run");
    expect(sent).toHaveLength(1);
    expect(sent[0]?.agentAddress).toBe("agent@example.com");
    expect(sent[0]?.commitSha).toBe("stub-pack-sha");
    expect(sent[0]?.ref).toBe("refs/heads/main");
    // Nothing was acked before, so the push names no old tip.
    expect(sent[0]?.oldSha).toBeNull();
    // The ack (pushWorkflowRunPack resolving) commits the packed tip
    // for the shipped commit, so the next createPack ships incrementally.
    expect(packedTipCommits).toHaveLength(1);
    expect(packedTipCommits[0]?.repoId.id).toBe("agent-example-com");
    expect(packedTipCommits[0]?.ref).toBe("refs/heads/main");
    expect(packedTipCommits[0]?.commitSha).toBe("stub-pack-sha");
  });

  test("push syncs the ref after it builds the pack and before it sends it", async () => {
    const { store } = createRecordingUnderlyingRepoStore();
    const steps: string[] = [];
    const substrate = new Proxy(store, {
      get: (target, prop, receiver) => {
        if (prop === "createPack") {
          return async (...args: Parameters<RepoStore["createPack"]>) => {
            steps.push("pack");
            return target.createPack(...args);
          };
        }
        if (prop === "resolveRef") {
          return async (...args: Parameters<RepoStore["resolveRef"]>) => {
            steps.push(args[3]?.durable === true ? "durable read" : "read");
            return target.resolveRef(...args);
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });
    const client = createWorkflowRunPackClient({
      substrate,
      hubLink: {
        async pushWorkflowRunPack() {
          steps.push("send");
        },
      },
    });

    await client.push({
      agentAddress: "agent@example.com",
      generation: 1,
      repoId: { kind: "workflow-run", id: "agent-example-com" },
      ref: "refs/heads/main",
      current: () => true,
    });

    expect(steps).toEqual(["read", "pack", "durable read", "send"]);
  });

  test("push sends no pack built from a cursor that moved while it built", async () => {
    const { store, packedTipCommits } = createRecordingUnderlyingRepoStore();
    let sent = 0;
    const client = createWorkflowRunPackClient({
      substrate: store,
      hubLink: {
        async pushWorkflowRunPack() {
          sent += 1;
        },
      },
    });

    await expect(
      client.push({
        agentAddress: "agent@example.com",
        generation: 1,
        repoId: { kind: "workflow-run", id: "agent-example-com" },
        ref: "refs/heads/main",
        current: () => false,
      }),
    ).rejects.toBeInstanceOf(StalePackError);

    expect(sent).toBe(0);
    expect(packedTipCommits).toHaveLength(0);
  });

  test("push does not commit the packed tip when the hub link rejects the transfer", async () => {
    const { store, packedTipCommits } = createRecordingUnderlyingRepoStore();
    const client = createWorkflowRunPackClient({
      substrate: store,
      hubLink: {
        pushWorkflowRunPack: () =>
          Promise.reject(new Error("transfer cancelled: Connection lost")),
      },
    });

    await expect(
      client.push({
        agentAddress: "agent@example.com",
        generation: 1,
        repoId: { kind: "workflow-run", id: "agent-example-com" },
        ref: "refs/heads/main",
        current: () => true,
      }),
    ).rejects.toThrow(/Connection lost/);

    // A cancelled/rejected transfer never acks, so the packed tip must
    // not advance: the retry rebuild re-includes the un-acked commits.
    expect(packedTipCommits).toHaveLength(0);
  });

  test("push names the packed tip as the old tip", async () => {
    const { store } = createRecordingUnderlyingRepoStore();
    const repoId: RepoId = { kind: "workflow-run", id: "agent-example-com" };
    store.commitPackedTip(repoId, "refs/heads/main", "acked-sha");
    const oldShas: (string | null)[] = [];
    const client = createWorkflowRunPackClient({
      substrate: store,
      hubLink: {
        async pushWorkflowRunPack({ oldSha }) {
          oldShas.push(oldSha);
        },
      },
    });

    await client.push({
      agentAddress: "agent@example.com",
      generation: 1,
      repoId,
      ref: "refs/heads/main",
      current: () => true,
    });

    expect(oldShas).toEqual(["acked-sha"]);
  });

  test("push ships the full history once when the hub reports missing objects", async () => {
    const { store, packs, packedTipCommits, forgottenTips } =
      createRecordingUnderlyingRepoStore();
    store.commitPackedTip(
      { kind: "workflow-run", id: "agent-example-com" },
      "refs/heads/main",
      "acked-sha",
    );
    packedTipCommits.splice(0);
    let attempts = 0;
    const oldShas: (string | null)[] = [];
    const client = createWorkflowRunPackClient({
      substrate: store,
      hubLink: {
        pushWorkflowRunPack: ({ oldSha }) => {
          attempts += 1;
          oldShas.push(oldSha);
          return attempts === 1
            ? Promise.reject(new PackRejectedError("t1", "missing_objects"))
            : Promise.resolve();
        },
      },
    });

    await client.push({
      agentAddress: "agent@example.com",
      generation: 1,
      repoId: { kind: "workflow-run", id: "agent-example-com" },
      ref: "refs/heads/main",
      current: () => true,
    });

    // The cursor is dropped before the rebuild, so the second pack carries
    // the full history, and the ack of that pack commits the tip.
    expect(forgottenTips).toEqual([
      {
        repoId: { kind: "workflow-run", id: "agent-example-com" },
        ref: "refs/heads/main",
      },
    ]);
    expect(packs).toHaveLength(2);
    expect(packedTipCommits.map((c) => c.commitSha)).toEqual(["stub-pack-sha"]);
    // Forgetting the cursor changes what the pack holds, not what the Hub
    // holds, so the resend names the same old tip.
    expect(oldShas).toEqual(["acked-sha", "acked-sha"]);
  });

  test("push fails when the full history is also missing objects", async () => {
    const { store, packs, packedTipCommits } =
      createRecordingUnderlyingRepoStore();
    const client = createWorkflowRunPackClient({
      substrate: store,
      hubLink: {
        pushWorkflowRunPack: () =>
          Promise.reject(new PackRejectedError("t", "missing_objects")),
      },
    });

    await expect(
      client.push({
        agentAddress: "agent@example.com",
        generation: 1,
        repoId: { kind: "workflow-run", id: "agent-example-com" },
        ref: "refs/heads/main",
        current: () => true,
      }),
    ).rejects.toThrow(/reason=missing_objects/);

    expect(packs).toHaveLength(2);
    expect(packedTipCommits).toHaveLength(0);
  });

  test("push does not resend on another reject reason", async () => {
    const { store, packs, forgottenTips } =
      createRecordingUnderlyingRepoStore();
    const client = createWorkflowRunPackClient({
      substrate: store,
      hubLink: {
        pushWorkflowRunPack: () =>
          Promise.reject(new PackRejectedError("t", "corrupt")),
      },
    });

    await expect(
      client.push({
        agentAddress: "agent@example.com",
        generation: 1,
        repoId: { kind: "workflow-run", id: "agent-example-com" },
        ref: "refs/heads/main",
        current: () => true,
      }),
    ).rejects.toThrow(/reason=corrupt/);

    expect(packs).toHaveLength(1);
    expect(forgottenTips).toHaveLength(0);
  });

  // A `welcome` sets the cursor to the tip the hub holds, before this client
  // acked anything.
  test("a client ships nothing for a tip the store holds as the hub's, though it acked none", async () => {
    const { store } = createRecordingUnderlyingRepoStore({
      "refs/heads/main": "stub-pack-sha",
    });
    const repoId: RepoId = { kind: "workflow-run", id: "agent-example-com" };
    store.commitPackedTip(repoId, "refs/heads/main", "stub-pack-sha");
    let sent = 0;
    const client = createWorkflowRunPackClient({
      substrate: store,
      hubLink: {
        pushWorkflowRunPack: () => {
          sent += 1;
          return Promise.resolve();
        },
      },
    });

    await client.push({
      agentAddress: "agent@example.com",
      generation: 1,
      repoId,
      ref: "refs/heads/main",
      current: () => true,
    });
    expect(sent).toBe(0);
  });

  test("a push acknowledged after its repository was forgotten writes nothing back", async () => {
    const { store } = createRecordingUnderlyingRepoStore({
      "refs/heads/main": "stub-pack-sha",
    });
    let sent = 0;
    const pushed = Promise.withResolvers<undefined>();
    let ack = Promise.withResolvers<undefined>();
    const client = createWorkflowRunPackClient({
      substrate: store,
      hubLink: {
        pushWorkflowRunPack: async () => {
          sent += 1;
          pushed.resolve(undefined);
          await ack.promise;
        },
      },
    });
    const repoId: RepoId = { kind: "workflow-run", id: "agent-example-com" };
    const push = () =>
      client.push({
        agentAddress: "agent@example.com",
        generation: 1,
        repoId,
        ref: "refs/heads/main",
        current: () => true,
      });

    const inFlight = push();
    await pushed.promise;
    client.forget(repoId);
    ack.resolve(undefined);
    await inFlight;

    // The forgotten repository ships its tip again.
    ack = Promise.withResolvers<undefined>();
    ack.resolve(undefined);
    await push();
    expect(sent).toBe(2);
  });

  test("a refusal of the old tip that gives the Hub's tip sets the cursor to it", async () => {
    const { store } = createRecordingUnderlyingRepoStore();
    const repoId: RepoId = { kind: "workflow-run", id: "agent-example-com" };
    store.commitPackedTip(repoId, "refs/heads/main", "hub-old");
    const client = createWorkflowRunPackClient({
      substrate: store,
      hubLink: {
        pushWorkflowRunPack: () =>
          Promise.reject(
            new PackRejectedError("t", "incorrect_old_value", "hub-tip"),
          ),
      },
    });

    await expect(
      client.push({
        agentAddress: "agent@example.com",
        generation: 1,
        repoId,
        ref: "refs/heads/main",
        current: () => true,
      }),
    ).rejects.toBeInstanceOf(HubRefTipAdoptedError);
    expect(store.packedTip(repoId, "refs/heads/main")).toBe("hub-tip");
  });

  test("a refusal of the old tip that lands after its repository was forgotten moves no cursor", async () => {
    const { store, packedTipCommits, forgottenTips } =
      createRecordingUnderlyingRepoStore();
    const repoId: RepoId = { kind: "workflow-run", id: "agent-example-com" };
    const pushed = Promise.withResolvers<undefined>();
    const refuse = Promise.withResolvers<undefined>();
    const client = createWorkflowRunPackClient({
      substrate: store,
      hubLink: {
        pushWorkflowRunPack: async () => {
          pushed.resolve(undefined);
          await refuse.promise;
          throw new PackRejectedError("t", "incorrect_old_value", "hub-tip");
        },
      },
    });

    const inFlight = client.push({
      agentAddress: "agent@example.com",
      generation: 1,
      repoId,
      ref: "refs/heads/main",
      current: () => true,
    });
    await pushed.promise;
    client.forget(repoId);
    refuse.resolve(undefined);

    const rejection: unknown = await inFlight.catch((error: unknown) => error);
    expect(rejection).toBeInstanceOf(PackRejectedError);
    expect(packedTipCommits).toHaveLength(0);
    expect(forgottenTips).toHaveLength(0);
  });

  test("a refusal of the old tip that lands after the cursor moved adopts nothing", async () => {
    const { store, packedTipCommits, forgottenTips } =
      createRecordingUnderlyingRepoStore();
    let vouched = true;
    const client = createWorkflowRunPackClient({
      substrate: store,
      hubLink: {
        pushWorkflowRunPack: async () => {
          vouched = false;
          throw new PackRejectedError("t", "incorrect_old_value", "hub-tip");
        },
      },
    });

    const rejection: unknown = await client
      .push({
        agentAddress: "agent@example.com",
        generation: 1,
        repoId: { kind: "workflow-run", id: "agent-example-com" },
        ref: "refs/heads/main",
        current: () => vouched,
      })
      .catch((error: unknown) => error);

    expect(rejection).toBeInstanceOf(PackRejectedError);
    expect(packedTipCommits).toHaveLength(0);
    expect(forgottenTips).toHaveLength(0);
  });

  test("push rejects when given a non-workflow-run repoId", async () => {
    const { store } = createRecordingUnderlyingRepoStore();
    const client = createWorkflowRunPackClient({
      substrate: store,
      hubLink: {
        pushWorkflowRunPack: () => Promise.resolve(),
      },
    });
    await expect(
      client.push({
        agentAddress: "a@example.com",
        generation: 1,
        repoId: { kind: "skill", id: "a@example.com" },
        ref: "refs/heads/deploy",
        current: () => true,
      }),
    ).rejects.toThrow(/workflow-run/);
  });
});

describe("createWorkflowRunPackPushingRepoStore", () => {
  test("writeTreePreservingPrefix against a workflow-run repo fires the push hook", async () => {
    const { store, preserveCalls } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-1", {
      agentAddress: "agent-1@example.com",
      generation: 1,
    });
    const pushed: { agentAddress: string; repoId: RepoId; ref: string }[] = [];
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push(opts) {
          pushed.push(opts);
        },
      },
      registry,
    });

    const repoId: RepoId = { kind: "workflow-run", id: "dep-1" };
    const result = await facade.writeTreePreservingPrefix(
      { kind: "supervisor" },
      repoId,
      "refs/heads/main",
      {
        preservePrefix: "runs/r-1/events/",
        merge: async () => ({ "runs/r-1/events/0.json": "{}" }),
        message: "append RunStarted",
      },
    );
    await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");

    expect(result.commitSha).toBe("sha-1");
    expect(preserveCalls).toHaveLength(1);
    expect(pushed).toHaveLength(1);
    expect(pushed[0]?.agentAddress).toBe("agent-1@example.com");
    expect(pushed[0]?.repoId.id).toBe("dep-1");
    expect(pushed[0]?.ref).toBe("refs/heads/main");
  });

  test("a write whose ref lands but cannot sync still pushes it, and fails", async () => {
    const { store } = createRecordingUnderlyingRepoStore();
    const unsynced = new RefNotDurableError(
      "refs/heads/main",
      "a".repeat(40),
      new Error("sync failed"),
    );
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-1", {
      agentAddress: "agent-1@example.com",
      generation: 1,
    });
    const pushed: { repoId: RepoId; ref: string }[] = [];
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: new Proxy(store, {
        get: (target, prop, receiver) =>
          prop === "writeTreeDelta"
            ? async () => {
                throw unsynced;
              }
            : Reflect.get(target, prop, receiver),
      }),
      packClient: {
        forget: () => undefined,
        async push(opts) {
          pushed.push(opts);
        },
      },
      registry,
    });

    const repoId: RepoId = { kind: "workflow-run", id: "dep-1" };
    await expect(
      facade.writeTreeDelta({ kind: "supervisor" }, repoId, "refs/heads/main", {
        changedPathPrefixes: new Set(["runs/r-1/"]),
        message: "append RunCompleted",
        computeDelta: async () => ({ puts: {}, deletes: [] }),
      }),
    ).rejects.toBe(unsynced);
    await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");

    expect(pushed.map(({ ref }) => ref)).toEqual(["refs/heads/main"]);
  });

  test("a write that lands while a push fails waits for the retry", async () => {
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-queued", {
      agentAddress: "agent-queued@example.com",
      generation: 1,
    });
    let failFirst: (error: Error) => void = () => undefined;
    let markFirstPush: () => void = () => undefined;
    const firstPush = new Promise<void>((resolve) => {
      markFirstPush = resolve;
    });
    let pushCount = 0;
    const retries = createManualRetries();
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: retries.schedule,
      underlying: store,
      packClient: {
        forget: () => undefined,
        push() {
          pushCount += 1;
          if (pushCount > 1) return Promise.resolve();
          markFirstPush();
          return new Promise<void>((_, reject) => {
            failFirst = reject;
          });
        },
      },
      registry,
    });
    const repoId: RepoId = { kind: "workflow-run", id: "dep-queued" };
    const write = (message: string) =>
      facade.writeTreePreservingPrefix(
        { kind: "supervisor" },
        repoId,
        "refs/heads/main",
        {
          preservePrefix: "runs/r/events/",
          merge: async () => ({ "runs/r/events/0.json": "{}" }),
          message,
        },
      );
    await write("first");
    await firstPush;
    await write("second");

    failFirst(new Error("first push failed"));
    await drainPushSettle();
    // The second write's commits ride the retry rather than a push of their
    // own, so a burst of writes cannot repeat a failure once per write.
    expect(pushCount).toBe(1);
    expect(retries.armed()).toBe(1);

    retries.fire();
    // The retry carries every commit since the last acknowledged one, the
    // failed push's included, so it settles the slot.
    await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
    expect(pushCount).toBe(2);
  });

  test("a failed push stays due after its error is taken and ships once the address is routed again", async () => {
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-failed", {
      agentAddress: "agent-failed@example.com",
      generation: 1,
    });
    const failure = new Error("pack build failed");
    let pushCount = 0;
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        push() {
          pushCount += 1;
          return pushCount === 1 ? Promise.reject(failure) : Promise.resolve();
        },
      },
      registry,
    });
    const repoId: RepoId = { kind: "workflow-run", id: "dep-failed" };
    await facade.writeTreePreservingPrefix(
      { kind: "supervisor" },
      repoId,
      "refs/heads/main",
      {
        preservePrefix: "runs/r/events/",
        merge: async () => ({ "runs/r/events/0.json": "{}" }),
        message: "append",
      },
    );
    await expect(
      facade.flushWorkflowRunPushes(repoId, "refs/heads/main"),
    ).rejects.toBe(failure);

    facade.notifyAddressRoutable("agent-failed@example.com");
    await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");

    expect(pushCount).toBe(2);
  });

  test("writeTreePreservingPrefix returns before the pack push finishes", async () => {
    // The facade is required to return from writeTreePreservingPrefix
    // as soon as the local commit lands; the pack push runs
    // asynchronously. This is the throughput-critical behaviour the
    // fifo-mail load test depends on -- without it, every
    // supervisor write pays a full hub-ack round-trip in series and
    // the dispatch loop's per-mail wall-clock balloons to ~15-25s/mail
    // under sustained pressure.
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-pipeline", {
      agentAddress: "agent-pipeline@example.com",
      generation: 1,
    });
    let resolvePush: () => void = () => {
      throw new Error("test: gate resolver was not captured before use");
    };
    const gate = new Promise<void>((resolve) => {
      resolvePush = resolve;
    });
    const pushOrder: string[] = [];
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push() {
          pushOrder.push("enter");
          await gate;
          pushOrder.push("exit");
        },
      },
      registry,
    });

    const repoId: RepoId = { kind: "workflow-run", id: "dep-pipeline" };
    await facade.writeTreePreservingPrefix(
      { kind: "supervisor" },
      repoId,
      "refs/heads/main",
      {
        preservePrefix: "runs/r-1/events/",
        merge: async () => ({ "runs/r-1/events/0.json": "{}" }),
        message: "first",
      },
    );
    // Wait for the push's `enter` log to land. With a serialised wrap the
    // write would not resolve until `exit`; pipelining is the property under
    // test, so we assert the write returned while the push is still parked
    // inside packClient.push. `exit` cannot race the assertion: the push is
    // parked on `gate`, which nothing resolves until the line below.
    await waitUntil(() => pushOrder.length >= 1);
    expect(pushOrder).toEqual(["enter"]);
    resolvePush();
    await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
    expect(pushOrder).toEqual(["enter", "exit"]);
  });

  test("a burst of writes against the same (repoId, ref) coalesces into at most 2 pushes", async () => {
    // The coalescing invariant: while a push is in flight, follow-on
    // writes mark the slot as dirty rather than enqueueing a new
    // push. After the in-flight push exits, the loop runs one more
    // push that captures whichever commits arrived during the
    // window. This collapses N hub-ack round-trips into 2 for a
    // burst of N back-to-back writes, which is the load-bearing
    // throughput win for the fifo-mail load test.
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-burst", {
      agentAddress: "agent-burst@example.com",
      generation: 1,
    });
    let resolveFirst: () => void = () => {
      throw new Error("test: first gate not captured");
    };
    const firstGate = new Promise<void>((resolve) => {
      resolveFirst = resolve;
    });
    let pushCount = 0;
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push() {
          const idx = pushCount;
          pushCount += 1;
          if (idx === 0) await firstGate;
        },
      },
      registry,
    });

    const repoId: RepoId = { kind: "workflow-run", id: "dep-burst" };
    // Five back-to-back writes. The first triggers a push; the next
    // four land while the first push is in flight and all flip the
    // slot's `dirty` flag, but only one coalesced follow-up push
    // runs after the first exits.
    for (let i = 0; i < 5; i += 1) {
      await facade.writeTreePreservingPrefix(
        { kind: "supervisor" },
        repoId,
        "refs/heads/main",
        {
          preservePrefix: "runs/r-1/events/",
          merge: async () => ({
            [`runs/r-1/events/${String(i)}.json`]: "{}",
          }),
          message: `write-${String(i)}`,
        },
      );
    }
    expect(pushCount).toBe(1);
    resolveFirst();
    await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
    // First push covered write 0 (the only commit landed when it
    // started); the four follow-up writes coalesced into ONE
    // additional push regardless of count.
    expect(pushCount).toBe(2);
  });

  test("a push the Hub refuses does not fail the next write and is held", async () => {
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-fail", {
      agentAddress: "agent-fail@example.com",
      generation: 1,
    });
    let pushCount = 0;
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push() {
          pushCount += 1;
          throw new PackRejectedError("t", "corrupt");
        },
      },
      registry,
    });
    const repoId: RepoId = { kind: "workflow-run", id: "dep-fail" };
    await facade.writeTreePreservingPrefix(
      { kind: "supervisor" },
      repoId,
      "refs/heads/main",
      {
        preservePrefix: "runs/r/events/",
        merge: async () => ({ "runs/r/events/0.json": "{}" }),
        message: "first",
      },
    );
    await drainPushSettle();
    await facade.writeTreePreservingPrefix(
      { kind: "supervisor" },
      repoId,
      "refs/heads/main",
      {
        preservePrefix: "runs/r/events/",
        merge: async () => ({ "runs/r/events/1.json": "{}" }),
        message: "second",
      },
    );
    await drainPushSettle();
    // A refused push holds, so the later write sends nothing until a
    // `welcome` re-drives the slot.
    expect(pushCount).toBe(1);
  });

  function forgettableFacade(
    push: WorkflowRunPackClient["push"],
  ): WorkflowRunPackPushingRepoStore {
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-forgotten", {
      agentAddress: "agent-forgotten@example.com",
      generation: 1,
    });
    return createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        push,
      },
      registry,
    });
  }

  const forgettableRepoId: RepoId = {
    kind: "workflow-run",
    id: "dep-forgotten",
  };

  function writeEvent(
    facade: WorkflowRunPackPushingRepoStore,
    message: string,
  ): Promise<unknown> {
    return facade.writeTreePreservingPrefix(
      { kind: "supervisor" },
      forgettableRepoId,
      "refs/heads/main",
      {
        preservePrefix: "runs/r/events/",
        merge: async () => ({ [`runs/r/events/${message}.json`]: "{}" }),
        message,
      },
    );
  }

  test("a forgotten deployment starts no further push after the one in flight", async () => {
    const pushes: PromiseWithResolvers<boolean>[] = [];
    const facade = forgettableFacade(async () => {
      const push = Promise.withResolvers<boolean>();
      pushes.push(push);
      if (!(await push.promise)) {
        throw new Error("pack rejected by receiver (reason=path_violation)");
      }
    });
    await writeEvent(facade, "first");
    await waitUntil(() => pushes.length === 1);
    await writeEvent(facade, "second");

    facade.forgetDeployment("dep-forgotten", "agent-forgotten@example.com");
    pushes[0]?.resolve(false);
    await drainPushSettle();

    expect(pushes).toHaveLength(1);
  });

  test("a push names the generation of the incarnation whose commits it ships", async () => {
    const generations: number[] = [];
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-forgotten", {
      agentAddress: "agent-forgotten@example.com",
      generation: 3,
    });
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        push: async ({ generation }) => {
          generations.push(generation);
        },
      },
      registry,
    });
    await writeEvent(facade, "first");
    await facade.flushWorkflowRunPushes(forgettableRepoId, "refs/heads/main");

    expect(generations).toEqual([3]);
  });

  test("flushWorkflowRunPushes resolves immediately when no pushes are pending", async () => {
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        push: () => Promise.resolve(),
      },
      registry,
    });
    await facade.flushWorkflowRunPushes(
      { kind: "workflow-run", id: "never-touched" },
      "refs/heads/main",
    );
  });

  test("writeTreePreservingPrefix against a non-workflow-run repo bypasses the push hook", async () => {
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    const pushed: { agentAddress: string; repoId: RepoId; ref: string }[] = [];
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push(opts) {
          pushed.push(opts);
        },
      },
      registry,
    });

    await facade.writeTreePreservingPrefix(
      { kind: "hub" },
      { kind: "skill", id: "a-1" },
      "refs/heads/deploy",
      {
        preservePrefix: "deploy/",
        merge: async () => ({ "deploy/prompt.md": "hi" }),
        message: "deploy",
      },
    );

    expect(pushed).toEqual([]);
  });

  test("workflow-run write surfaces a structured error when no run address is registered", async () => {
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        push: () => Promise.resolve(),
      },
      registry,
    });

    await expect(
      facade.writeTreePreservingPrefix(
        { kind: "supervisor" },
        { kind: "workflow-run", id: "missing-dep" },
        "refs/heads/main",
        {
          preservePrefix: "runs/r/events/",
          merge: async () => ({}),
          message: "append",
        },
      ),
    ).rejects.toThrow(/no run address registered/);
  });

  test("markAddressUnroutable holds a push until notifyAddressRoutable resumes it", async () => {
    // The reconnect ordering contract. A connection opening or closing blocks
    // the address: a write that lands while blocked schedules no wire push,
    // because a push shipped before the Hub's `welcome` routes the address is
    // dropped by the hub as "unrouted". The `welcome` lifts the block, and the
    // held push ships after the hub has routed the address again.
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-blocked", {
      agentAddress: "agent-blocked@example.com",
      generation: 1,
    });
    let pushCount = 0;
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push() {
          pushCount += 1;
        },
      },
      registry,
    });
    const repoId: RepoId = { kind: "workflow-run", id: "dep-blocked" };

    facade.markAddressUnroutable("agent-blocked@example.com");
    await facade.writeTreePreservingPrefix(
      { kind: "supervisor" },
      repoId,
      "refs/heads/main",
      {
        preservePrefix: "runs/r/events/",
        merge: async () => ({ "runs/r/events/0.json": "{}" }),
        message: "append while blocked",
      },
    );
    // Yield: a wire push would have run by now if the block were not held.
    await new Promise((r) => setTimeout(r, 0));
    expect(pushCount).toBe(0);

    facade.notifyAddressRoutable("agent-blocked@example.com");
    await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
    expect(pushCount).toBe(1);
  });

  test("notifyAddressRoutable re-drives a push a disconnect cancelled with no fresh write", async () => {
    // The liveness contract a synchronous single-step run depends on. The
    // first push rejects "Connection lost" (the disconnect cancelled the
    // in-flight transfer) and stays due. There is no later local write to
    // re-arm the coalescing loop, so without the routable-again re-drive the
    // run would strand forever. notifyAddressRoutable re-ships the un-acked
    // commits once a `welcome` routes the address again.
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-cancelled", {
      agentAddress: "agent-cancelled@example.com",
      generation: 1,
    });
    let pushCount = 0;
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push() {
          pushCount += 1;
          if (pushCount === 1) {
            throw new Error("Connection lost");
          }
        },
      },
      registry,
    });
    const repoId: RepoId = { kind: "workflow-run", id: "dep-cancelled" };

    await facade.writeTreePreservingPrefix(
      { kind: "supervisor" },
      repoId,
      "refs/heads/main",
      {
        preservePrefix: "runs/r/events/",
        merge: async () => ({ "runs/r/events/0.json": "{}" }),
        message: "single batch",
      },
    );
    // Let the first push settle without a second write to re-arm the loop.
    await drainPushSettle();
    expect(pushCount).toBe(1);

    facade.notifyAddressRoutable("agent-cancelled@example.com");
    await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
    // The re-drive re-shipped the un-acked commits, and flush resolves
    // cleanly.
    expect(pushCount).toBe(2);
  });

  test("a first push the Hub refuses is not resent until notifyAddressRoutable re-drives it", async () => {
    // The sender does not resend a refused push on its own. The slot holds,
    // and the next `welcome` that routes the address ships the un-acked
    // commits again.
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-rejected", {
      agentAddress: "agent-rejected@example.com",
      generation: 1,
    });
    let pushCount = 0;
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push() {
          pushCount += 1;
          if (pushCount === 1) {
            throw new PackRejectedError("t", "corrupt");
          }
        },
      },
      registry,
    });
    const repoId: RepoId = { kind: "workflow-run", id: "dep-rejected" };

    await facade.writeTreePreservingPrefix(
      { kind: "supervisor" },
      repoId,
      "refs/heads/main",
      {
        preservePrefix: "runs/r/events/",
        merge: async () => ({ "runs/r/events/0.json": "{}" }),
        message: "single batch",
      },
    );
    await drainPushSettle();
    expect(pushCount).toBe(1);

    facade.notifyAddressRoutable("agent-rejected@example.com");
    await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
    expect(pushCount).toBe(2);
  });

  test("flush fails rather than report a push no connection carried as drained", async () => {
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-undrained", {
      agentAddress: "agent-undrained@example.com",
      generation: 1,
    });
    const connectionDrops = Promise.withResolvers<boolean>();
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push() {
          await connectionDrops.promise;
          throw new Error("Connection lost");
        },
      },
      registry,
    });
    const repoId: RepoId = { kind: "workflow-run", id: "dep-undrained" };
    await facade.writeTreePreservingPrefix(
      { kind: "supervisor" },
      repoId,
      "refs/heads/main",
      {
        preservePrefix: "runs/r/events/",
        merge: async () => ({ "runs/r/events/0.json": "{}" }),
        message: "undrained",
      },
    );

    const flushed = facade
      .flushWorkflowRunPushes(repoId, "refs/heads/main")
      .then(
        () => "drained",
        (error: unknown) => error,
      );
    connectionDrops.resolve(true);

    expect(await flushed).toMatchObject({
      message: expect.stringContaining("did not drain"),
    });
  });

  test("flush fails at once for a push held while the Hub does not route the address", async () => {
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-held", {
      agentAddress: "agent-held@example.com",
      generation: 1,
    });
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push() {
          throw new Error("a held push must not ship");
        },
      },
      registry,
    });
    const repoId: RepoId = { kind: "workflow-run", id: "dep-held" };
    facade.markAddressUnroutable("agent-held@example.com");
    await facade.writeTreePreservingPrefix(
      { kind: "supervisor" },
      repoId,
      "refs/heads/main",
      {
        preservePrefix: "runs/r/events/",
        merge: async () => ({ "runs/r/events/0.json": "{}" }),
        message: "held",
      },
    );

    await expect(
      facade.flushWorkflowRunPushes(repoId, "refs/heads/main"),
    ).rejects.toThrow(
      "did not drain: a push of agent-held@example.com is still due while the Hub does not route it on a connection",
    );
  });

  test("flush names the teardown when the deployment is forgotten with a push still due", async () => {
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-forgotten", {
      agentAddress: "agent-forgotten@example.com",
      generation: 1,
    });
    const firstPush = Promise.withResolvers<undefined>();
    let pushCount = 0;
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push() {
          pushCount += 1;
          if (pushCount === 1) await firstPush.promise;
        },
      },
      registry,
    });
    const repoId: RepoId = { kind: "workflow-run", id: "dep-forgotten" };
    const write = (message: string) =>
      facade.writeTreePreservingPrefix(
        { kind: "supervisor" },
        repoId,
        "refs/heads/main",
        {
          preservePrefix: "runs/r/events/",
          merge: async () => ({ "runs/r/events/0.json": message }),
          message,
        },
      );
    await write("first");
    await write("second");
    const flushed = facade
      .flushWorkflowRunPushes(repoId, "refs/heads/main")
      .then(
        () => "drained",
        (error: unknown) => error,
      );

    facade.forgetDeployment("dep-forgotten", "agent-forgotten@example.com");
    firstPush.resolve(undefined);

    expect(await flushed).toMatchObject({
      message: expect.stringContaining(
        "agent-forgotten@example.com generation 1 was undeployed first",
      ),
    });
    expect(pushCount).toBe(1);
  });

  test("a push no connection could carry does not fail the deployment's next write", async () => {
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-unwelcomed", {
      agentAddress: "agent-unwelcomed@example.com",
      generation: 1,
    });
    let pushCount = 0;
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push() {
          pushCount += 1;
          if (pushCount === 1) {
            throw new Error("Connection lost");
          }
        },
      },
      registry,
    });
    const repoId: RepoId = { kind: "workflow-run", id: "dep-unwelcomed" };
    const write = (message: string) =>
      facade.writeTreePreservingPrefix(
        { kind: "supervisor" },
        repoId,
        "refs/heads/main",
        {
          preservePrefix: "runs/r/events/",
          merge: async () => ({ "runs/r/events/0.json": "{}" }),
          message,
        },
      );

    await write("first");
    await drainPushSettle();
    expect(pushCount).toBe(1);

    // The failed push is the link's, not the deployment's: the next write
    // goes through, and the push it re-arms ships what the first did not.
    await write("second");
    await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
    expect(pushCount).toBe(2);
  });

  test("reportWorkflowRunRefTips reports every ref's tip storage holds and pushes the refs that exist", async () => {
    const { store } = createRecordingUnderlyingRepoStore(
      { "refs/heads/main": "unflushed-tip", "refs/heads/events": null },
      { "refs/heads/main": "main-tip", "refs/heads/events": null },
    );
    const pushed: {
      agentAddress: string;
      generation: number;
      repoId: RepoId;
      ref: string;
    }[] = [];
    // No registered deployment: a stop after a sidecar restart still ships
    // the history it finds on disk.
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push(opts) {
          const { current: _current, ...pushedOpts } = opts;
          pushed.push(pushedOpts);
        },
      },
      registry: createDeploymentAddressRegistry(),
    });
    const agentAddress = "run_reported@example.com";
    const repoId: RepoId = workflowRunRepoIdForAddress(agentAddress);

    expect(
      await facade.reportWorkflowRunRefTips({ agentAddress, generation: 1 }),
    ).toEqual({
      "refs/heads/main": "main-tip",
      "refs/heads/events": null,
    });
    await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
    expect(pushed).toEqual([
      { agentAddress, generation: 1, repoId, ref: "refs/heads/main" },
    ]);
  });

  describe("a deployment forgotten while its tips are read", () => {
    const agentAddress = "run_forgotten_read@example.com";
    const repoId: RepoId = workflowRunRepoIdForAddress(agentAddress);

    // A store whose durable read of each ref in `held` waits for its own
    // release, so a test can forget the deployment during that read.
    function setUp(held: readonly string[]) {
      const { store } = createRecordingUnderlyingRepoStore(
        { "refs/heads/main": "main-tip", "refs/heads/events": "events-tip" },
        { "refs/heads/main": "main-tip", "refs/heads/events": "events-tip" },
      );
      const reading = new Map(
        held.map((ref) => [ref, Promise.withResolvers<undefined>()]),
      );
      const released = new Map(
        held.map((ref) => [ref, Promise.withResolvers<undefined>()]),
      );
      const pushed: { generation: number; ref: string }[] = [];
      const registry = createDeploymentAddressRegistry();
      const facade = createWorkflowRunPackPushingRepoStore({
        isConnectionLost,
        scheduleRetry: neverRetry,
        underlying: new Proxy(store, {
          get: (target, prop, receiver) =>
            prop === "resolveRef"
              ? async (...args: Parameters<typeof store.resolveRef>) => {
                  const ref = args[2];
                  reading.get(ref)?.resolve(undefined);
                  await released.get(ref)?.promise;
                  return store.resolveRef(...args);
                }
              : Reflect.get(target, prop, receiver),
        }),
        packClient: {
          forget: () => undefined,
          async push({ generation, ref }) {
            pushed.push({ generation, ref });
          },
        },
        registry,
      });
      const reads = (ref: string) => {
        const read = reading.get(ref);
        if (read === undefined) throw new Error(`${ref} is not held`);
        return read.promise;
      };
      const release = (ref: string) => released.get(ref)?.resolve(undefined);
      return { facade, registry, pushed, reads, release };
    }

    test("schedules no push and still returns the tips", async () => {
      const { facade, pushed, reads, release } = setUp(["refs/heads/main"]);
      const report = facade.reportWorkflowRunRefTips({
        agentAddress,
        generation: 1,
      });
      await reads("refs/heads/main");
      facade.forgetDeployment(repoId.id, agentAddress);
      release("refs/heads/main");

      expect(await report).toEqual({
        "refs/heads/main": "main-tip",
        "refs/heads/events": "events-tip",
      });
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/events");
      expect(pushed).toEqual([]);
    });

    test("stops after the ref it read before the forget", async () => {
      const { facade, pushed, reads, release } = setUp(["refs/heads/events"]);
      const report = facade.reportWorkflowRunRefTips({
        agentAddress,
        generation: 1,
      });
      await reads("refs/heads/events");
      facade.forgetDeployment(repoId.id, agentAddress);
      release("refs/heads/events");
      await report;

      await facade.flushWorkflowRunPushes(repoId, "refs/heads/events");
      expect(pushed).toEqual([{ generation: 1, ref: "refs/heads/main" }]);
    });

    test("leaves the next copy at the address its own generation", async () => {
      const { facade, registry, pushed, reads, release } = setUp([
        "refs/heads/main",
      ]);
      const report = facade.reportWorkflowRunRefTips({
        agentAddress,
        generation: 1,
      });
      await reads("refs/heads/main");
      facade.forgetDeployment(repoId.id, agentAddress);
      release("refs/heads/main");
      await report;

      registry.record(repoId.id, { agentAddress, generation: 2 });
      await facade.writeTreePreservingPrefix(
        { kind: "supervisor" },
        repoId,
        "refs/heads/main",
        {
          preservePrefix: "runs/r-1/events/",
          merge: async () => ({ "runs/r-1/events/0.json": "{}" }),
          message: "append RunStarted",
        },
      );
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
      expect(pushed).toEqual([{ generation: 2, ref: "refs/heads/main" }]);
    });

    test("two reports at once both schedule their pushes", async () => {
      const { facade, pushed, reads, release } = setUp(["refs/heads/main"]);
      const first = facade.reportWorkflowRunRefTips({
        agentAddress,
        generation: 1,
      });
      await reads("refs/heads/main");
      const second = facade.reportWorkflowRunRefTips({
        agentAddress,
        generation: 1,
      });
      release("refs/heads/main");
      await Promise.all([first, second]);

      await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/events");
      expect(new Set(pushed.map(({ ref }) => ref))).toEqual(
        new Set(["refs/heads/main", "refs/heads/events"]),
      );
    });

    test("a report that ends after a forget leaves a newer report its pushes", async () => {
      const { facade, pushed, reads, release } = setUp(["refs/heads/main"]);
      const old = facade.reportWorkflowRunRefTips({
        agentAddress,
        generation: 1,
      });
      await reads("refs/heads/main");
      facade.forgetDeployment(repoId.id, agentAddress);
      const fresh = facade.reportWorkflowRunRefTips({
        agentAddress,
        generation: 1,
      });
      release("refs/heads/main");
      await Promise.all([old, fresh]);

      await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/events");
      expect(new Set(pushed.map(({ ref }) => ref))).toEqual(
        new Set(["refs/heads/main", "refs/heads/events"]),
      );
    });

    test("a report blocked by an unroutable address keeps the overlapping report's pushes", async () => {
      const { facade, pushed, reads, release } = setUp(["refs/heads/main"]);
      const first = facade.reportWorkflowRunRefTips({
        agentAddress,
        generation: 1,
      });
      await reads("refs/heads/main");
      facade.markAddressUnroutable(agentAddress);
      const second = facade.reportWorkflowRunRefTips({
        agentAddress,
        generation: 1,
      });
      release("refs/heads/main");
      await Promise.all([first, second]);

      facade.notifyAddressRoutable(agentAddress);
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/events");
      expect(new Set(pushed.map(({ ref }) => ref))).toEqual(
        new Set(["refs/heads/main", "refs/heads/events"]),
      );
    });
  });

  test("notifyAddressRoutable is a no-op for a slot with nothing un-shipped", async () => {
    // A clean, already-acked slot (no dirty work) has nothing to re-ship.
    // This pins the facade's re-drive gating: a routable-again notification
    // for such a slot does not re-drive, so it does not call push again. Only
    // slots with pending work, a failed push's included, re-drive.
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-clean", {
      agentAddress: "agent-clean@example.com",
      generation: 1,
    });
    let pushCount = 0;
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push() {
          pushCount += 1;
        },
      },
      registry,
    });
    const repoId: RepoId = { kind: "workflow-run", id: "dep-clean" };

    await facade.writeTreePreservingPrefix(
      { kind: "supervisor" },
      repoId,
      "refs/heads/main",
      {
        preservePrefix: "runs/r/events/",
        merge: async () => ({ "runs/r/events/0.json": "{}" }),
        message: "append",
      },
    );
    await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
    expect(pushCount).toBe(1);

    facade.notifyAddressRoutable("agent-clean@example.com");
    await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
    expect(pushCount).toBe(1);
  });

  describe("the Hub's tips a welcome reports", () => {
    const agentAddress = "run_restored@example.com";
    const repoId: RepoId = workflowRunRepoIdForAddress(agentAddress);

    // The sidecar's `main` is at `local-v3`, which the Hub acked before the
    // link dropped.
    function setUp(
      packClientOver: (
        store: RepoStore,
      ) => WorkflowRunPackPushingRepoStoreOpts["packClient"],
    ) {
      const { store } = createRecordingUnderlyingRepoStore({
        "refs/heads/main": "local-v3",
        "refs/heads/events": null,
      });
      store.commitPackedTip(repoId, "refs/heads/main", "local-v3");
      const registry = createDeploymentAddressRegistry();
      registry.record(repoId.id, { agentAddress, generation: 1 });
      const facade = createWorkflowRunPackPushingRepoStore({
        isConnectionLost,
        scheduleRetry: neverRetry,
        underlying: store,
        packClient: packClientOver(store),
        registry,
      });
      return { store, facade };
    }

    // The Hub was restored from a backup taken at `hub-v1` while the link was
    // down, and the run is waiting, so it writes nothing that would push.
    test("a Hub behind the sidecar gets the rest from where it stands, though the run writes nothing", async () => {
      const pushedFrom: { ref: string; cursor: string | null }[] = [];
      const { facade } = setUp((store) => ({
        forget: () => undefined,
        async push({ ref }) {
          pushedFrom.push({ ref, cursor: store.packedTip(repoId, ref) });
        },
      }));

      facade.markAddressUnroutable(agentAddress);
      facade.adoptHubRefTips(agentAddress, {
        "refs/heads/main": "hub-v1",
        "refs/heads/events": null,
      });
      facade.notifyAddressRoutable(agentAddress);
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/events");

      expect(pushedFrom).toEqual([
        { ref: "refs/heads/main", cursor: "hub-v1" },
        { ref: "refs/heads/events", cursor: null },
      ]);
    });

    test("a branch whose tip the Hub holds, or that does not exist here, ships nothing", async () => {
      let sent = 0;
      const { facade } = setUp((store) =>
        createWorkflowRunPackClient({
          substrate: store,
          hubLink: {
            async pushWorkflowRunPack() {
              sent += 1;
            },
          },
        }),
      );

      facade.markAddressUnroutable(agentAddress);
      facade.adoptHubRefTips(agentAddress, {
        "refs/heads/main": "local-v3",
        "refs/heads/events": null,
      });
      facade.notifyAddressRoutable(agentAddress);
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/events");

      expect(sent).toBe(0);
    });

    // The link dropped and came back while the push built its pack from the
    // cursor it had then, here none, which would carry the whole history.
    test("a pack built across a reconnect is built again from the tips the welcome reports", async () => {
      const firstBuildStarted = Promise.withResolvers<undefined>();
      const firstBuild = Promise.withResolvers<undefined>();
      const builtFrom: (string | null)[] = [];
      const sentFrom: (string | null)[] = [];
      const { store, facade } = setUp((store) => {
        const substrate = new Proxy(store, {
          get: (target, prop, receiver) => {
            if (prop !== "createPack")
              return Reflect.get(target, prop, receiver);
            return async (...args: Parameters<RepoStore["createPack"]>) => {
              const cursor = target.packedTip(repoId, "refs/heads/main");
              builtFrom.push(cursor);
              if (builtFrom.length === 1) {
                firstBuildStarted.resolve(undefined);
                await firstBuild.promise;
              }
              const built = await target.createPack(...args);
              return { ...built, commitSha: `from-${String(cursor)}` };
            };
          },
        });
        return createWorkflowRunPackClient({
          substrate,
          hubLink: {
            async pushWorkflowRunPack({ commitSha }) {
              sentFrom.push(commitSha === "from-null" ? null : commitSha);
            },
          },
        });
      });
      store.forgetPackedTip(repoId, "refs/heads/main");

      await facade.reportWorkflowRunRefTips({ agentAddress, generation: 1 });
      await firstBuildStarted.promise;
      facade.markAddressUnroutable(agentAddress);
      facade.adoptHubRefTips(agentAddress, {
        "refs/heads/main": "hub-v1",
        "refs/heads/events": null,
      });
      facade.notifyAddressRoutable(agentAddress);
      firstBuild.resolve(undefined);
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");

      expect(builtFrom).toEqual([null, "hub-v1"]);
      expect(sentFrom).toEqual(["from-hub-v1"]);
    });

    // A sidecar drops a deployment once the Hub has removed it, so a pack
    // built before the drop has nowhere to go.
    test("a push whose deployment is forgotten while it builds sends nothing", async () => {
      const buildStarted = Promise.withResolvers<undefined>();
      const build = Promise.withResolvers<undefined>();
      const sent: string[] = [];
      const pushes: Promise<void>[] = [];
      const { store, facade } = setUp((store) => {
        const substrate = new Proxy(store, {
          get: (target, prop, receiver) => {
            if (prop !== "createPack")
              return Reflect.get(target, prop, receiver);
            return async (...args: Parameters<RepoStore["createPack"]>) => {
              buildStarted.resolve(undefined);
              await build.promise;
              return target.createPack(...args);
            };
          },
        });
        const client = createWorkflowRunPackClient({
          substrate,
          hubLink: {
            async pushWorkflowRunPack({ commitSha }) {
              sent.push(commitSha);
            },
          },
        });
        return {
          ...client,
          push: (opts) => {
            const pushed = client.push(opts);
            pushes.push(pushed);
            return pushed;
          },
        };
      });
      store.forgetPackedTip(repoId, "refs/heads/main");

      await facade.reportWorkflowRunRefTips({ agentAddress, generation: 1 });
      await buildStarted.promise;
      facade.forgetDeployment(repoId.id, agentAddress);
      build.resolve(undefined);
      const settled = await Promise.allSettled(pushes);

      expect(sent).toEqual([]);
      expect(settled).toEqual([
        { status: "rejected", reason: expect.any(StalePackError) },
      ]);
    });

    test("tips the Hub could not read send each branch whole at once", async () => {
      const pushedFrom: { ref: string; cursor: string | null }[] = [];
      const { facade } = setUp((store) => ({
        forget: () => undefined,
        async push({ ref }) {
          pushedFrom.push({ ref, cursor: store.packedTip(repoId, ref) });
        },
      }));

      facade.markAddressUnroutable(agentAddress);
      facade.adoptHubRefTips(agentAddress, {});
      facade.notifyAddressRoutable(agentAddress);
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/events");

      expect(pushedFrom).toEqual([
        { ref: "refs/heads/main", cursor: null },
        { ref: "refs/heads/events", cursor: null },
      ]);
    });

    // The deployment stopped while the link was down, or at boot, so no
    // cursor is known until a welcome gives the Hub's tips. The sidecar
    // reports the stop again after that welcome.
    test("a stop report pushes only from the tips a welcome gives", async () => {
      const pushedFrom: { ref: string; cursor: string | null }[] = [];
      const { facade } = setUp((store) => ({
        forget: () => undefined,
        async push({ ref }) {
          pushedFrom.push({ ref, cursor: store.packedTip(repoId, ref) });
        },
      }));

      facade.markAddressUnroutable(agentAddress);
      expect(
        await facade.reportWorkflowRunRefTips({ agentAddress, generation: 1 }),
      ).toEqual({ "refs/heads/main": "local-v3", "refs/heads/events": null });
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
      expect(pushedFrom).toEqual([]);

      facade.adoptHubRefTips(agentAddress, {
        "refs/heads/main": "hub-v1",
        "refs/heads/events": null,
      });
      await facade.reportWorkflowRunRefTips({ agentAddress, generation: 1 });
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");

      expect(pushedFrom).toEqual([
        { ref: "refs/heads/main", cursor: "hub-v1" },
      ]);
    });

    // The welcome gives no tips for a copy the Hub cleans up or undeploys as
    // stale, and the Hub refuses its packs.
    test("a stop report without the Hub's tips keeps a held push blocked", async () => {
      let pushes = 0;
      const { facade } = setUp(() => ({
        forget: () => undefined,
        async push() {
          pushes += 1;
        },
      }));

      facade.markAddressUnroutable(agentAddress);
      await facade.writeTreePreservingPrefix(
        { kind: "supervisor" },
        repoId,
        "refs/heads/main",
        {
          preservePrefix: "runs/r-1/events/",
          merge: async () => ({ "runs/r-1/events/0.json": "{}" }),
          message: "event",
        },
      );
      await facade.reportWorkflowRunRefTips({ agentAddress, generation: 1 });

      await expect(
        facade.flushWorkflowRunPushes(repoId, "refs/heads/main"),
      ).rejects.toThrow(`a push of ${agentAddress} is still due`);
      expect(pushes).toBe(0);
    });

    // A Hub that predates the tips in `welcome` says nothing about where its
    // history stands.
    test("without the Hub's tips, nothing ships until a push is due, and that push carries the whole history", async () => {
      const pushedFrom: (string | null)[] = [];
      const { facade } = setUp((store) => ({
        forget: () => undefined,
        async push({ ref }) {
          pushedFrom.push(store.packedTip(repoId, ref));
        },
      }));

      facade.markAddressUnroutable(agentAddress);
      facade.notifyAddressRoutable(agentAddress);
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");
      expect(pushedFrom).toEqual([]);

      await facade.writeTreePreservingPrefix(
        { kind: "supervisor" },
        repoId,
        "refs/heads/main",
        {
          preservePrefix: "runs/r-1/events/",
          merge: async () => ({ "runs/r-1/events/0.json": "{}" }),
          message: "event",
        },
      );
      await facade.flushWorkflowRunPushes(repoId, "refs/heads/main");

      expect(pushedFrom).toEqual([null]);
    });
  });

  test("a failed push reports its error on every flush until a push is acked", async () => {
    const { store } = createRecordingUnderlyingRepoStore();
    const registry = createDeploymentAddressRegistry();
    registry.record("dep-undrained", {
      agentAddress: "agent-undrained@example.com",
      generation: 1,
    });
    const failure = new Error("pack rejected");
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: neverRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        push: () => Promise.reject(failure),
      },
      registry,
    });
    const repoId: RepoId = { kind: "workflow-run", id: "dep-undrained" };
    await facade.writeTreePreservingPrefix(
      { kind: "supervisor" },
      repoId,
      "refs/heads/main",
      {
        preservePrefix: "runs/r/events/",
        merge: async () => ({ "runs/r/events/0.json": "{}" }),
        message: "append RunCompleted",
      },
    );

    await expect(
      facade.flushWorkflowRunPushes(repoId, "refs/heads/main"),
    ).rejects.toBe(failure);
    // A flush does not ship the commits, so the slot is still not drained.
    await expect(
      facade.flushWorkflowRunPushes(repoId, "refs/heads/main"),
    ).rejects.toBe(failure);
  });
});

describe("createWorkflowRunPackPushingRepoStore push failures", () => {
  const agentAddress = "agent-wait@example.com";
  const repoId: RepoId = workflowRunRepoIdForAddress(agentAddress);
  const MAIN = "refs/heads/main";
  const EVENTS = "refs/heads/events";

  // A pushing store whose pushes `outcome` decides, one call at a time.
  function createWaitingFacade(
    outcome: (ref: string, attempt: number) => Error | null,
    scheduleRetry: PushRetryScheduler,
  ) {
    const { store } = createRecordingUnderlyingRepoStore({
      [MAIN]: "main-tip",
      [EVENTS]: "events-tip",
    });
    const registry = createDeploymentAddressRegistry();
    registry.record(repoId.id, { agentAddress, generation: 1 });
    const attempts: string[] = [];
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry,
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push(opts) {
          attempts.push(opts.ref);
          const failure = outcome(
            opts.ref,
            attempts.filter((ref) => ref === opts.ref).length,
          );
          if (failure !== null) throw failure;
        },
      },
      registry,
    });
    const write = (ref = MAIN) =>
      facade.writeTreePreservingPrefix({ kind: "supervisor" }, repoId, ref, {
        preservePrefix: "runs/r/events/",
        merge: async () => ({ "runs/r/events/0.json": "{}" }),
        message: "append",
      });
    return { facade, attempts, write };
  }

  test.each(["unavailable", "conflict"])(
    "a %s reject is retried on a timer",
    async (reason) => {
      const retries = createManualRetries();
      const { facade, attempts, write } = createWaitingFacade(
        (_ref, attempt) =>
          attempt === 1 ? new PackRejectedError("t", reason) : null,
        retries.schedule,
      );
      await write();
      await drainPushSettle();
      expect(attempts).toEqual([MAIN]);
      expect(retries.delays).toEqual([PUSH_RETRY_INITIAL_DELAY_MS]);

      retries.fire();
      await facade.flushWorkflowRunPushes(repoId, MAIN);
      expect(attempts).toEqual([MAIN, MAIN]);
    },
  );

  test("a failure before the Hub saw the pack is retried on a timer", async () => {
    const retries = createManualRetries();
    const { facade, attempts, write } = createWaitingFacade(
      (_ref, attempt) =>
        attempt === 1 ? new Error("createPack: disk full") : null,
      retries.schedule,
    );
    await write();
    await drainPushSettle();
    expect(retries.armed()).toBe(1);

    retries.fire();
    await facade.flushWorkflowRunPushes(repoId, MAIN);
    expect(attempts).toEqual([MAIN, MAIN]);
  });

  test("the retry delay doubles to its cap, and an ack resets it", async () => {
    const retries = createManualRetries();
    let failing = true;
    const { facade, write } = createWaitingFacade(
      () => (failing ? new PackRejectedError("t", "unavailable") : null),
      retries.schedule,
    );
    await write();
    await drainPushSettle();
    for (let i = 0; i < 6; i++) {
      retries.fire();
      await drainPushSettle();
    }
    expect(retries.delays).toEqual([
      1_000,
      2_000,
      4_000,
      8_000,
      16_000,
      PUSH_RETRY_MAX_DELAY_MS,
      PUSH_RETRY_MAX_DELAY_MS,
    ]);

    failing = false;
    retries.fire();
    await facade.flushWorkflowRunPushes(repoId, MAIN);
    failing = true;
    await write();
    await drainPushSettle();
    expect(retries.delays.at(-1)).toBe(PUSH_RETRY_INITIAL_DELAY_MS);
  });

  test("an ack clears the failure a later flush reports", async () => {
    const retries = createManualRetries();
    const { facade, write } = createWaitingFacade((ref, attempt) => {
      if (ref !== MAIN) return null;
      if (attempt === 1) return new PackRejectedError("t", "unavailable");
      if (attempt === 3) return new Error("Connection lost");
      return null;
    }, retries.schedule);
    await write();
    await drainPushSettle();
    retries.fire();
    await facade.flushWorkflowRunPushes(repoId, MAIN);

    // The connection drops on the next push, so the slot stays due, but the
    // refusal the ack answered is not what a flush reports.
    await write();
    await drainPushSettle();
    await expect(facade.flushWorkflowRunPushes(repoId, MAIN)).rejects.toThrow(
      "still due while the Hub does not route it",
    );
  });

  test("a write during the backoff starts no push of its own", async () => {
    const retries = createManualRetries();
    const { attempts, write } = createWaitingFacade(
      () => new PackRejectedError("t", "unavailable"),
      retries.schedule,
    );
    await write();
    await drainPushSettle();
    await write();
    await write();
    await drainPushSettle();
    expect(attempts).toEqual([MAIN]);
    expect(retries.delays).toEqual([PUSH_RETRY_INITIAL_DELAY_MS]);
  });

  // A pushing store over a real client whose cursor names `hub-old` as the
  // Hub's tip and whose local tip is `local-tip`. `reply` answers each send
  // the fake Hub gets on `main`, counted from 1: an error refuses it, null
  // acks it. The Hub acks every other ref, such as the ones a welcome
  // re-drives.
  function createRefusingFacade(
    reply: (send: number) => Error | null | Promise<Error | null>,
  ) {
    const retries = createManualRetries();
    const { store, forgottenTips } = createRecordingUnderlyingRepoStore({
      [MAIN]: "local-tip",
    });
    store.commitPackedTip(repoId, MAIN, "hub-old");
    const registry = createDeploymentAddressRegistry();
    registry.record(repoId.id, { agentAddress, generation: 1 });
    const oldShas: (string | null)[] = [];
    const packClient = createWorkflowRunPackClient({
      substrate: store,
      hubLink: {
        async pushWorkflowRunPack({ oldSha, ref }) {
          if (ref !== MAIN) return;
          oldShas.push(oldSha);
          const failure = await reply(oldShas.length);
          if (failure !== null) throw failure;
        },
      },
    });
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: retries.schedule,
      underlying: store,
      packClient,
      registry,
    });
    const write = () =>
      facade.writeTreePreservingPrefix({ kind: "supervisor" }, repoId, MAIN, {
        preservePrefix: "runs/r/events/",
        merge: async () => ({ "runs/r/events/0.json": "{}" }),
        message: "append",
      });
    return { facade, retries, store, forgottenTips, oldShas, write };
  }
  test.each([
    "path_violation",
    "non_fast_forward",
    "bad_ref",
    "invalid_new_value",
    "corrupt",
    "missing_objects",
    "a_reason_from_a_newer_hub",
  ])("a %s reject is held with no timer", async (reason) => {
    const retries = createManualRetries();
    const { attempts, write } = createWaitingFacade(
      () => new PackRejectedError("t", reason),
      retries.schedule,
    );
    await write();
    await drainPushSettle();
    await write();
    await drainPushSettle();
    expect(attempts).toEqual([MAIN]);
    expect(retries.delays).toEqual([]);
  });

  describe.each([
    "incorrect_old_value",
    "reference_already_exists",
    "reference_does_not_exist",
  ])("a %s refusal of the old tip", (reason) => {
    const refusal = (refTip?: string | null) =>
      new PackRejectedError("t", reason, refTip);

    test("that gives the local tip, as after a lost ack, ships nothing more", async () => {
      const { facade, retries, store, oldShas, write } = createRefusingFacade(
        (send) => (send === 1 ? refusal("local-tip") : null),
      );
      await write();
      await facade.flushWorkflowRunPushes(repoId, MAIN);
      expect(store.packedTip(repoId, MAIN)).toBe("local-tip");

      await write();
      await facade.flushWorkflowRunPushes(repoId, MAIN);
      expect(oldShas).toEqual(["hub-old"]);
      expect(retries.delays).toEqual([]);
    });

    test("that gives an older tip pushes again at once from that tip", async () => {
      const { facade, retries, store, oldShas, write } = createRefusingFacade(
        (send) => (send === 1 ? refusal("ancestor") : null),
      );
      await write();
      await facade.flushWorkflowRunPushes(repoId, MAIN);
      expect(oldShas).toEqual(["hub-old", "ancestor"]);
      expect(store.packedTip(repoId, MAIN)).toBe("stub-pack-sha");
      expect(retries.delays).toEqual([]);
    });

    test("that gives no tip pushes the full history at once", async () => {
      const { facade, retries, forgottenTips, oldShas, write } =
        createRefusingFacade((send) => (send === 1 ? refusal(null) : null));
      await write();
      await facade.flushWorkflowRunPushes(repoId, MAIN);
      expect(oldShas).toEqual(["hub-old", null]);
      expect(forgottenTips).toEqual([{ repoId, ref: MAIN }]);
      expect(retries.delays).toEqual([]);
    });

    test("pushes again for each new tip the Hub gives", async () => {
      const { facade, retries, oldShas, write } = createRefusingFacade(
        (send) => {
          if (send === 1) return refusal("tip-1");
          if (send === 2) return refusal("tip-2");
          return null;
        },
      );
      await write();
      await facade.flushWorkflowRunPushes(repoId, MAIN);
      expect(oldShas).toEqual(["hub-old", "tip-1", "tip-2"]);
      expect(retries.delays).toEqual([]);
    });

    test.each([
      ["gives no refTip", refusal()],
      ["gives the old tip the push named", refusal("hub-old")],
    ])("that %s is held with no timer", async (_label, failure) => {
      const { retries, store, oldShas, write } = createRefusingFacade(
        () => failure,
      );
      await write();
      await drainPushSettle();
      await write();
      await drainPushSettle();
      expect(oldShas).toEqual(["hub-old"]);
      expect(store.packedTip(repoId, MAIN)).toBe("hub-old");
      expect(retries.delays).toEqual([]);
    });
  });

  test.each([
    ["a non_fast_forward", "non_fast_forward"],
    ["an unknown", "a_reason_from_a_newer_hub"],
  ])(
    "%s reject that gives a refTip adopts nothing and is held with no timer",
    async (_label, reason) => {
      const { retries, store, oldShas, write } = createRefusingFacade(
        () => new PackRejectedError("t", reason, "hub-new"),
      );
      await write();
      await drainPushSettle();
      expect(oldShas).toEqual(["hub-old"]);
      expect(store.packedTip(repoId, MAIN)).toBe("hub-old");
      expect(retries.delays).toEqual([]);
    },
  );

  test("a refusal of the old tip on the full-history resend pushes again from the Hub's tip", async () => {
    const { facade, retries, store, forgottenTips, oldShas, write } =
      createRefusingFacade((send) => {
        if (send === 1) return new PackRejectedError("t", "missing_objects");
        if (send === 2) {
          return new PackRejectedError("t", "incorrect_old_value", "hub-new");
        }
        return null;
      });
    await write();
    await facade.flushWorkflowRunPushes(repoId, MAIN);
    expect(oldShas).toEqual(["hub-old", "hub-old", "hub-new"]);
    expect(forgottenTips).toHaveLength(1);
    expect(store.packedTip(repoId, MAIN)).toBe("stub-pack-sha");
    expect(retries.delays).toEqual([]);
  });

  test("a welcome during a push that is then refused with a tip wins over that tip", async () => {
    const sent = Promise.withResolvers<boolean>();
    const refuse = Promise.withResolvers<boolean>();
    const { facade, store, oldShas, write } = createRefusingFacade(
      async (send) => {
        if (send !== 1) return null;
        sent.resolve(true);
        await refuse.promise;
        return new PackRejectedError("t", "incorrect_old_value", "stale-tip");
      },
    );
    await write();
    await sent.promise;

    facade.markAddressUnroutable(agentAddress);
    facade.adoptHubRefTips(agentAddress, { [MAIN]: "welcome-tip" });
    facade.notifyAddressRoutable(agentAddress);
    refuse.resolve(true);
    await facade.flushWorkflowRunPushes(repoId, MAIN);
    expect(oldShas).toEqual(["hub-old", "welcome-tip"]);
    expect(store.packedTip(repoId, MAIN)).toBe("stub-pack-sha");
  });

  test("a refusal with a tip that lands after the address went unroutable adopts nothing, and the welcome re-drives it", async () => {
    const sent = Promise.withResolvers<boolean>();
    const refuse = Promise.withResolvers<boolean>();
    const { facade, store, oldShas, write } = createRefusingFacade(
      async (send) => {
        if (send !== 1) return null;
        sent.resolve(true);
        await refuse.promise;
        return new PackRejectedError("t", "incorrect_old_value", "stale-tip");
      },
    );
    await write();
    await sent.promise;

    facade.markAddressUnroutable(agentAddress);
    refuse.resolve(true);
    await drainPushSettle();
    expect(store.packedTip(repoId, MAIN)).toBeNull();

    facade.adoptHubRefTips(agentAddress, { [MAIN]: "welcome-tip" });
    facade.notifyAddressRoutable(agentAddress);
    await facade.flushWorkflowRunPushes(repoId, MAIN);
    expect(oldShas).toEqual(["hub-old", "welcome-tip"]);
  });

  test("a welcome re-drives a held push", async () => {
    const retries = createManualRetries();
    const { facade, attempts, write } = createWaitingFacade(
      (_ref, attempt) =>
        attempt === 1 ? new PackRejectedError("t", "corrupt") : null,
      retries.schedule,
    );
    await write();
    await drainPushSettle();

    facade.notifyAddressRoutable(agentAddress);
    await facade.flushWorkflowRunPushes(repoId, MAIN);
    expect(attempts).toEqual([MAIN, MAIN]);
  });

  test("a welcome ends the backoff at once", async () => {
    const retries = createManualRetries();
    const { facade, attempts, write } = createWaitingFacade(
      (_ref, attempt) =>
        attempt === 1 ? new PackRejectedError("t", "unavailable") : null,
      retries.schedule,
    );
    await write();
    await drainPushSettle();
    expect(retries.armed()).toBe(1);

    facade.notifyAddressRoutable(agentAddress);
    await facade.flushWorkflowRunPushes(repoId, MAIN);
    expect(attempts).toEqual([MAIN, MAIN]);
    expect(retries.armed()).toBe(0);
  });

  test.each([
    ["held", "corrupt"],
    ["backing off", "unavailable"],
  ])("a stop report pushes a %s branch at once", async (_label, reason) => {
    const retries = createManualRetries();
    const { facade, attempts, write } = createWaitingFacade(
      (ref, attempt) =>
        ref === MAIN && attempt === 1
          ? new PackRejectedError("t", reason)
          : null,
      retries.schedule,
    );
    await write();
    await drainPushSettle();

    await facade.reportWorkflowRunRefTips({ agentAddress, generation: 1 });
    await facade.flushWorkflowRunPushes(repoId, MAIN);
    expect(attempts.filter((ref) => ref === MAIN)).toEqual([MAIN, MAIN]);
    expect(retries.armed()).toBe(0);
  });

  test.each([
    ["refused", "corrupt", 0],
    ["not received", "unavailable", 0],
  ])(
    "a tips report during a push that is then %s pushes again at once",
    async (_label, reason, armed) => {
      const retries = createManualRetries();
      const { store } = createRecordingUnderlyingRepoStore({
        [MAIN]: "main-tip",
        [EVENTS]: "events-tip",
      });
      const registry = createDeploymentAddressRegistry();
      registry.record(repoId.id, { agentAddress, generation: 1 });
      const attempts: string[] = [];
      const firstPushStarted = Promise.withResolvers<boolean>();
      const failFirstPush = Promise.withResolvers<boolean>();
      const facade = createWorkflowRunPackPushingRepoStore({
        isConnectionLost,
        scheduleRetry: retries.schedule,
        underlying: store,
        packClient: {
          forget: () => undefined,
          async push(opts) {
            attempts.push(opts.ref);
            if (
              opts.ref === MAIN &&
              attempts.filter((ref) => ref === MAIN).length === 1
            ) {
              firstPushStarted.resolve(true);
              await failFirstPush.promise;
              throw new PackRejectedError("t", reason);
            }
          },
        },
        registry,
      });
      await facade.writeTreePreservingPrefix(
        { kind: "supervisor" },
        repoId,
        MAIN,
        {
          preservePrefix: "runs/r/events/",
          merge: async () => ({ "runs/r/events/0.json": "{}" }),
          message: "append",
        },
      );
      await firstPushStarted.promise;

      // The report lands while the push is in flight, so only the push's
      // failure can act on it.
      await facade.reportWorkflowRunRefTips({ agentAddress, generation: 1 });
      failFirstPush.resolve(true);
      await facade.flushWorkflowRunPushes(repoId, MAIN);
      expect(attempts.filter((ref) => ref === MAIN)).toEqual([MAIN, MAIN]);
      expect(retries.armed()).toBe(armed);
    },
  );

  test("a welcome during a push that is then refused pushes again at once", async () => {
    const retries = createManualRetries();
    const { store } = createRecordingUnderlyingRepoStore({
      [MAIN]: "main-tip",
    });
    const registry = createDeploymentAddressRegistry();
    registry.record(repoId.id, { agentAddress, generation: 1 });
    const attempts: string[] = [];
    const firstPushStarted = Promise.withResolvers<boolean>();
    const failFirstPush = Promise.withResolvers<boolean>();
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: retries.schedule,
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push(opts) {
          attempts.push(opts.ref);
          if (attempts.length === 1) {
            firstPushStarted.resolve(true);
            await failFirstPush.promise;
            throw new PackRejectedError("t", "corrupt");
          }
        },
      },
      registry,
    });
    await facade.writeTreePreservingPrefix(
      { kind: "supervisor" },
      repoId,
      MAIN,
      {
        preservePrefix: "runs/r/events/",
        merge: async () => ({ "runs/r/events/0.json": "{}" }),
        message: "append",
      },
    );
    await firstPushStarted.promise;

    // The `welcome` lands while the push is in flight and finds the slot
    // clean, so only the push's failure can act on it.
    facade.notifyAddressRoutable(agentAddress);
    failFirstPush.resolve(true);
    await facade.flushWorkflowRunPushes(repoId, MAIN);
    expect(attempts).toEqual([MAIN, MAIN]);
    expect(retries.armed()).toBe(0);
  });

  test("a full-history resend that the Hub could not receive is retried with the full history", async () => {
    const retries = createManualRetries();
    const { store, forgottenTips, packedTipCommits } =
      createRecordingUnderlyingRepoStore({ [MAIN]: "main-tip" });
    const registry = createDeploymentAddressRegistry();
    registry.record(repoId.id, { agentAddress, generation: 1 });
    let sends = 0;
    const packClient = createWorkflowRunPackClient({
      substrate: store,
      hubLink: {
        pushWorkflowRunPack: () => {
          sends += 1;
          if (sends === 1)
            return Promise.reject(
              new PackRejectedError("t1", "missing_objects"),
            );
          if (sends === 2)
            return Promise.reject(new PackRejectedError("t2", "unavailable"));
          return Promise.resolve();
        },
      },
    });
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: retries.schedule,
      underlying: store,
      packClient,
      registry,
    });
    await facade.writeTreePreservingPrefix(
      { kind: "supervisor" },
      repoId,
      MAIN,
      {
        preservePrefix: "runs/r/events/",
        merge: async () => ({ "runs/r/events/0.json": "{}" }),
        message: "append",
      },
    );
    await drainPushSettle();
    // The resend is a retry-class failure, and the cursor it dropped stays
    // dropped, so the retry ships the full history again.
    expect(sends).toBe(2);
    expect(retries.armed()).toBe(1);
    expect(forgottenTips).toHaveLength(1);
    expect(packedTipCommits).toEqual([]);

    retries.fire();
    await facade.flushWorkflowRunPushes(repoId, MAIN);
    expect(sends).toBe(3);
    expect(forgottenTips).toHaveLength(1);
    expect(packedTipCommits).toHaveLength(1);
  });

  test("forgetting the deployment cancels its retry", async () => {
    const retries = createManualRetries();
    const { facade, write } = createWaitingFacade(
      () => new PackRejectedError("t", "unavailable"),
      retries.schedule,
    );
    await write();
    await drainPushSettle();
    expect(retries.armed()).toBe(1);

    facade.forgetDeployment(repoId.id, agentAddress);
    expect(retries.armed()).toBe(0);
  });

  test("a flush waits for a retry that a timer firing at once started", async () => {
    const { store } = createRecordingUnderlyingRepoStore({
      [MAIN]: "main-tip",
    });
    const registry = createDeploymentAddressRegistry();
    registry.record(repoId.id, { agentAddress, generation: 1 });
    const order: string[] = [];
    const retryPushed = Promise.withResolvers<boolean>();
    const releaseRetry = Promise.withResolvers<boolean>();
    let attempts = 0;
    const facade = createWorkflowRunPackPushingRepoStore({
      isConnectionLost,
      scheduleRetry: (callback) => {
        callback();
        return () => undefined;
      },
      underlying: store,
      packClient: {
        forget: () => undefined,
        async push() {
          attempts += 1;
          if (attempts === 1) {
            // Fails once the flush below waits on this push.
            await drainPushSettle();
            throw new PackRejectedError("t", "unavailable");
          }
          retryPushed.resolve(true);
          await releaseRetry.promise;
          order.push("acked");
        },
      },
      registry,
    });
    await facade.writeTreePreservingPrefix(
      { kind: "supervisor" },
      repoId,
      MAIN,
      {
        preservePrefix: "runs/r/events/",
        merge: async () => ({ "runs/r/events/0.json": "{}" }),
        message: "append",
      },
    );
    const flushed = facade.flushWorkflowRunPushes(repoId, MAIN).then(() => {
      order.push("flushed");
    });
    await retryPushed.promise;
    // A flush that did not wait for the retry settles here, before its ack.
    await drainPushSettle();
    releaseRetry.resolve(true);
    await flushed;
    expect(order).toEqual(["acked", "flushed"]);
  });

  test("a retry timer that fires while the Hub does not route the address waits for the welcome", async () => {
    const retries = createManualRetries();
    const { facade, attempts, write } = createWaitingFacade(
      (ref, attempt) =>
        ref === MAIN && attempt === 1
          ? new PackRejectedError("t", "unavailable")
          : null,
      retries.schedule,
    );
    await write();
    await drainPushSettle();
    facade.markAddressUnroutable(agentAddress);
    retries.fire();
    await drainPushSettle();
    expect(attempts).toEqual([MAIN]);

    facade.adoptHubRefTips(agentAddress, {});
    facade.notifyAddressRoutable(agentAddress);
    await facade.flushWorkflowRunPushes(repoId, MAIN);
    expect(attempts.filter((ref) => ref === MAIN)).toEqual([MAIN, MAIN]);
  });

  test("a welcome that adopts the Hub's tips pushes a held branch once", async () => {
    const retries = createManualRetries();
    const { facade, attempts, write } = createWaitingFacade(
      (ref, attempt) =>
        ref === MAIN && attempt === 1
          ? new PackRejectedError("t", "corrupt")
          : null,
      retries.schedule,
    );
    await write();
    await drainPushSettle();
    facade.markAddressUnroutable(agentAddress);
    facade.adoptHubRefTips(agentAddress, {});
    facade.notifyAddressRoutable(agentAddress);
    await facade.flushWorkflowRunPushes(repoId, MAIN);
    await facade.flushWorkflowRunPushes(repoId, EVENTS);
    expect(attempts.filter((ref) => ref === MAIN)).toEqual([MAIN, MAIN]);
    expect(attempts.filter((ref) => ref === EVENTS)).toEqual([EVENTS]);
  });

  test("a branch that meets conflict behind the other branch ships on its retry", async () => {
    const retries = createManualRetries();
    // The Hub takes one transfer per address, so the second branch of a
    // pair pushed together is refused while the first is in flight.
    const { facade, attempts, write } = createWaitingFacade(
      (ref, attempt) =>
        ref === EVENTS && attempt === 1
          ? new PackRejectedError("t", "conflict")
          : null,
      retries.schedule,
    );
    await Promise.all([write(MAIN), write(EVENTS)]);
    await facade.flushWorkflowRunPushes(repoId, MAIN);
    await drainPushSettle();
    expect(retries.armed()).toBe(1);

    retries.fire();
    await facade.flushWorkflowRunPushes(repoId, EVENTS);
    expect(attempts.filter((ref) => ref === EVENTS)).toEqual([EVENTS, EVENTS]);
  });
});

describe("createMultistepMailRouter", () => {
  test("tryRoute returns null when no handler is registered", () => {
    const router = createMultistepMailRouter();
    expect(
      router.tryRoute(
        "dep@integration.interchange",
        inboundDelivery(new Uint8Array([1])),
      ),
    ).toBeNull();
  });

  test("a registered handler receives the inbound message and tryRoute returns its settlement", async () => {
    const router = createMultistepMailRouter();
    const received: InboundDelivery[] = [];
    router.register("dep@integration.interchange", async (msg) => {
      received.push(msg);
    });
    const message = inboundDelivery(new Uint8Array([1, 2, 3, 4]));
    const durable = router.tryRoute("dep@integration.interchange", message);
    expect(durable).not.toBeNull();
    await durable;
    expect(received).toHaveLength(1);
    expect(received[0]).toEqual(message);
  });

  test("tryRoute propagates the handler's rejection as the withhold signal", async () => {
    const router = createMultistepMailRouter();
    router.register("dep@integration.interchange", async () => {
      throw new Error("durable write failed");
    });
    const durable = router.tryRoute(
      "dep@integration.interchange",
      inboundDelivery(new Uint8Array([1])),
    );
    expect(durable).not.toBeNull();
    await expect(durable).rejects.toThrow(/durable write failed/);
  });

  test("registration is per-address; an unrelated address falls through", () => {
    const router = createMultistepMailRouter();
    const received: InboundDelivery[] = [];
    router.register("dep-a@integration.interchange", async (msg) => {
      received.push(msg);
    });
    expect(
      router.tryRoute(
        "dep-b@integration.interchange",
        inboundDelivery(new Uint8Array([9])),
      ),
    ).toBeNull();
    expect(received).toHaveLength(0);
  });

  test("unregister removes the handler", () => {
    const router = createMultistepMailRouter();
    const received: InboundDelivery[] = [];
    router.register("dep@integration.interchange", async (msg) => {
      received.push(msg);
    });
    router.unregister("dep@integration.interchange");
    expect(
      router.tryRoute(
        "dep@integration.interchange",
        inboundDelivery(new Uint8Array([1])),
      ),
    ).toBeNull();
    expect(received).toHaveLength(0);
  });

  test("re-registering an address replaces the prior handler", async () => {
    const router = createMultistepMailRouter();
    const first: InboundDelivery[] = [];
    const second: InboundDelivery[] = [];
    router.register("dep@integration.interchange", async (msg) => {
      first.push(msg);
    });
    router.register("dep@integration.interchange", async (msg) => {
      second.push(msg);
    });
    await router.tryRoute(
      "dep@integration.interchange",
      inboundDelivery(new Uint8Array([7])),
    );
    expect(first).toHaveLength(0);
    expect(second).toHaveLength(1);
  });
});

describe("createMultistepCredentialsRouter", () => {
  const delivery = {
    bindings: [
      {
        handle: "example-api",
        credentialId: "cred_1",
        consumer: "tool:@intx/tools-example",
      },
    ],
    materials: [
      {
        credentialId: "cred_1",
        providerKey: "http",
        origin: "https://api.example.com",
        secret: "sk-secret",
      },
    ],
  };
  const frame = {
    type: "credentials.update" as const,
    agentAddress: "dep@integration.interchange",
    delivery,
  };

  test("tryRoute returns false when no handler is registered", async () => {
    const router = createMultistepCredentialsRouter();
    expect(await router.tryRoute(frame)).toBe(false);
  });

  test("a registered handler receives the delivery and tryRoute returns true", async () => {
    const router = createMultistepCredentialsRouter();
    const received: { delivery: typeof delivery }[] = [];
    router.register("dep@integration.interchange", async (args) => {
      received.push(args);
    });
    expect(await router.tryRoute(frame)).toBe(true);
    expect(received).toHaveLength(1);
    expect(received[0]?.delivery).toEqual(delivery);
  });

  test("a frame's revoke list threads through to the handler", async () => {
    const router = createMultistepCredentialsRouter();
    const received: { delivery: typeof delivery; revoke?: string[] }[] = [];
    router.register("dep@integration.interchange", async (args) => {
      received.push(args);
    });
    expect(await router.tryRoute({ ...frame, revoke: ["cred_1"] })).toBe(true);
    expect(received).toHaveLength(1);
    expect(received[0]?.revoke).toEqual(["cred_1"]);
  });

  test("registration is per-address; an unrelated address falls through", async () => {
    const router = createMultistepCredentialsRouter();
    router.register("dep-a@integration.interchange", async () => undefined);
    expect(
      await router.tryRoute({
        ...frame,
        agentAddress: "dep-b@integration.interchange",
      }),
    ).toBe(false);
  });

  test("unregister removes the handler", async () => {
    const router = createMultistepCredentialsRouter();
    router.register("dep@integration.interchange", async () => undefined);
    router.unregister("dep@integration.interchange");
    expect(await router.tryRoute(frame)).toBe(false);
  });

  test("rejects a malformed delivery for a registered address without dispatching", async () => {
    const router = createMultistepCredentialsRouter();
    let called = false;
    router.register("dep@integration.interchange", async () => {
      called = true;
    });
    // A malformed delivery would crash the child's control-channel receiver on
    // its `CredentialsUpdateFrame` narrow, so the router rejects before
    // dispatch and the hub-link turns the throw into a truthful session.error.
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- deliberately malformed delivery to exercise the pre-dispatch validation
    const malformed = {
      bindings: [{ handle: "x" }],
      materials: [],
    } as unknown as CredentialDelivery;
    await expect(
      router.tryRoute({
        type: "credentials.update",
        agentAddress: "dep@integration.interchange",
        delivery: malformed,
      }),
    ).rejects.toThrow();
    expect(called).toBe(false);
  });

  test("propagates the handler's rejection (deliverCredentials throwing) verbatim", async () => {
    const router = createMultistepCredentialsRouter();
    router.register("dep@integration.interchange", async () => {
      throw new Error("deliverCredentials failed in a recycling phase");
    });
    await expect(router.tryRoute(frame)).rejects.toThrow(
      /deliverCredentials failed/,
    );
  });
});

describe("createMultistepDrainRouter", () => {
  test("tryRoute resolves to false when no handler is registered", async () => {
    const router = createMultistepDrainRouter();
    const claimed = await router.tryRoute({
      type: "drain.deliver",
      agentAddress: "dep@integration.interchange",
      deadlineMs: 1_000,
    });
    expect(claimed).toBe(false);
  });

  test("a registered handler receives the deadline and tryRoute resolves to true", async () => {
    const router = createMultistepDrainRouter();
    const received: { deadlineMs: number }[] = [];
    router.register("dep@integration.interchange", async (args) => {
      received.push({ deadlineMs: args.deadlineMs });
    });
    const claimed = await router.tryRoute({
      type: "drain.deliver",
      agentAddress: "dep@integration.interchange",
      deadlineMs: 3_500,
    });
    expect(claimed).toBe(true);
    expect(received).toEqual([{ deadlineMs: 3_500 }]);
  });

  test("registration is per-address; an unrelated address falls through", async () => {
    const router = createMultistepDrainRouter();
    const received: number[] = [];
    router.register("dep-a@integration.interchange", async (args) => {
      received.push(args.deadlineMs);
    });
    const claimed = await router.tryRoute({
      type: "drain.deliver",
      agentAddress: "dep-b@integration.interchange",
      deadlineMs: 9_000,
    });
    expect(claimed).toBe(false);
    expect(received).toHaveLength(0);
  });

  test("unregister removes the handler", async () => {
    const router = createMultistepDrainRouter();
    const received: number[] = [];
    router.register("dep@integration.interchange", async (args) => {
      received.push(args.deadlineMs);
    });
    router.unregister("dep@integration.interchange");
    const claimed = await router.tryRoute({
      type: "drain.deliver",
      agentAddress: "dep@integration.interchange",
      deadlineMs: 1_000,
    });
    expect(claimed).toBe(false);
    expect(received).toHaveLength(0);
  });

  test("re-registering an address replaces the prior handler", async () => {
    const router = createMultistepDrainRouter();
    const first: number[] = [];
    const second: number[] = [];
    router.register("dep@integration.interchange", async (args) => {
      first.push(args.deadlineMs);
    });
    router.register("dep@integration.interchange", async (args) => {
      second.push(args.deadlineMs);
    });
    await router.tryRoute({
      type: "drain.deliver",
      agentAddress: "dep@integration.interchange",
      deadlineMs: 4_200,
    });
    expect(first).toHaveLength(0);
    expect(second).toEqual([4_200]);
  });

  test("handler rejection propagates through tryRoute", async () => {
    const router = createMultistepDrainRouter();
    router.register("dep@integration.interchange", async () => {
      throw new Error("supervisor.drain failed");
    });
    await expect(
      router.tryRoute({
        type: "drain.deliver",
        agentAddress: "dep@integration.interchange",
        deadlineMs: 1_000,
      }),
    ).rejects.toThrow(/supervisor\.drain failed/);
  });

  test("drain.deliver for a never-registered deployment id drops cleanly without throwing", async () => {
    // Pins the defensive contract for an inbound drain.deliver frame
    // that names a anchorRunId the sidecar's supervisor never spawned
    // (e.g. an in-flight frame outracing the deploy ack, or a hub-side
    // stale-state retry). The router must not throw; the hub-link's
    // handleDrainDeliver then logs and drops, leaving sibling
    // deployments unaffected.
    const router = createMultistepDrainRouter();
    router.register("dep-known@integration.interchange", async () => {
      throw new Error("known handler must not be invoked");
    });
    const claimed = await router.tryRoute({
      type: "drain.deliver",
      agentAddress: "dep-unknown@integration.interchange",
      deadlineMs: 1_000,
    });
    expect(claimed).toBe(false);
  });
});

describe("createMultistepSignalRouter", () => {
  test("tryRoute resolves to false when no handler is registered", async () => {
    const router = createMultistepSignalRouter();
    const claimed = await router.tryRoute({
      type: "signal.deliver",
      agentAddress: "dep@integration.interchange",
      runId: "run-1",
      signalName: "approve",
      signalId: "sig-1",
      payload: { ok: true },
    });
    expect(claimed).toBe(false);
  });

  test("a registered handler receives the signal and tryRoute resolves to true", async () => {
    const router = createMultistepSignalRouter();
    const received: {
      runId: string;
      signalName: string;
      signalId: string;
      payload: unknown;
    }[] = [];
    router.register("dep@integration.interchange", async (args) => {
      received.push(args);
    });
    const claimed = await router.tryRoute({
      type: "signal.deliver",
      agentAddress: "dep@integration.interchange",
      runId: "run-42",
      signalName: "approve",
      signalId: "sig-42",
      payload: { ok: true },
    });
    expect(claimed).toBe(true);
    expect(received).toEqual([
      {
        runId: "run-42",
        signalName: "approve",
        signalId: "sig-42",
        payload: { ok: true },
      },
    ]);
  });

  test("registration is per-address; an unrelated address falls through", async () => {
    const router = createMultistepSignalRouter();
    const received: string[] = [];
    router.register("dep-a@integration.interchange", async (args) => {
      received.push(args.signalId);
    });
    const claimed = await router.tryRoute({
      type: "signal.deliver",
      agentAddress: "dep-b@integration.interchange",
      runId: "run-1",
      signalName: "approve",
      signalId: "sig-1",
      payload: null,
    });
    expect(claimed).toBe(false);
    expect(received).toHaveLength(0);
  });

  test("unregister removes the handler", async () => {
    const router = createMultistepSignalRouter();
    const received: string[] = [];
    router.register("dep@integration.interchange", async (args) => {
      received.push(args.signalId);
    });
    router.unregister("dep@integration.interchange");
    const claimed = await router.tryRoute({
      type: "signal.deliver",
      agentAddress: "dep@integration.interchange",
      runId: "run-1",
      signalName: "approve",
      signalId: "sig-1",
      payload: null,
    });
    expect(claimed).toBe(false);
    expect(received).toHaveLength(0);
  });

  test("re-registering an address replaces the prior handler", async () => {
    // Pins the contract that drives the "stale-cohort signal" edge
    // case. A signal frame in flight while the deploy router re-binds
    // the deployment address (the only legitimate path that swaps the
    // handler today) must route to the most-recently-registered
    // handler; the prior cohort's handler is unreachable once
    // replaced. The router does not carry a cohortId on the wire, so
    // "live registration wins" is the contract that captures the
    // intent.
    const router = createMultistepSignalRouter();
    const first: string[] = [];
    const second: string[] = [];
    router.register("dep@integration.interchange", async (args) => {
      first.push(args.signalId);
    });
    router.register("dep@integration.interchange", async (args) => {
      second.push(args.signalId);
    });
    await router.tryRoute({
      type: "signal.deliver",
      agentAddress: "dep@integration.interchange",
      runId: "run-1",
      signalName: "approve",
      signalId: "sig-late",
      payload: null,
    });
    expect(first).toHaveLength(0);
    expect(second).toEqual(["sig-late"]);
  });

  test("handler rejection propagates through tryRoute", async () => {
    const router = createMultistepSignalRouter();
    router.register("dep@integration.interchange", async () => {
      throw new Error("supervisor.deliverSignal failed");
    });
    await expect(
      router.tryRoute({
        type: "signal.deliver",
        agentAddress: "dep@integration.interchange",
        runId: "run-1",
        signalName: "approve",
        signalId: "sig-1",
        payload: null,
      }),
    ).rejects.toThrow(/supervisor\.deliverSignal failed/);
  });

  test("signal.deliver for a never-registered deployment id drops cleanly without throwing", async () => {
    // Pins the defensive contract for an inbound signal.deliver frame
    // that names a anchorRunId the sidecar's supervisor never spawned
    // (e.g. an in-flight frame outracing the deploy ack, or a hub-side
    // stale-state retry). The router must not throw; the hub-link's
    // handleSignalDeliver then logs and drops, leaving sibling
    // deployments unaffected.
    const router = createMultistepSignalRouter();
    router.register("dep-known@integration.interchange", async () => {
      throw new Error("known handler must not be invoked");
    });
    const claimed = await router.tryRoute({
      type: "signal.deliver",
      agentAddress: "dep-unknown@integration.interchange",
      runId: "run-1",
      signalName: "approve",
      signalId: "sig-1",
      payload: null,
    });
    expect(claimed).toBe(false);
  });
});
