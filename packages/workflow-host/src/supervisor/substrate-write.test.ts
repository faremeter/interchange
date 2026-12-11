// Supervisor-level coverage for the substrate.write IPC layer.
//
// Five review concerns are pinned here:
//
//   1. The terminal-write watchdog timeout. The supervisor holds the
//      `substrate.write.response` back to the child until the
//      dispatch loop's `markConsumed` settles for a matching terminal
//      event. A bug in `markConsumed`, a torn-down cohort, or a
//      stalled inbox primitive would deadlock the child's write, the
//      runtime body, and the dispatch loop itself. The watchdog
//      surfaces such a stall as a structured `{ ok: false, reason }`
//      response rather than an unbounded wait.
//
//   2. Authz under the new IPC. The supervisor executes substrate
//      writes on behalf of the child under
//      `WorkflowRunWorkflowProcessPrincipal`; nothing in the existing
//      tests pinned the supervisor's behaviour when the child claims
//      a principal it shouldn't have or a anchorRunId that doesn't
//      match the supervisor's. The supervisor's handler intentionally
//      ignores any principal/anchorRunId the child might smuggle in:
//      the principal is constructed by the supervisor at write time
//      from `bindings.anchorRunId`. Pin that override so a future
//      change does not quietly let the child influence the on-disk
//      audit subject.
//
//   3. A repoId.kind other than `workflow-run` -- the only kind the
//      child's proxy is supposed to forward through this IPC -- must
//      be rejected at the handler boundary. Pin that here.
//
//   4. The supervisor's crash handler must interpolate the crash reason
//      into its log record. A malformed substrate.write-delta.request reaches
//      the crash handler on the live cohort; a non-JSON line during the
//      pre-ready handshake reaches it in a non-running phase. Both log
//      the reason, and both are pinned here because this file already
//      owns the harness that drives a child through the IPC.
//
//   5. The delta round-trip of a proxied `writeTreeDelta`: the child gets
//      only the parent commit, and the supervisor commits only the delta
//      the child returns.

import {
  describe,
  test,
  expect,
  beforeAll,
  afterAll,
  beforeEach,
  afterEach,
} from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { generateKeyPair } from "@intx/crypto";
import { hexEncode } from "@intx/types";
import { deriveDeliveryKey } from "@intx/types/message-id";
import { claimCheckIdentity } from "@intx/hub-sessions";
import type { NewlyTerminalRun, RepoId, RepoStore } from "@intx/hub-sessions";
import { WriteNotDurableError } from "@intx/hub-sessions/substrate";
import { RefNotDurableError } from "@intx/storage-isogit";
import { createLogCapture } from "@intx/log/testing";
import {
  createMemoryFrameStream,
  createMemoryNdjsonStream,
  createSupervisorReaper,
  createMockMailBus,
  waitForUpstreamPayload,
  sendDefinition,
  TEST_DEFINITION_HASH,
} from "@intx/workflow-host/testing";
import { classifyTerminalEvent } from "@intx/workflow/state-machine";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";
import { createRepoDirectoryReads } from "@intx/hub-sessions/substrate";

import {
  createWorkflowSupervisor,
  type InboxPrimitives,
  type SignedPayload,
  type SubprocessHandle,
  type SubprocessSpawner,
  type WorkflowSupervisorBindings,
} from "./index";
import { createControlChannelSender } from "../ipc/index";
import { seedStepGrants, seededOnRunStart } from "./step-grants.test-helpers";

async function makeTempDir(prefix: string): Promise<string> {
  return fs.mkdtemp(path.join(os.tmpdir(), prefix));
}

type DeltaCapture = {
  principal: { kind: string; anchorRunId?: string };
  changedPathPrefixes: ReadonlySet<string> | undefined;
  puts: Record<string, string | Uint8Array>;
  deletes: readonly string[];
};

// The parent commit the stub substrate pins for a delta write.
const STUB_PARENT_COMMIT = "0123456789abcdef0123456789abcdef01234567";

// Mirror the workflow-run kind handler's terminal detection for the stub
// substrate: a run is newly terminal when the delta put a terminal event
// blob under its `events/` prefix. The real handler scopes this to events
// newly added against the prior tree; the stub's delta always runs against
// an empty prior, so every terminal event it puts is new.
const STUB_RUN_EVENT_PATH_RE = /^runs\/([^/]+)\/events\/[0-9]+\.json$/;
function deriveNewlyTerminalRuns(
  puts: Record<string, string | Uint8Array>,
): NewlyTerminalRun[] {
  const out: NewlyTerminalRun[] = [];
  for (const [blobPath, content] of Object.entries(puts)) {
    const match = STUB_RUN_EVENT_PATH_RE.exec(blobPath);
    if (match === null || match[1] === undefined) continue;
    const json =
      typeof content === "string" ? content : new TextDecoder().decode(content);
    let parsed: unknown;
    try {
      parsed = JSON.parse(json);
    } catch {
      continue;
    }
    if (typeof parsed !== "object" || parsed === null || !("type" in parsed)) {
      continue;
    }
    const eventType = (parsed as { type?: unknown }).type;
    if (typeof eventType !== "string") continue;
    const terminal = classifyTerminalEvent(eventType);
    if (terminal.terminal) {
      out.push({
        runId: match[1],
        status: terminal.status,
        terminalEventJson: json,
      });
    }
  }
  return out;
}

function createStubRepoStore(opts: {
  baseDir: string;
  /**
   * Runs after the delta and before the write resolves, standing in for
   * the commit.
   */
  commit?: () => Promise<void>;
  /** Runs when a delta write reaches the substrate, before its delta. */
  onDeltaAttempt?: () => void;
  /** Receives each delta write's computed delta and scope. */
  onDelta?: (cap: DeltaCapture) => void;
}): RepoStore {
  const stub: Partial<RepoStore> = {
    directoryReads: createRepoDirectoryReads(createNodeStorageRuntime()),
    getRepoDir(repoId: RepoId): string {
      return path.join(opts.baseDir, repoId.kind, repoId.id);
    },
    async writeTreeDelta(principal, _repoId, _ref, args) {
      opts.onDeltaAttempt?.();
      const delta = await args.computeDelta(STUB_PARENT_COMMIT, {
        listDirOids: async () => [],
        readBlobByOid: async (oid) => {
          throw new Error(`stub RepoStore holds no blob ${oid}`);
        },
      });
      opts.onDelta?.({
        principal: principal as { kind: string; anchorRunId?: string },
        changedPathPrefixes: args.changedPathPrefixes,
        puts: delta.puts,
        deletes: delta.deletes,
      });
      await opts.commit?.();
      return {
        commitSha: "deadbeefcafef00d",
        newlyTerminalRuns: deriveNewlyTerminalRuns(delta.puts),
      };
    },
  };
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub; missing methods surface as a precise failure via the proxy
  return new Proxy(stub as RepoStore, {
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
}

type MemoryEntry = {
  messageId: string;
  authenticatedSender?: string;
  deliveryKey?: string;
  receivedAt: number;
};

function createMemoryInboxPrimitives(opts: {
  /**
   * When supplied, `markConsumed` awaits this promise before resolving.
   * The watchdog tests inject a never-resolving promise so the
   * dispatch loop's `markConsumed` hangs and the supervisor's
   * watchdog has to surface the deadlock as a structured response.
   */
  blockMarkConsumed?: Promise<void>;
}): InboxPrimitives & { snapshotConsumed(): readonly string[] } {
  const state = new Map<
    string,
    {
      inbox: Map<string, MemoryEntry>;
      processing: Map<string, MemoryEntry>;
      consumed: Map<string, MemoryEntry>;
    }
  >();
  function getOrCreate(address: string) {
    let entry = state.get(address);
    if (entry === undefined) {
      entry = { inbox: new Map(), processing: new Map(), consumed: new Map() };
      state.set(address, entry);
    }
    return entry;
  }
  function key(receivedAt: number, messageId: string): string {
    return `${String(receivedAt)}-${messageId}`;
  }
  return {
    snapshotConsumed() {
      const out: string[] = [];
      for (const s of state.values()) {
        for (const v of s.consumed.values()) {
          out.push(v.messageId);
        }
      }
      return out;
    },
    async enqueueInbox(_store, _principal, _repoId, args) {
      const s = getOrCreate(args.address);
      const deliveryKey = await deriveDeliveryKey(
        args.authenticatedSender,
        args.messageId,
      );
      const k = key(args.receivedAt, deliveryKey);
      const envelope: MemoryEntry = {
        messageId: args.messageId,
        authenticatedSender: args.authenticatedSender,
        deliveryKey,
        receivedAt: args.receivedAt,
      };
      s.inbox.set(k, envelope);
      return {
        outcome: "enqueued",
        commitSha: "memory",
        inboxKey: k,
        envelope: {
          messageId: args.messageId,
          authenticatedSender: args.authenticatedSender,
          deliveryKey,
          receivedAt: args.receivedAt,
          address: args.address,
        },
      };
    },
    async dequeueToProcessing(_store, _principal, _repoId, address) {
      const s = getOrCreate(address);
      const entries = [...s.inbox.entries()].sort(([, a], [, b]) => {
        if (a.receivedAt !== b.receivedAt) return a.receivedAt - b.receivedAt;
        if (a.messageId < b.messageId) return -1;
        if (a.messageId > b.messageId) return 1;
        return 0;
      });
      if (entries.length === 0) return null;
      const head = entries[0];
      if (head === undefined) throw new Error("unreachable");
      const [k, envelope] = head;
      s.inbox.delete(k);
      s.processing.set(k, envelope);
      return {
        commitSha: "memory",
        key: k,
        envelope: {
          messageId: envelope.messageId,
          ...(envelope.authenticatedSender !== undefined
            ? { authenticatedSender: envelope.authenticatedSender }
            : {}),
          ...(envelope.deliveryKey !== undefined
            ? { deliveryKey: envelope.deliveryKey }
            : {}),
          receivedAt: envelope.receivedAt,
          address,
        },
      };
    },
    async markConsumed(_store, _principal, _repoId, args) {
      if (opts.blockMarkConsumed !== undefined) {
        await opts.blockMarkConsumed;
      }
      const s = getOrCreate(args.address);
      let foundKey: string | null = null;
      let envelope: MemoryEntry | null = null;
      for (const [k, value] of s.processing) {
        if (claimCheckIdentity(value) === args.identity) {
          foundKey = k;
          envelope = value;
          break;
        }
      }
      if (foundKey === null || envelope === null) {
        throw new Error("processing entry not found");
      }
      s.processing.delete(foundKey);
      s.consumed.set(args.identity, envelope);
      return {
        commitSha: "memory",
        envelope: {
          messageId: envelope.messageId,
          ...(envelope.authenticatedSender !== undefined
            ? { authenticatedSender: envelope.authenticatedSender }
            : {}),
          ...(envelope.deliveryKey !== undefined
            ? { deliveryKey: envelope.deliveryKey }
            : {}),
          receivedAt: envelope.receivedAt,
          address: args.address,
          runId: args.runId,
          consumedAt: args.consumedAt,
        },
        watermark: 0,
        prunedIdentities: [],
      };
    },
    async hasInboxEntries(_store, _principal, _repoId, address) {
      return getOrCreate(address).inbox.size > 0;
    },
    async replayProcessingToInbox(_store, _principal, _repoId, address) {
      const s = getOrCreate(address);
      const replayedKeys: string[] = [];
      for (const [k, value] of s.processing) {
        s.inbox.set(k, value);
        replayedKeys.push(k);
      }
      s.processing.clear();
      return { commitSha: "memory", replayedKeys, retainedIdentities: [] };
    },
  };
}

type SupervisorHarness = {
  supervisor: ReturnType<typeof createWorkflowSupervisor>;
  channelId: string;
  childToSupervisor: ReturnType<typeof createMemoryNdjsonStream>;
  supervisorToChild: ReturnType<typeof createMemoryNdjsonStream>;
  childSender: ReturnType<typeof createControlChannelSender>;
  mailBus: ReturnType<typeof createMockMailBus>;
  inboxPrimitives: ReturnType<typeof createMemoryInboxPrimitives>;
  bindings: WorkflowSupervisorBindings;
  spawnResult: { pid: number; channelId: string };
};

type BootSupervisorOpts = {
  prefix: string;
  inboxOpts?: Parameters<typeof createMemoryInboxPrimitives>[0];
  commit?: () => Promise<void>;
  onDeltaAttempt?: () => void;
  onDelta?: (cap: DeltaCapture) => void;
  onSelfTerminate?: (info: {
    phase: "stopped" | "crash-looping";
    reason: string;
  }) => void;
};
const supervisors = createSupervisorReaper();

afterEach(supervisors.reap);

// The supervisor after spawn but before the child's `ready` frame: the
// receiver is already draining the child's control stream, yet the phase
// is still `starting`. Tests that need to observe a pre-ready crash inject
// into `childToSupervisor` and await `spawnPromise`; `sendReady` completes
// the handshake for the running-phase harness below.
type SupervisorSeam = Omit<SupervisorHarness, "spawnResult"> & {
  spawnPromise: Promise<{ pid: number; channelId: string }>;
  sendReady: () => Promise<void>;
};
async function bootSupervisorToReady(
  opts: BootSupervisorOpts,
): Promise<SupervisorSeam> {
  const baseDir = await makeTempDir(opts.prefix);
  await seedStepGrants(baseDir, "step-1", [
    { resource: "thing", action: "read" },
  ]);
  const supervisorIpcKeyPair = await generateKeyPair();
  const childIpcKeyPair = await generateKeyPair();

  const supervisorToChild = createMemoryNdjsonStream();
  const childToSupervisor = createMemoryNdjsonStream();
  const eventChildToSupervisor = createMemoryFrameStream();
  let resolveExit: ((code: number) => void) | undefined;
  const exited = new Promise<number>((resolve) => {
    resolveExit = resolve;
  });
  // The spawner being called IS the event the boot helper waits for, so it
  // reports the env through this rather than leaving the helper to re-read a
  // mutable binding on a timer until it is populated. A respawn calls the
  // spawner again, so only the first call settles this.
  const spawned = Promise.withResolvers<Record<string, string>>();
  const spawner: SubprocessSpawner = ({ env }) => {
    spawned.resolve(env);
    const handle: SubprocessHandle = {
      pid: 7777,
      controlWriter: supervisorToChild.writer,
      controlReader: childToSupervisor.reader,
      eventReader: eventChildToSupervisor.reader,
      kill: () => {
        childToSupervisor.close();
        eventChildToSupervisor.close();
        resolveExit?.(0);
      },
      exited,
    };
    return handle;
  };

  const mailBus = createMockMailBus();
  const inboxPrimitives = createMemoryInboxPrimitives(opts.inboxOpts ?? {});
  const repoStore = createStubRepoStore({
    baseDir,
    ...(opts.commit !== undefined ? { commit: opts.commit } : {}),
    ...(opts.onDeltaAttempt !== undefined
      ? { onDeltaAttempt: opts.onDeltaAttempt }
      : {}),
    ...(opts.onDelta !== undefined ? { onDelta: opts.onDelta } : {}),
  });

  const bindings: WorkflowSupervisorBindings = {
    repoStore,
    signAsPrincipal: async (): Promise<SignedPayload> => ({
      sig: new Uint8Array(64),
      principalKind: "supervisor",
    }),
    mailBus,
    subprocessSpawner: spawner,
    substrateEnv: { DATA_DIR: baseDir },
    workflowRunRepoId: { kind: "workflow-run", id: "deployment-x" },
    workflowRunRef: "refs/heads/main",
    anchorRunId: "deployment-x",
    deploymentMailAddress: "deployment-x@example.com",
    onRunStart: seededOnRunStart(baseDir),
    layoutSteps: () => Promise.resolve(["step-1"]),
    ipcKeyPairFactory: () => Promise.resolve(supervisorIpcKeyPair),
    inboxPrimitives,
    ...(opts.onSelfTerminate !== undefined
      ? { onSelfTerminate: opts.onSelfTerminate }
      : {}),
  };

  const supervisor = createWorkflowSupervisor(bindings);
  supervisors.track(supervisor);
  const spawnPromise = supervisor.spawn({
    definitionHash: TEST_DEFINITION_HASH,

    onInferenceEvent: () => {
      /* unused */
    },
  });
  const spawnEnv = await spawned.promise;
  const channelId = spawnEnv.IPC_CHANNEL_ID;
  if (channelId === undefined) {
    throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
  }
  const childSender = createControlChannelSender({
    privateKeySeed: childIpcKeyPair.privateKey,
    channelId,
    writer: {
      write(line: string) {
        childToSupervisor.inject(line);
      },
    },
  });
  // A child reports its definition as soon as it has loaded; the supervisor
  // registers the mail address only after that.
  await sendDefinition(childSender, {
    childPid: 7777,
    childPublicKey: hexEncode(childIpcKeyPair.publicKey),
  });
  await mailBus.awaitRegistered("deployment-x@example.com");
  const sendReady = (): Promise<void> => childSender.send({ type: "ready" });
  return {
    supervisor,
    channelId,
    childToSupervisor,
    supervisorToChild,
    childSender,
    mailBus,
    inboxPrimitives,
    bindings,
    spawnPromise,
    sendReady,
  };
}

async function bootSupervisor(
  opts: BootSupervisorOpts,
): Promise<SupervisorHarness> {
  const seam = await bootSupervisorToReady(opts);
  await seam.sendReady();
  const spawnResult = await seam.spawnPromise;
  return {
    supervisor: seam.supervisor,
    channelId: seam.channelId,
    childToSupervisor: seam.childToSupervisor,
    supervisorToChild: seam.supervisorToChild,
    childSender: seam.childSender,
    mailBus: seam.mailBus,
    inboxPrimitives: seam.inboxPrimitives,
    bindings: seam.bindings,
    spawnResult,
  };
}

describe("substrate-write authz: supervisor rejects a non-workflow-run repo", () => {
  test("a substrate.write-delta.request with a non-workflow-run repoId.kind is rejected", async () => {
    let attempted = false;
    const harness = await bootSupervisor({
      prefix: "authz-kind-reject-delta-",
      onDeltaAttempt: () => {
        attempted = true;
      },
    });

    const requestId = "authz-delta-req-2";
    await harness.childSender.send({
      type: "substrate.write-delta.request",
      data: {
        requestId,
        repoId: { kind: "skill", id: "deployment-x" },
        ref: "refs/heads/main",
        changedPathPrefixes: ["state/x/"],
        message: "wrong-kind delta write",
      },
    });
    const rejection = await waitForUpstreamPayload(
      harness.supervisorToChild,
      "substrate.write.response",
      (r) => r.data.requestId === requestId,
    );
    expect(rejection.data.result.ok).toBe(false);
    if (rejection.data.result.ok) throw new Error("unreachable");
    expect(rejection.data.result.reason).toMatch(/workflow-run/);
    expect(attempted).toBe(false);

    await harness.supervisor.shutdown();
  });
});

describe("substrate-write delta round-trip", () => {
  test("a delta write sends the child its parent commit and commits only the delta the child returns", async () => {
    const captured = Promise.withResolvers<DeltaCapture>();
    const harness = await bootSupervisor({
      prefix: "delta-round-trip-",
      onDelta: (cap) => captured.resolve(cap),
    });

    const requestId = "delta-req-1";
    await harness.childSender.send({
      type: "substrate.write-delta.request",
      data: {
        requestId,
        repoId: { kind: "workflow-run", id: "deployment-x" },
        ref: "refs/heads/main",
        changedPathPrefixes: ["runs/r-1/events/"],
        message: "child delta write",
      },
    });
    const request = await waitForUpstreamPayload(
      harness.supervisorToChild,
      "substrate.delta.request",
      (m) => m.data.requestId === requestId,
    );
    expect(request.data.parentCommitSha).toBe(STUB_PARENT_COMMIT);

    const event = JSON.stringify({ seq: 4, type: "StepCompleted" });
    await harness.childSender.send({
      type: "substrate.delta.response",
      data: {
        requestId,
        result: {
          ok: true,
          puts: [
            {
              path: "runs/r-1/events/4.json",
              contentBase64: Buffer.from(event).toString("base64"),
            },
          ],
          deletes: ["runs/r-1/events/stale.json"],
        },
      },
    });
    const response = await waitForUpstreamPayload(
      harness.supervisorToChild,
      "substrate.write.response",
      (r) => r.data.requestId === requestId,
    );
    expect(response.data.result).toEqual({
      ok: true,
      commitSha: "deadbeefcafef00d",
    });

    const cap = await captured.promise;
    expect(cap.principal).toEqual({
      kind: "workflow-process",
      anchorRunId: "deployment-x",
    });
    expect(cap.changedPathPrefixes).toEqual(new Set(["runs/r-1/events/"]));
    expect(cap.deletes).toEqual(["runs/r-1/events/stale.json"]);
    expect(Object.keys(cap.puts)).toEqual(["runs/r-1/events/4.json"]);
    const put = cap.puts["runs/r-1/events/4.json"];
    expect(typeof put === "string" ? put : new TextDecoder().decode(put)).toBe(
      event,
    );

    await harness.supervisor.shutdown();
  });

  test("a child that fails its delta fails the write without committing", async () => {
    let committed = false;
    const harness = await bootSupervisor({
      prefix: "delta-child-fail-",
      onDelta: () => {
        committed = true;
      },
    });

    const requestId = "delta-req-2";
    await harness.childSender.send({
      type: "substrate.write-delta.request",
      data: {
        requestId,
        repoId: { kind: "workflow-run", id: "deployment-x" },
        ref: "refs/heads/main",
        changedPathPrefixes: null,
        message: "child delta write",
      },
    });
    await waitForUpstreamPayload(
      harness.supervisorToChild,
      "substrate.delta.request",
      (m) => m.data.requestId === requestId,
    );
    await harness.childSender.send({
      type: "substrate.delta.response",
      data: {
        requestId,
        result: { ok: false, reason: "seq conflict in the child" },
      },
    });
    const response = await waitForUpstreamPayload(
      harness.supervisorToChild,
      "substrate.write.response",
      (r) => r.data.requestId === requestId,
    );
    expect(response.data.result.ok).toBe(false);
    if (response.data.result.ok) throw new Error("unreachable");
    expect(response.data.result.reason).toContain("seq conflict in the child");
    expect(committed).toBe(false);

    await harness.supervisor.shutdown();
  });
});

describe("substrate-write with a ref that cannot be synced", () => {
  // The commit landed, so readers already see the run it ended.
  test("seals the runs the landed commit ended and fails the write", async () => {
    const event = JSON.stringify({ seq: 4, type: "RunCompleted" });
    const sealed = Promise.withResolvers<DeltaCapture>();
    let commits = 0;
    const harness = await bootSupervisor({
      prefix: "delta-not-durable-",
      onDelta: (cap) => {
        if (cap.principal.kind === "supervisor") sealed.resolve(cap);
      },
      commit: async () => {
        commits += 1;
        if (commits > 1) return;
        throw new WriteNotDurableError(
          new RefNotDurableError(
            "refs/heads/main",
            STUB_PARENT_COMMIT,
            new Error("fsync failed"),
          ),
          {
            commitSha: STUB_PARENT_COMMIT,
            newlyTerminalRuns: [
              { runId: "r-1", status: "completed", terminalEventJson: event },
            ],
          },
        );
      },
    });
    const eventsDir = path.join(
      harness.bindings.repoStore.getRepoDir({
        kind: "workflow-run",
        id: "deployment-x",
      }),
      "runs",
      "r-1",
      "events",
    );
    await fs.mkdir(eventsDir, { recursive: true });
    await fs.writeFile(path.join(eventsDir, "4.json"), event);

    const requestId = "delta-req-not-durable";
    await harness.childSender.send({
      type: "substrate.write-delta.request",
      data: {
        requestId,
        repoId: { kind: "workflow-run", id: "deployment-x" },
        ref: "refs/heads/main",
        changedPathPrefixes: ["runs/r-1/events/"],
        message: "child delta write",
      },
    });
    await waitForUpstreamPayload(
      harness.supervisorToChild,
      "substrate.delta.request",
      (m) => m.data.requestId === requestId,
    );
    await harness.childSender.send({
      type: "substrate.delta.response",
      data: {
        requestId,
        result: {
          ok: true,
          puts: [
            {
              path: "runs/r-1/events/4.json",
              contentBase64: Buffer.from(event).toString("base64"),
            },
          ],
          deletes: [],
        },
      },
    });
    const response = await waitForUpstreamPayload(
      harness.supervisorToChild,
      "substrate.write.response",
      (r) => r.data.requestId === requestId,
    );

    expect(response.data.result.ok).toBe(false);
    expect((await sealed.promise).changedPathPrefixes).toEqual(
      new Set(["runs/r-1/"]),
    );

    await harness.supervisor.shutdown();
  });
});

describe("substrate-write cohort abort cleanup", () => {
  test("a substrate.write-delta.request waiting on its delta is rejected with cohort abort reason when the supervisor shuts down", async () => {
    // Every pending delta round-trip registered against the dying cohort
    // must resolve with a failure so handler closures awaiting them do not
    // leak past the shutdown. The supervisor's `substrate.write.response`
    // to the child must surface the abort reason rather than sit forever
    // on the resolver the dying control channel will never invoke.
    const harness = await bootSupervisor({
      prefix: "supv-cohort-abort-delta-",
    });

    const requestId = "cohort-abort-delta-req-1";
    await harness.childSender.send({
      type: "substrate.write-delta.request",
      data: {
        requestId,
        repoId: { kind: "workflow-run", id: "deployment-x" },
        ref: "refs/heads/main",
        changedPathPrefixes: ["runs/some-run/events/"],
        message: "test delta write that will be aborted",
      },
    });
    await waitForUpstreamPayload(
      harness.supervisorToChild,
      "substrate.delta.request",
      (m) => m.data.requestId === requestId,
    );

    const shutdownPromise = harness.supervisor.shutdown();
    const abortResponse = await waitForUpstreamPayload(
      harness.supervisorToChild,
      "substrate.write.response",
      (r) => r.data.requestId === requestId,
    );
    const abortResult = abortResponse.data.result;
    if (abortResult.ok) {
      throw new Error("expected the cohort-aborted delta write to fail");
    }
    expect(abortResult.reason).toMatch(/cohort aborted/);

    await shutdownPromise;
  });
});

describe("substrate-write shutdown ownership", () => {
  test("shutdown waits for a write that already has its delta to commit", async () => {
    // Shutdown rejects deltas still waiting on the child, but a write past
    // its delta commits regardless. The host reads the deployment's history
    // once shutdown resolves, so that commit must land first.
    const committing = Promise.withResolvers<undefined>();
    const releaseCommit = Promise.withResolvers<undefined>();
    let committed = false;
    const harness = await bootSupervisor({
      prefix: "supv-shutdown-owns-delta-write-",
      commit: async () => {
        committing.resolve(undefined);
        await releaseCommit.promise;
        committed = true;
      },
    });

    const requestId = "shutdown-owned-delta-req-1";
    await harness.childSender.send({
      type: "substrate.write-delta.request",
      data: {
        requestId,
        repoId: { kind: "workflow-run", id: "deployment-x" },
        ref: "refs/heads/main",
        changedPathPrefixes: ["runs/some-run/events/"],
        message: "delta write that commits during shutdown",
      },
    });
    await waitForUpstreamPayload(
      harness.supervisorToChild,
      "substrate.delta.request",
      (m) => m.data.requestId === requestId,
    );
    await harness.childSender.send({
      type: "substrate.delta.response",
      data: { requestId, result: { ok: true, puts: [], deletes: [] } },
    });
    await committing.promise;

    let shutDown = false;
    const shutdown = harness.supervisor.shutdown().then(() => {
      shutDown = true;
    });
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(shutDown).toBe(false);

    releaseCommit.resolve(undefined);
    await shutdown;
    expect(committed).toBe(true);
  });
});

describe("substrate-write malformed delta response", () => {
  test("a malformed contentBase64 fails the pending delta without tearing down the upstream pump", async () => {
    // The supervisor decodes the child's `substrate.delta.response`
    // `contentBase64` from inside `pumpUpstreamControl`'s `for await`.
    // A malformed value makes the decoder throw; that throw must be
    // caught and surfaced as a FAILED delta (a structured
    // substrate.write.response) instead of escaping the loop and
    // stopping the supervisor from draining every other upstream
    // control frame for the cohort.
    const harness = await bootSupervisor({ prefix: "supv-delta-decode-" });

    const badRequestId = "delta-decode-bad-1";
    await harness.childSender.send({
      type: "substrate.write-delta.request",
      data: {
        requestId: badRequestId,
        repoId: { kind: "workflow-run", id: "deployment-x" },
        ref: "refs/heads/main",
        changedPathPrefixes: ["state/some-step/"],
        message: "delta write whose response carries malformed base64",
      },
    });
    await waitForUpstreamPayload(
      harness.supervisorToChild,
      "substrate.delta.request",
      (m) => m.data.requestId === badRequestId,
    );
    await harness.childSender.send({
      type: "substrate.delta.response",
      data: {
        requestId: badRequestId,
        result: {
          ok: true,
          puts: [
            { path: "state/some-step/x", contentBase64: "@@@not-valid@@@" },
          ],
          deletes: [],
        },
      },
    });
    const badResponse = await waitForUpstreamPayload(
      harness.supervisorToChild,
      "substrate.write.response",
      (r) => r.data.requestId === badRequestId,
    );
    expect(badResponse.data.result.ok).toBe(false);
    if (badResponse.data.result.ok) throw new Error("unreachable");
    expect(badResponse.data.result.reason).toMatch(/decode failed/);

    // Liveness: had the malformed decode escaped the pump, this second
    // write would never receive a delta request.
    const goodRequestId = "delta-decode-good-1";
    await harness.childSender.send({
      type: "substrate.write-delta.request",
      data: {
        requestId: goodRequestId,
        repoId: { kind: "workflow-run", id: "deployment-x" },
        ref: "refs/heads/main",
        changedPathPrefixes: ["state/other-step/"],
        message: "subsequent delta write proving the pump survived",
      },
    });
    await waitForUpstreamPayload(
      harness.supervisorToChild,
      "substrate.delta.request",
      (m) => m.data.requestId === goodRequestId,
    );
    await harness.childSender.send({
      type: "substrate.delta.response",
      data: {
        requestId: goodRequestId,
        result: { ok: true, puts: [], deletes: [] },
      },
    });
    const goodResponse = await waitForUpstreamPayload(
      harness.supervisorToChild,
      "substrate.write.response",
      (r) => r.data.requestId === goodRequestId,
    );
    expect(goodResponse.data.result.ok).toBe(true);

    await harness.supervisor.shutdown();
  });
});

// Capture LogTape records file-wide so the crash-handler tests can assert
// on the interpolated reason, and so a test can await a record the
// supervisor emits rather than poll for its effect. `configureSync` is
// process-global, so the prior configuration is saved and restored around
// this file.
const logs = createLogCapture();

beforeAll(() => {
  logs.install();
});

afterAll(() => {
  logs.restore();
});

beforeEach(() => {
  logs.reset();
});

describe("onChildCrash logs the interpolated crash reason", () => {
  test("running-phase crash on a delta write logs the reason, not a literal placeholder", async () => {
    const harness = await bootSupervisor({ prefix: "crash-running-delta-" });

    // A repoId whose kind is outside RepoKind passes the permissive wire
    // schema (kind: string) but fails the handler's RepoId() domain check,
    // driving the direct onChildCrash call on the live cohort.

    await harness.childSender.send({
      type: "substrate.write-delta.request",
      data: {
        requestId: "crash-delta-req-1",
        repoId: { kind: "bogus-kind", id: "deployment-x" },
        ref: "refs/heads/main",
        changedPathPrefixes: ["state/x/"],
        message: "malformed repoId",
      },
    });

    await logs.waitForError(
      "forcing child down to respawn: substrate.write-delta.request repoId failed validation",
    );
    expect(logs.errors().some((m) => m.includes("{reason}"))).toBe(false);

    // Cancel the respawn backoff the kill() scheduled.
    await harness.supervisor.shutdown();
  });

  test("pre-ready crash logs the reason, not a literal placeholder", async () => {
    const seam = await bootSupervisorToReady({ prefix: "crash-starting-" });

    // A non-JSON line reaches the receiver before the ready handshake,
    // while the phase is still `starting`, driving onChildCrash's
    // non-running branch (shutdownInternal).
    seam.childToSupervisor.inject("not-json{{{");

    await expect(seam.spawnPromise).rejects.toThrow();

    await logs.waitForError(
      "channel crash: control channel received non-JSON line",
    );
    expect(logs.errors().some((m) => m.includes("{reason}"))).toBe(false);

    // `onChildCrash` launches its teardown fire-and-forget, so returning here
    // would leave it unwinding into the next test, where its records land
    // after that test's `reset` and are indistinguishable from the next
    // test's own. Await this teardown's completion so every record it emits
    // belongs to the test that caused it.
    await logs.waitForRecord(
      'supervisor shutdown complete (control channel received non-JSON line: JSON Parse error: Unexpected identifier "not"',
    );
  });

  test("a pre-ready channel crash does not fire onSelfTerminate", async () => {
    const selfTerminations: {
      phase: "stopped" | "crash-looping";
      reason: string;
    }[] = [];
    const seam = await bootSupervisorToReady({
      prefix: "crash-starting-noselfterm-",
      onSelfTerminate: (info) => selfTerminations.push(info),
    });

    // A non-JSON line before the ready handshake drives onChildCrash while the
    // phase is still `starting`. That is the INITIAL spawn failing -- which the
    // deploy unwind owns -- not a self-termination of a registered deployment
    // the host must reclaim, so the sink must stay silent even though the
    // teardown lands in `stopped`.
    // The leading token is what the parse error quotes into the crash reason,
    // and the reason is what distinguishes one teardown's completion record
    // from another's. A token the sibling test does not use keeps the needle
    // below matched by this test's teardown alone.
    seam.childToSupervisor.inject("noselfterm-json{{{");
    await expect(seam.spawnPromise).rejects.toThrow();

    // The rejection above does not license asserting silence: `onChildCrash`
    // launches its teardown fire-and-forget, so the rejection can arrive
    // while that teardown is still unwinding. Wait for the teardown's own
    // completion record instead. `shutdownInternal` fires the
    // `onSelfTerminate` sink and then logs this line in the same synchronous
    // block, sink first, with no await between them -- so the record is a
    // happens-after: had the sink been going to fire for this teardown, it
    // already did.
    //
    // The needle carries the crash's own reason because the failed spawn
    // handshake runs a second, independent `shutdownInternal` and logs the
    // same line under `spawn failed during startup`. That one is awaited
    // before `spawnPromise` rejects, so a needle matching either would be
    // satisfied by the wrong teardown and barrier nothing.
    await logs.waitForRecord(
      'supervisor shutdown complete (control channel received non-JSON line: JSON Parse error: Unexpected identifier "noselfterm"',
    );

    // The sink fires only when `selfTerminated` is set, and `onChildCrash`
    // derives that from an allowlist admitting `recycling` alone. This crash
    // lands in `starting` -- the INITIAL spawn failing, which the deploy
    // unwind owns, not a self-termination of a registered deployment the host
    // must reclaim. That allowlist is what this test pins.
    expect(selfTerminations).toEqual([]);
  });
});
