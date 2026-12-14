// One delivery of a loop-body signal is one blob on the parent log and one
// blob on the iteration log, whether it lands after the relay wait is
// subscribed or while that wait is still buffered.
//
// Both channels are host channels with `readState: () => emptyState(runId)`,
// the production reader. An in-memory channel never appends, so it hides the
// second blob this file exists to count.

import { afterAll, beforeAll, expect, test } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { createDefaultDirectorRegistry } from "@intx/agent";
import { generateKeyPair } from "@intx/crypto";
import { createRepoStore } from "@intx/hub-sessions";
import type {
  AuthorizeFn,
  KindHandler,
  Principal,
  RepoId,
  ValidatePushResult,
} from "@intx/hub-sessions";
import type { KeyPair } from "@intx/types/key-pair";
import {
  createTerminalChildHandle,
  action,
  awaitSignal,
  createInMemoryBlobSubstrate,
  createInMemoryScheduler,
  createNoopDrainController,
  defineWorkflow,
  emptyState,
  enumerateInlineLoopBodies,
  loop,
  loopBodyRunId,
  type ActionInvoker,
  type LoopFn,
  type WorkflowEvent,
  type WorkflowRuntimeEnv,
} from "@intx/workflow";
import {
  bufferedEvents,
  createLoopIterationHandle,
  dropChain,
  runtimeRun,
  whenRunNextBuffers,
} from "@intx/workflow/runtime";

import { createWorkflowRunRepoStore } from "../adapters/repo-store";
import {
  createWorkflowHostSignalChannel,
  type SignalChannelHandle,
} from "./signal-channel";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

const REF = "refs/heads/main";
const PAYLOAD = { done: true };
const SIGNAL_ID = "sig-go";

const tempDirs: string[] = [];

async function makeTempDir(prefix: string): Promise<string> {
  const dir = await fs.promises.mkdtemp(path.join(os.tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

let signingKey: KeyPair;

beforeAll(async () => {
  signingKey = await generateKeyPair();
});

afterAll(async () => {
  for (const dir of tempDirs.splice(0)) {
    await fs.promises.rm(dir, { recursive: true, force: true }).catch(() => {
      /* best effort */
    });
  }
});

const allowAll: AuthorizeFn = () => ({ allowed: true });
const principal: Principal = { kind: "test" };

function permissiveHandler(directoryPrefix: string): KindHandler {
  return {
    kind: "skill",
    directoryPrefix,
    validatePush(): ValidatePushResult {
      return { ok: true };
    },
    onRefUpdated() {
      /* no-op */
    },
  };
}

const parentDef = defineWorkflow({
  id: "loop-signal-parent",
  trigger: { type: "manual" },
  steps: {
    rework: loop({
      body: defineWorkflow({
        id: "loop-signal-body",
        trigger: { type: "manual" },
        steps: { hold: awaitSignal({ name: "go" }) },
      }),
      while: "cont",
      carry: "thread",
      maxIterations: 3,
      onExhausted: "escalate",
    }),
    escalate: action({ handler: "escalate", after: ["rework"] }),
  },
});

const loopFns = (ref: string): LoopFn => {
  if (ref === "cont") return () => false;
  if (ref === "thread") return () => null;
  throw new Error(`unknown loop fn ${ref}`);
};

type SignalReceivedEvent = Extract<WorkflowEvent, { kind: "SignalReceived" }>;

function receivedWithId(
  events: readonly WorkflowEvent[],
  signalId: string,
): SignalReceivedEvent[] {
  return events.filter(
    (event): event is SignalReceivedEvent =>
      event.kind === "SignalReceived" && event.signalId === signalId,
  );
}

function loopOutcome(outputs: Record<string, unknown>): string {
  const rework = outputs.rework;
  if (
    typeof rework === "object" &&
    rework !== null &&
    "outcome" in rework &&
    typeof rework.outcome === "string"
  ) {
    return rework.outcome;
  }
  throw new Error("loop output missing outcome");
}

async function runLoopDelivery(deliverAt: "buffered" | "subscribed"): Promise<{
  terminalStatus: string;
  outcome: string;
  escalated: number;
  parentSignals: SignalReceivedEvent[];
  iterationSignals: SignalReceivedEvent[];
}> {
  const prefix = `loop-sig-${deliverAt}`;
  const dataDir = await makeTempDir(prefix);
  const substrate = createRepoStore({
    runtime: createNodeStorageRuntime(),
    dataDir,
    signingKey,
    handlers: { skill: permissiveHandler(prefix) },
    authorize: allowAll,
  });
  const repoId: RepoId = { kind: "skill", id: prefix };
  const runtimeStore = createWorkflowRunRepoStore({
    substrate,
    repoId,
    principal,
    ref: REF,
  });
  const runId = `${prefix}-run`;
  const channels: SignalChannelHandle[] = [];
  const hostChannel = (channelRunId: string): SignalChannelHandle => {
    const channel = createWorkflowHostSignalChannel({
      repoStore: substrate,
      runtimeStore,
      principal,
      repoId,
      ref: REF,
      runId: channelRunId,
      readState: () => emptyState(channelRunId),
      newId: () => "generated-signal",
      clock: () => new Date("2026-01-01T00:00:00.000Z"),
    });
    channels.push(channel);
    return channel;
  };

  const parent = hostChannel(runId);
  const subscribed = Promise.withResolvers<"subscribed">();
  const escalated: string[] = [];
  const invokeAction: ActionInvoker = async ({ handler }) => {
    if (handler === "escalate") {
      escalated.push(handler);
      return { output: "escalated" };
    }
    throw new Error(`unknown handler ${handler}`);
  };
  const bodies = new Map(
    enumerateInlineLoopBodies(parentDef).map((body) => [
      body.ref,
      body.definition,
    ]),
  );
  const clock = (): Date => new Date("2026-01-01T00:00:00.000Z");
  const env: WorkflowRuntimeEnv = {
    repoStore: runtimeStore,
    scheduler: createInMemoryScheduler({ repoStore: runtimeStore, clock }),
    signalChannel: {
      deliver: (...args) => parent.deliver(...args),
      awaitNext(name, ...args) {
        const pending = parent.awaitNext(name, ...args);
        if (name === "go") subscribed.resolve("subscribed");
        return pending;
      },
    },
    blobs: createInMemoryBlobSubstrate(),
    directors: createDefaultDirectorRegistry(),
    authorize: async () => ({
      effect: "allow",
      matchingGrants: [],
      resolvedBy: null,
    }),
    invokeStep: () => {
      throw new Error("loop signal delivery: invokeStep must not be called");
    },
    invokeAction,
    spawnChild: async () => createTerminalChildHandle("completed"),
    clock,
    newId: (prefix) => `${prefix}-id`,
    drain: createNoopDrainController(parentDef),
    hasUpstreamSignalResolver: true,
    loopFns,
  };
  env.spawnLoopIteration = async ({
    definitionRef,
    childRunId,
    input,
    depth,
    maxChildSpawnDepth,
    stepPathPrefix,
    signal,
    resumeFromEvents,
  }) => {
    const definition = bodies.get(definitionRef);
    if (definition === undefined) {
      throw new Error(
        `loop iteration ${definitionRef} has no lifted body definition`,
      );
    }
    const channel = hostChannel(childRunId);
    return createLoopIterationHandle(env, {
      definition,
      childRunId,
      input,
      depth,
      maxChildSpawnDepth,
      stepPathPrefix,
      ...(resumeFromEvents !== undefined ? { resumeFromEvents } : {}),
      signal,
      signalChannel: channel,
      cleanup: () => channel.stop(),
    });
  };

  const abort = new AbortController();
  const run = runtimeRun(parentDef, env, { runId, localAbort: abort.signal });
  try {
    // The parent flushes the relay before subscribing. Once it subscribes,
    // a delivery can no longer exercise the buffered case.
    for (;;) {
      const next = await Promise.race([
        run.complete,
        subscribed.promise,
        ...(deliverAt === "buffered" ? [whenRunNextBuffers(env, runId)] : []),
      ]);
      if (next === "subscribed") {
        if (deliverAt === "buffered") {
          throw new Error(
            'missed the buffered relay wait for "go" before rework subscribed',
          );
        }
        break;
      }
      if (next !== undefined) {
        throw new Error(
          `run ${runId} ended before the ${deliverAt} relay wait`,
        );
      }
      const waiting = bufferedEvents(env, runId).some(
        (event) =>
          event.kind === "SignalAwaited" &&
          event.parkKind === "signal-relay" &&
          event.signalName === "go" &&
          event.stepId === "rework",
      );
      if (waiting) break;
    }
    await parent.deliver("go", PAYLOAD, SIGNAL_ID);
    const result = await run.complete;
    const iterationId = loopBodyRunId(runId, "rework", 0);
    const parentLog = await runtimeStore.read(runId);
    const iterationLog = await runtimeStore.read(iterationId);
    return {
      terminalStatus: result.terminalStatus,
      outcome: loopOutcome(result.outputs),
      escalated: escalated.length,
      parentSignals: receivedWithId(parentLog, SIGNAL_ID),
      iterationSignals: receivedWithId(iterationLog, SIGNAL_ID),
    };
  } finally {
    abort.abort();
    await run.complete.catch(() => undefined);
    dropChain(env, runId);
    dropChain(env, loopBodyRunId(runId, "rework", 0));
    await Promise.all(channels.map((channel) => channel.stop()));
  }
}

function expectOneDelivery(result: {
  terminalStatus: string;
  outcome: string;
  escalated: number;
  parentSignals: SignalReceivedEvent[];
  iterationSignals: SignalReceivedEvent[];
}): void {
  expect(result.terminalStatus).toBe("completed");
  expect(result.outcome).toBe("converged");
  expect(result.escalated).toBe(0);
  expect(result.parentSignals).toHaveLength(1);
  expect(result.iterationSignals).toHaveLength(1);
  expect(result.parentSignals[0]?.payload).toEqual(PAYLOAD);
  expect(result.iterationSignals[0]?.payload).toEqual(PAYLOAD);
}

test(
  "a signal delivered after the relay wait is subscribed is recorded once",
  async () => {
    const result = await runLoopDelivery("subscribed");
    expectOneDelivery(result);
  },
  { timeout: 20000 },
);

test(
  "a signal delivered while the relay wait is buffered is recorded once",
  async () => {
    const result = await runLoopDelivery("buffered");
    expectOneDelivery(result);
  },
  { timeout: 20000 },
);
