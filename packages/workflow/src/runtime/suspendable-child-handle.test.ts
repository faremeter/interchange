import { describe, expect, test } from "bun:test";

import { createDefaultDirectorRegistry } from "@intx/agent";

import { action, awaitSignal, defineWorkflow } from "../definition/index";
import {
  createInMemoryBlobSubstrate,
  createInMemoryRepoStore,
  createInMemoryScheduler,
  createInMemorySignalChannel,
} from "../runlocal/index";
import {
  beginWork,
  isQuiet,
  isTearingDown,
  isWorking,
  waitIdle,
  whenQuiet,
  whenTornDown,
} from "./activity";
import { createNoopDrainController } from "./drain";
import type {
  SuspendableChildHandle,
  SuspendableChildSettlement,
  WorkflowRuntimeEnv,
} from "./env";
import { WorkflowHostStoppedError } from "./errors";
import {
  createSuspendableChildHandle,
  createTerminalChildHandle,
} from "./suspendable-child-handle";

const noWake = (): void => undefined;

const body = defineWorkflow({
  id: "settle-body",
  trigger: { type: "manual" },
  steps: { touch: action({ handler: "touch" }) },
});

function bodyEnv(): WorkflowRuntimeEnv {
  const repoStore = createInMemoryRepoStore();
  const clock = (): Date => new Date(0);
  return {
    repoStore,
    scheduler: createInMemoryScheduler({ repoStore, clock }),
    signalChannel: createInMemorySignalChannel(),
    blobs: createInMemoryBlobSubstrate(),
    directors: createDefaultDirectorRegistry(),
    authorize: async () => ({
      effect: "allow",
      matchingGrants: [],
      resolvedBy: null,
    }),
    invokeStep: async () => ({ output: null }),
    invokeAction: async () => ({ output: "done" }),
    spawnChild: async () => createTerminalChildHandle("completed"),
    clock,
    newId: (prefix) => `${prefix}-0`,
    drain: createNoopDrainController(body),
    hasUpstreamSignalResolver: true,
  };
}

describe("createTerminalChildHandle", () => {
  test("next returns the same terminal on every call", async () => {
    const handle = createTerminalChildHandle("failed");
    const first = await handle.next(noWake);
    const second = await handle.next(noWake);
    expect(first).toEqual({ kind: "terminal", terminalStatus: "failed" });
    expect(second).toBe(first);
  });

  test("resume and deliverSignal reject because the child has settled", async () => {
    const handle = createTerminalChildHandle("completed");
    await expect(
      handle.resume("corr", { outcome: "approved" }),
    ).rejects.toThrow(/already settled completed/);
    await expect(handle.deliverSignal("go", null, "sig-1")).rejects.toThrow(
      /already settled completed/,
    );
  });
});

describe("createSuspendableChildHandle", () => {
  const waits: [
    string,
    (handle: SuspendableChildHandle, onWake: () => void) => Promise<unknown>,
  ][] = [
    ["next", (handle, onWake) => handle.next(onWake)],
    [
      "re-arm wait",
      (handle, onWake) =>
        handle.whenSignalAwaiter?.("go", onWake) ?? Promise.resolve(),
    ],
  ];
  for (const [name, wait] of waits) {
    // The body has stopped counting as work, and its handle has not seen
    // the result yet.
    test(`a ${name} that starts as the body ends counts as working`, async () => {
      if (!isQuiet())
        throw new Error("an earlier test left work or a delivery running");
      const handle = createSuspendableChildHandle(bodyEnv(), {
        definition: body,
        childRunId: "settle-child",
        input: null,
        depth: 0,
        maxChildSpawnDepth: 32,
        stepPathPrefix: [],
        signal: new AbortController().signal,
      });
      const working = await whenQuiet().then(() => {
        const endParent = beginWork();
        void waitIdle((resume) => wait(handle, resume))
          .catch(() => undefined)
          .finally(endParent);
        return isWorking();
      });
      expect(working).toBe(true);
    });
  }

  const gated = defineWorkflow({
    id: "gated-body",
    trigger: { type: "manual" },
    steps: { gate: awaitSignal({ name: "go" }) },
  });

  // A body parked on `go`, which ends once it gets that signal.
  async function parkedBody(env = bodyEnv()) {
    if (!isQuiet())
      throw new Error("an earlier test left work or a delivery running");
    const stop = new AbortController();
    const handle = createSuspendableChildHandle(env, {
      definition: gated,
      childRunId: "gated-child",
      input: null,
      depth: 0,
      maxChildSpawnDepth: 32,
      stepPathPrefix: [],
      signal: stop.signal,
    });
    await handle.next(noWake);
    await whenQuiet();
    return { handle, stop };
  }

  const waitsUnderWay: [
    string,
    (handle: SuspendableChildHandle, onWake: () => void) => Promise<unknown>,
  ][] = [
    [
      "re-arm wait",
      (handle, onWake) =>
        handle.whenSignalAwaiter?.("later", onWake) ?? Promise.resolve(),
    ],
  ];
  for (const [name, wait] of waitsUnderWay) {
    test(`a ${name} under way counts as working before the body that ended stops counting`, async () => {
      const { handle, stop } = await parkedBody();
      let parentDone = false;
      const endParent = beginWork();
      void waitIdle((resume) => wait(handle, resume))
        .catch(() => undefined)
        .finally(() => {
          parentDone = true;
          endParent();
        });

      await handle.deliverSignal("go", null, "sig-1");
      await whenQuiet();
      expect(parentDone).toBe(true);
      stop.abort();
    });
  }

  test("a park watch keeps the process from looking quiet while it reads the body's log", async () => {
    const env = bodyEnv();
    const inner = env.repoStore;
    const reached = Promise.withResolvers<undefined>();
    const release = Promise.withResolvers<undefined>();
    let holding = false;
    env.repoStore = {
      ...inner,
      read: async (runId) => {
        if (holding) {
          holding = false;
          reached.resolve(undefined);
          await release.promise;
        }
        return inner.read(runId);
      },
    };
    const { handle, stop } = await parkedBody(env);
    const endParent = beginWork();
    holding = true;
    const watching = waitIdle<unknown>((resume) =>
      handle.waitForParkRelease("go", stop.signal, resume),
    )
      .catch(() => undefined)
      .finally(endParent);
    await reached.promise;
    expect(isQuiet()).toBe(false);

    stop.abort();
    release.resolve(undefined);
    await watching;
    await whenQuiet();
  });

  test("terminal settlement does not wait for async cleanup before waking next", async () => {
    const cleanupStarted = Promise.withResolvers<SuspendableChildSettlement>();
    const releaseCleanup = Promise.withResolvers<undefined>();
    const handle = createSuspendableChildHandle(bodyEnv(), {
      definition: body,
      childRunId: "terminal-cleanup-child",
      input: null,
      depth: 0,
      maxChildSpawnDepth: 32,
      stepPathPrefix: [],
      signal: new AbortController().signal,
      cleanup: async (settlement) => {
        cleanupStarted.resolve(settlement);
        await releaseCleanup.promise;
      },
    });

    const outcome = await handle.next(noWake);
    expect(outcome).toEqual({ kind: "terminal", terminalStatus: "completed" });
    expect(await cleanupStarted.promise).toEqual({
      kind: "terminal",
      terminalStatus: "completed",
    });
    releaseCleanup.resolve(undefined);
    await whenQuiet();
  });

  test("a terminal cleanup counts as teardown after the body is quiet until it settles", async () => {
    await whenTornDown();
    const releaseCleanup = Promise.withResolvers<undefined>();
    const handle = createSuspendableChildHandle(bodyEnv(), {
      definition: body,
      childRunId: "terminal-teardown-child",
      input: null,
      depth: 0,
      maxChildSpawnDepth: 32,
      stepPathPrefix: [],
      signal: new AbortController().signal,
      cleanup: async () => {
        await releaseCleanup.promise;
      },
    });
    try {
      expect(await handle.next(noWake)).toEqual({
        kind: "terminal",
        terminalStatus: "completed",
      });
      await whenQuiet();
      expect(isTearingDown()).toBe(true);
      const stop = new AbortController();
      const waiting = whenTornDown(stop.signal);
      stop.abort(new Error("stop waiting"));
      await expect(waiting).rejects.toThrow("stop waiting");
    } finally {
      releaseCleanup.resolve(undefined);
    }
    await whenTornDown();
    expect(isTearingDown()).toBe(false);
  });

  test("uncommitted host-stop settlement waits for cleanup before waking next", async () => {
    const hostStop = new AbortController();
    const cleanupStarted = Promise.withResolvers<SuspendableChildSettlement>();
    const releaseCleanup = Promise.withResolvers<undefined>();
    let cleanupDone = false;
    const handle = createSuspendableChildHandle(
      { ...bodyEnv(), hostStop: hostStop.signal },
      {
        definition: gated,
        childRunId: "uncommitted-cleanup-child",
        input: null,
        depth: 0,
        maxChildSpawnDepth: 32,
        stepPathPrefix: [],
        signal: new AbortController().signal,
        cleanup: async (settlement) => {
          cleanupStarted.resolve(settlement);
          await releaseCleanup.promise;
          cleanupDone = true;
        },
      },
    );

    const park = await handle.next(noWake);
    expect(park).toEqual({ kind: "signal-park", name: "go" });
    await whenQuiet();

    const nextPromise = handle.next(noWake).then(
      () => ({ cause: null as unknown, cleanupDoneAtNext: cleanupDone }),
      (cause: unknown) => ({ cause, cleanupDoneAtNext: cleanupDone }),
    );

    hostStop.abort();
    expect(await cleanupStarted.promise).toEqual({ kind: "uncommitted" });

    releaseCleanup.resolve(undefined);
    const { cause, cleanupDoneAtNext } = await nextPromise;
    expect(cleanupDoneAtNext).toBe(true);
    expect(cause).toBeInstanceOf(WorkflowHostStoppedError);
    await whenQuiet();
  });

  test("uncommitted host-stop waits for cleanup even when next is called after cleanup starts", async () => {
    const hostStop = new AbortController();
    const cleanupStarted = Promise.withResolvers<SuspendableChildSettlement>();
    const releaseCleanup = Promise.withResolvers<undefined>();
    let cleanupDone = false;
    const handle = createSuspendableChildHandle(
      { ...bodyEnv(), hostStop: hostStop.signal },
      {
        definition: gated,
        childRunId: "uncommitted-late-next-child",
        input: null,
        depth: 0,
        maxChildSpawnDepth: 32,
        stepPathPrefix: [],
        signal: new AbortController().signal,
        cleanup: async (settlement) => {
          cleanupStarted.resolve(settlement);
          await releaseCleanup.promise;
          cleanupDone = true;
        },
      },
    );

    const park = await handle.next(noWake);
    expect(park).toEqual({ kind: "signal-park", name: "go" });
    await whenQuiet();

    hostStop.abort();
    expect(await cleanupStarted.promise).toEqual({ kind: "uncommitted" });

    // During cleanup, readParkRelease must not report the failed/stopped body
    // as open, while next() still waits for cleanup to finish.
    await expect(handle.readParkRelease("go")).rejects.toBeInstanceOf(
      WorkflowHostStoppedError,
    );

    // Call next() only once cleanup is already running (the waitChildDetached path).
    const nextPromise = handle.next(noWake).then(
      () => ({ cause: null as unknown, cleanupDoneAtNext: cleanupDone }),
      (cause: unknown) => ({ cause, cleanupDoneAtNext: cleanupDone }),
    );

    releaseCleanup.resolve(undefined);
    const { cause, cleanupDoneAtNext } = await nextPromise;
    expect(cleanupDoneAtNext).toBe(true);
    expect(cause).toBeInstanceOf(WorkflowHostStoppedError);
    await whenQuiet();
  });
});
