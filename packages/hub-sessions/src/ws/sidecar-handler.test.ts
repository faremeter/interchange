import {
  describe,
  expect,
  test,
  beforeAll,
  afterAll,
  beforeEach,
} from "bun:test";

import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";
import { configureSync, getConfig } from "@intx/log";
import {
  DEFAULT_SIDECAR_CAPACITY,
  MAX_CACHED_SENDER_ADDRESSES_FRAME,
} from "@intx/types/sidecar";
import { waitUntil } from "@intx/types/testing";

import {
  createSidecarRouter,
  MAX_RESYNC_SENDER_ADDRESSES,
} from "./sidecar-handler";
import { type SidecarAuthIdentity } from "./sidecar-contracts";
import { type WsHandle } from "./pending-tracker";
import { permitAllMailSend } from "../testing";
import type { SidecarLookups } from "./sidecar-events";
import {
  deployReply,
  helloFrame,
  liveIncarnations,
  sidecarAuth,
  TEST_WORKFLOW,
} from "./sidecar-handler.test-helpers";

const identity: Extract<SidecarAuthIdentity, { kind: "allocated" }> = {
  kind: "allocated",
  sidecarId: "sc-allocated",
  allocationId: "alloc-1",
  tenantId: "tenant-1",
  anchorRunId: "run-anchor",
  workflowRunAddress: "workflow@exclusive",
  generation: 1,
};

const target = { allocationId: identity.allocationId, generation: 1 };
const config = {
  sessionId: "ses-exclusive",
  agentAddress: identity.workflowRunAddress,
  sources: [
    {
      id: "anthropic:test",
      provider: "anthropic",
      baseURL: "https://api.example.test",
      credentialId: "test-credential",
      model: "test",
    },
  ],
  defaultSource: "anthropic:test",
};

function createMockWs(): WsHandle & { sent: string[]; closed: boolean } {
  return {
    sent: [],
    closed: false,
    send(data: string) {
      this.sent.push(data);
    },
    close() {
      this.closed = true;
    },
  };
}

function lastFrame(
  ws: ReturnType<typeof createMockWs>,
): Record<string, unknown> {
  const raw = ws.sent.at(-1);
  if (raw === undefined) throw new Error("No frame was sent");
  return JSON.parse(raw);
}

async function tick(): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, 0));
}

function createAllocatedRouter(
  overrides: Partial<Extract<SidecarAuthIdentity, { kind: "allocated" }>> = {},
) {
  const resolved = { ...identity, ...overrides };
  const router = createSidecarRouter({
    withExecutableWorkflowRun: async (_target, send) => send(),
    ...sidecarAuth(() => [resolved]),
    validateSidecarIdentity: async () => true,
    requestTimeoutMs: 500,
    mailAckRetryIntervalMs: 10_000,
  });
  router.fenceAllocation(resolved.allocationId, resolved.generation);
  return router;
}

function createSenderKeyRouter(
  resolveSenderKeyStrict: (address: string) => Promise<string | null>,
) {
  const router = createSidecarRouter({
    withExecutableWorkflowRun: async (_target, send) => send(),
    ...sidecarAuth(() => [identity]),
    validateSidecarIdentity: async () => true,
    requestTimeoutMs: 500,
    lookups: { resolveSenderKeyStrict },
  });
  router.fenceAllocation(identity.allocationId, identity.generation);
  return router;
}

// Connect the test sidecar, reporting a live incarnation of each address at
// the test allocation's generation.
async function connect(
  router: ReturnType<typeof createSidecarRouter>,
  agentAddresses: string[] = [],
  handshake: {
    cachedSenderAddresses?: string[];
  } = {},
) {
  const ws = createMockWs();
  router.handleOpen(ws);
  router.handleMessage(
    ws,
    JSON.stringify({
      type: "hello",
      sidecarId: identity.sidecarId,
      token: "token",
      capacity: DEFAULT_SIDECAR_CAPACITY,
      incarnations: agentAddresses.map((address) => ({
        address,
        generation: identity.generation,
        state: "live",
      })),
      ...(handshake.cachedSenderAddresses !== undefined
        ? { cachedSenderAddresses: handshake.cachedSenderAddresses }
        : {}),
    }),
  );
  await tick();
  return ws;
}

function framesOf(
  ws: ReturnType<typeof createMockWs>,
  type: string,
): Record<string, unknown>[] {
  return ws.sent
    .map((raw): Record<string, unknown> => JSON.parse(raw))
    .filter((frame) => frame.type === type);
}

// Carries no attempt bound: a frame that never arrives is a hang for the lane
// timeout to fail, not a race against a fixed number of event-loop turns.
async function waitForFrame(
  ws: ReturnType<typeof createMockWs>,
  predicate: (frame: Record<string, unknown>) => boolean,
): Promise<Record<string, unknown>> {
  for (;;) {
    for (const raw of ws.sent) {
      const frame: Record<string, unknown> = JSON.parse(raw);
      if (predicate(frame)) return frame;
    }
    await tick();
  }
}

describe("SidecarRouter allocation routing", () => {
  test("does not attach an allocation generation that is not fenced", async () => {
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...sidecarAuth(() => [identity]),
      validateSidecarIdentity: async () => true,
    });
    const ws = await connect(router);

    expect(ws.closed).toBe(false);
    expect(router.getConnectedSidecars()).toEqual([identity.sidecarId]);
    expect(
      router.holdsAllocatedBinding({
        allocationId: identity.allocationId,
        generation: identity.generation,
      }),
    ).toBe(false);
    expect(lastFrame(ws)).toEqual({ type: "welcome", routed: [], refTips: {} });
  });

  test("disconnects a sidecar without waiting for the frames queued on it", async () => {
    const stuck = Promise.withResolvers<readonly SidecarAuthIdentity[]>();
    let reads = 0;
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      authenticateSidecar: async ({ sidecarId }) => ({ sidecarId }),
      resolveSidecarBindings: async () => {
        reads += 1;
        return reads === 1 ? [identity] : stuck.promise;
      },
      validateSidecarIdentity: async () => true,
    });
    router.fenceAllocation(identity.allocationId, identity.generation);
    const ws = await connect(router, [identity.workflowRunAddress]);
    expect(router.holdsAllocatedBinding(target)).toBe(true);
    const sync = router.syncSidecar(identity.sidecarId);
    await waitUntil(() => reads === 2);

    router.disconnectSidecar(identity.sidecarId);

    expect(ws.closed).toBe(true);
    expect(router.getConnectedSidecars()).toEqual([]);
    expect(router.holdsAllocatedBinding(target)).toBe(false);
    stuck.resolve([identity]);
    await sync;
    expect(router.holdsAllocatedBinding(target)).toBe(false);
  });

  test("disconnects both sockets of a sidecar that is registering again", async () => {
    const stuck = Promise.withResolvers<readonly SidecarAuthIdentity[]>();
    let reads = 0;
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      authenticateSidecar: async ({ sidecarId }) => ({ sidecarId }),
      resolveSidecarBindings: async () => {
        reads += 1;
        return reads === 1 ? [identity] : stuck.promise;
      },
      validateSidecarIdentity: async () => true,
    });
    router.fenceAllocation(identity.allocationId, identity.generation);
    const first = await connect(router, [identity.workflowRunAddress]);
    const second = await connect(router, [identity.workflowRunAddress]);
    await waitUntil(() => reads === 2);

    router.disconnectSidecar(identity.sidecarId);

    expect(first.closed).toBe(true);
    expect(second.closed).toBe(true);
    expect(router.getConnectedSidecars()).toEqual([]);
    expect(router.holdsAllocatedBinding(target)).toBe(false);
    stuck.resolve([identity]);
    await tick();
    expect(router.getConnectedSidecars()).toEqual([]);
    expect(router.holdsAllocatedBinding(target)).toBe(false);
    expect(framesOf(second, "welcome")).toEqual([]);
  });

  test("undeploys what a retired sidecar reports and closes its handshake", async () => {
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      authenticateSidecar: async ({ sidecarId }) => ({
        sidecarId,
        retired: true,
      }),
      resolveSidecarBindings: async () => [],
      validateSidecarIdentity: async () => true,
    });
    const ws = await connect(router, [identity.workflowRunAddress]);

    expect(ws.closed).toBe(true);
    expect(router.getConnectedSidecars()).toEqual([]);
    expect(framesOf(ws, "agent.undeploy")).toMatchObject([
      {
        agentAddress: identity.workflowRunAddress,
        generation: identity.generation,
      },
    ]);
    expect(framesOf(ws, "welcome")).toEqual([]);
  });

  test("routes only the allocation's own address", async () => {
    const router = createAllocatedRouter();
    const ws = await connect(router, [identity.workflowRunAddress]);

    expect(ws.closed).toBe(false);
    expect(router.getConnectedSidecars()).toEqual([identity.sidecarId]);
    expect(router.getRoutableAddresses()).toEqual([
      identity.workflowRunAddress,
    ]);

    const rogue = createAllocatedRouter();
    const rogueWs = await connect(rogue, ["other@tenant"]);
    expect(rogueWs.closed).toBe(false);
    expect(rogue.getRoutableAddresses()).toEqual([]);
    expect(framesOf(rogueWs, "agent.undeploy")).toEqual([
      {
        type: "agent.undeploy",
        requestId: expect.any(String),
        agentAddress: "other@tenant",
        generation: identity.generation,
        reason: "The Hub does not keep this incarnation on this sidecar",
      },
    ]);
    expect(lastFrame(rogueWs)).toEqual({
      type: "welcome",
      routed: [],
      refTips: {},
    });
  });

  test("reconciles credentials for newly routed run addresses", async () => {
    const resynced: string[] = [];
    const runAddress = "run_alloc1@exclusive";
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...sidecarAuth(() => [{ ...identity, workflowRunAddress: runAddress }]),
      validateSidecarIdentity: async () => true,
      requestTimeoutMs: 500,
      lookups: {
        resyncCredentials: (addr) => resynced.push(addr),
      },
    });
    router.fenceAllocation(identity.allocationId, identity.generation);
    const ws = await connect(router, [runAddress]);

    expect(ws.closed).toBe(false);
    expect(resynced).toEqual([runAddress]);
  });

  test("welcomes once routes are settled and keeps the socket when the rest of registration fails", async () => {
    const runAddress = "run_alloc1@exclusive";
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...sidecarAuth(() => [{ ...identity, workflowRunAddress: runAddress }]),
      validateSidecarIdentity: async () => true,
      requestTimeoutMs: 500,
      lookups: {
        resyncCredentials: () => {
          throw new Error("credential store unavailable");
        },
      },
    });
    router.fenceAllocation(identity.allocationId, identity.generation);
    const ws = await connect(router, [runAddress]);

    expect(ws.sent.map((raw) => JSON.parse(raw))).toContainEqual({
      type: "welcome",
      routed: [{ address: runAddress, generation: identity.generation }],
      refTips: { [runAddress]: {} },
    });
    expect(ws.closed).toBe(false);
    expect(router.getRoutableAddresses()).toEqual([runAddress]);
  });

  test("closes the socket when registration fails before its welcome", async () => {
    const router = createAllocatedRouter();
    const ws = createMockWs();
    const send = ws.send.bind(ws);
    ws.send = (data: string) => {
      if (data.includes('"welcome"')) throw new Error("socket write failed");
      send(data);
    };
    router.handleOpen(ws);
    router.handleMessage(
      ws,
      JSON.stringify({
        type: "hello",
        sidecarId: identity.sidecarId,
        token: "token",
        capacity: DEFAULT_SIDECAR_CAPACITY,
        incarnations: [],
      }),
    );
    await tick();

    expect(ws.closed).toBe(true);
  });

  test("closes the socket on a hello it cannot parse", async () => {
    const router = createAllocatedRouter();
    const ws = createMockWs();
    router.handleOpen(ws);
    router.handleMessage(
      ws,
      JSON.stringify({
        type: "hello",
        sidecarId: identity.sidecarId,
        token: "token",
        capacity: DEFAULT_SIDECAR_CAPACITY,
        incarnations: [
          {
            address: identity.workflowRunAddress,
            generation: -1,
            state: "live",
          },
        ],
      }),
    );
    await tick();

    expect(ws.closed).toBe(true);
    expect(ws.sent).toEqual([]);
  });

  test("closes the socket on a hello that names an address twice, routing and undeploying nothing", async () => {
    const router = createAllocatedRouter();
    const ws = createMockWs();
    router.handleOpen(ws);
    router.handleMessage(
      ws,
      JSON.stringify({
        type: "hello",
        sidecarId: identity.sidecarId,
        token: "token",
        capacity: DEFAULT_SIDECAR_CAPACITY,
        incarnations: [
          {
            address: identity.workflowRunAddress,
            generation: identity.generation,
            state: "live",
          },
          {
            address: identity.workflowRunAddress,
            generation: identity.generation,
            state: "live",
          },
        ],
      }),
    );
    await tick();

    expect(ws.closed).toBe(true);
    expect(ws.sent).toEqual([]);
    expect(router.getRoutableAddresses()).toEqual([]);
  });

  test("pushes a sender-key refresh for each reported cached sender", async () => {
    const key = "ab".repeat(32);
    const resolved: string[] = [];
    const router = createSenderKeyRouter((address) => {
      resolved.push(address);
      return Promise.resolve(address === "usr_alice@exclusive" ? key : null);
    });
    const ws = await connect(router, [], {
      cachedSenderAddresses: ["usr_alice@exclusive"],
    });

    const frame = await waitForFrame(
      ws,
      (f) => f.type === "sender.key.refresh",
    );
    expect(frame).toEqual({
      type: "sender.key.refresh",
      address: "usr_alice@exclusive",
      publicKey: key,
    });
    expect(resolved).toEqual(["usr_alice@exclusive"]);
  });

  test("pushes the refresh for a sidecar reporting an incarnation too", async () => {
    const key = "cd".repeat(32);
    const router = createSenderKeyRouter(() => Promise.resolve(key));
    const ws = await connect(router, [identity.workflowRunAddress], {
      cachedSenderAddresses: ["usr_carol@exclusive"],
    });

    const frame = await waitForFrame(
      ws,
      (f) => f.type === "sender.key.refresh",
    );
    expect(frame.address).toBe("usr_carol@exclusive");
    expect(frame.publicKey).toBe(key);
  });

  test("evicts a reported sender that resolves to no key", async () => {
    // A CONFIRMED null from the strict resolver is a deleted sender: the hub
    // pushes an evict so the sidecar drops the stale key, rather than the old
    // no-op-skip that left the revoked key cached forever.
    const resolved: string[] = [];
    const router = createSenderKeyRouter((address) => {
      resolved.push(address);
      return Promise.resolve(null);
    });
    const ws = await connect(router, [], {
      cachedSenderAddresses: ["usr_ghost@exclusive"],
    });

    const frame = await waitForFrame(ws, (f) => f.type === "sender.key.evict");
    expect(frame).toEqual({
      type: "sender.key.evict",
      address: "usr_ghost@exclusive",
    });
    expect(resolved).toEqual(["usr_ghost@exclusive"]);
    const refreshes = ws.sent
      .map((raw): Record<string, unknown> => JSON.parse(raw))
      .filter((f) => f.type === "sender.key.refresh");
    expect(refreshes).toEqual([]);
  });

  test("keeps the stale key (no evict) when resolution faults", async () => {
    // THE load-bearing distinction: a THROW is a transient/data fault, not a
    // deleted sender. Evicting a live key on a DB blip would be worse than
    // doing nothing, so a fault pushes NEITHER a refresh nor an evict -- the
    // sidecar keeps verifying against its cached key until the next reconnect.
    const resolved: string[] = [];
    const router = createSenderKeyRouter((address) => {
      resolved.push(address);
      return Promise.reject(new Error("simulated resolver fault"));
    });
    const ws = await connect(router, [], {
      cachedSenderAddresses: ["usr_faulty@exclusive"],
    });
    // Let the detached resync task run to completion.
    await tick();
    await tick();

    // The resolve was attempted, and neither a refresh nor an evict was pushed.
    expect(resolved).toEqual(["usr_faulty@exclusive"]);
    const reconciliations = ws.sent
      .map((raw): Record<string, unknown> => JSON.parse(raw))
      .filter(
        (f) => f.type === "sender.key.refresh" || f.type === "sender.key.evict",
      );
    expect(reconciliations).toEqual([]);
  });

  test("skips a run address in the report without resolving it", async () => {
    const key = "ef".repeat(32);
    const resolved: string[] = [];
    const router = createSenderKeyRouter((address) => {
      resolved.push(address);
      return Promise.resolve(key);
    });
    const ws = await connect(router, [], {
      cachedSenderAddresses: ["run_job1@exclusive", "usr_bob@exclusive"],
    });

    await waitForFrame(
      ws,
      (f) =>
        f.type === "sender.key.refresh" && f.address === "usr_bob@exclusive",
    );
    // The run address is filtered before resolution; only the user sender is
    // resolved and refreshed. The run address is never resolved and thus never
    // evicted -- its key reaches a receiver with its next mail.
    expect(resolved).toEqual(["usr_bob@exclusive"]);
    const reconciled = ws.sent
      .map((raw): Record<string, unknown> => JSON.parse(raw))
      .filter(
        (f) => f.type === "sender.key.refresh" || f.type === "sender.key.evict",
      )
      .map((f) => ({ type: f.type, address: f.address }));
    expect(reconciled).toEqual([
      { type: "sender.key.refresh", address: "usr_bob@exclusive" },
    ]);
  });

  test("deploys only through the exact allocation target", async () => {
    const router = createAllocatedRouter();
    const ws = await connect(router);
    const deployed = router.sendAgentDeployToAllocation(
      target,
      identity.workflowRunAddress,
      config,
      TEST_WORKFLOW,
    );
    await tick();
    expect(lastFrame(ws).type).toBe("agent.deploy");

    router.handleMessage(ws, deployReply(ws, { publicKey: "b".repeat(64) }));

    await expect(deployed).resolves.toEqual({ publicKey: "b".repeat(64) });
    await expect(
      router.sendAgentDeployToAllocation(
        { ...target, generation: 2 },
        identity.workflowRunAddress,
        config,
        TEST_WORKFLOW,
      ),
    ).rejects.toThrow("is not current");
  });

  test("does not deploy to a sidecar revoked while the deploy waited", async () => {
    let current = true;
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...sidecarAuth(() => [identity]),
      validateSidecarIdentity: async () => current,
      requestTimeoutMs: 500,
    });
    router.fenceAllocation(identity.allocationId, identity.generation);
    const ws = await connect(router);

    await expect(
      router.sendAgentDeployToAllocation(
        target,
        identity.workflowRunAddress,
        config,
        TEST_WORKFLOW,
        undefined,
        async () => {
          current = false;
        },
      ),
    ).rejects.toThrow("no longer current");
    expect(ws.sent.map((raw) => JSON.parse(raw).type)).not.toContain(
      "agent.deploy",
    );
  });

  test("restores workflow history without making the address routable", async () => {
    const router = createAllocatedRouter();
    const ws = await connect(router);
    const restored = router.sendWorkflowRunPackToAllocation(
      target,
      identity.workflowRunAddress,
      new Uint8Array([1, 2, 3]),
      "refs/heads/events",
      "d".repeat(40),
    );
    await tick();

    const frame = lastFrame(ws);
    expect(frame).toMatchObject({
      type: "repo.pack.done",
      agentAddress: identity.workflowRunAddress,
      repoId: workflowRunRepoIdForAddress(identity.workflowRunAddress),
    });
    expect(router.getRoutableAddresses()).toEqual([]);

    router.handleMessage(
      ws,
      JSON.stringify({
        type: "repo.pack.ack",
        agentAddress: identity.workflowRunAddress,
        repoId: frame.repoId,
        transferId: frame.transferId,
      }),
    );
    await expect(restored).resolves.toBeUndefined();
  });

  test("redelivers retained mail once when the generation reconnects", async () => {
    const router = createAllocatedRouter();
    const first = await connect(router, [identity.workflowRunAddress]);
    expect(
      await router.routeMail(
        identity.workflowRunAddress,
        "aGVsbG8=",
        "sender@example.test",
        "message-1",
      ),
    ).toBe(true);
    router.handleClose(first);

    const second = createMockWs();
    router.handleOpen(second);
    const reconnect = helloFrame(
      identity.sidecarId,
      liveIncarnations([identity.workflowRunAddress]),
    );
    router.handleMessage(second, reconnect);
    await tick();

    const count = () =>
      second.sent
        .map((raw) => JSON.parse(raw))
        .filter(
          (frame) =>
            frame.type === "mail.inbound" && frame.messageId === "message-1",
        ).length;
    expect(count()).toBe(1);
    router.handleMessage(second, reconnect);
    await tick();
    expect(count()).toBe(1);
  });

  test("delivers durable grants, mail, and signals to the exact generation", async () => {
    const router = createAllocatedRouter();
    const ws = await connect(router);
    const deployed = router.sendAgentDeployToAllocation(
      target,
      identity.workflowRunAddress,
      config,
      TEST_WORKFLOW,
    );
    await tick();
    router.handleMessage(ws, deployReply(ws, { publicKey: "b".repeat(64) }));
    await deployed;

    await router.sendWorkflowRunDispatchToAllocation(
      target,
      identity.workflowRunAddress,
      identity.workflowRunAddress,
      [],
      "cmF3LW1haWw=",
      "sender@example.test",
      "message-1",
    );
    expect(ws.sent.slice(-2).map((raw) => JSON.parse(raw).type)).toEqual([
      "run.grants",
      "mail.inbound",
    ]);

    await router.sendSignalDeliverToAllocation(target, {
      agentAddress: identity.workflowRunAddress,
      runId: identity.workflowRunAddress,
      signalName: "continue",
      signalId: "signal-1",
      payload: { approved: true },
      correlationId: "corr-1",
    });
    expect(lastFrame(ws)).toMatchObject({
      type: "signal.deliver",
      signalId: "signal-1",
      correlationId: "corr-1",
    });
  });

  test("a direct signal delivery keeps correlationId on the wire", async () => {
    const router = createAllocatedRouter();
    const ws = await connect(router, [identity.workflowRunAddress]);
    await router.sendSignalDeliver({
      agentAddress: identity.workflowRunAddress,
      runId: identity.workflowRunAddress,
      signalName: "go",
      signalId: "signal-name",
      payload: { ok: true },
    });
    await router.sendSignalDeliver({
      agentAddress: identity.workflowRunAddress,
      runId: identity.workflowRunAddress,
      signalName: "go",
      signalId: "signal-corr",
      payload: { ok: true },
      correlationId: "corr-1",
    });
    const signals = ws.sent.flatMap((raw) => {
      const parsed: unknown = JSON.parse(raw);
      if (typeof parsed !== "object" || parsed === null) return [];
      if (!("type" in parsed) || parsed.type !== "signal.deliver") return [];
      return [parsed];
    });
    expect(signals).toEqual([
      expect.objectContaining({
        type: "signal.deliver",
        signalId: "signal-name",
      }),
      expect.objectContaining({
        type: "signal.deliver",
        signalId: "signal-corr",
        correlationId: "corr-1",
      }),
    ]);
    expect(signals[0]).not.toHaveProperty("correlationId");
  });

  test("sends credential material only on an identity that is still current", async () => {
    let current = true;
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...sidecarAuth(() => [identity]),
      validateSidecarIdentity: async (_identity, use) =>
        use !== "routing" || current,
      requestTimeoutMs: 500,
    });
    router.fenceAllocation(identity.allocationId, identity.generation);
    const ws = await connect(router, [identity.workflowRunAddress]);
    const address = identity.workflowRunAddress;
    const material = {
      bindings: [],
      materials: [
        {
          credentialId: "cred-1",
          providerKey: "test",
          origin: "tenant",
          secret: "s3cret",
        },
      ],
    };
    const settled: Promise<unknown>[] = [];

    settled.push(
      router.sendCredentialsUpdate(address, material).catch(() => undefined),
    );
    await waitForFrame(ws, (frame) => frame.type === "credentials.update");

    current = false;
    settled.push(
      router
        .sendCredentialsUpdate(address, { bindings: [], materials: [] }, [
          "cred-1",
        ])
        .catch(() => undefined),
    );
    expect(framesOf(ws, "credentials.update")).toHaveLength(2);

    await expect(
      router.sendCredentialsUpdate(address, material),
    ).rejects.toThrow("no longer current");
    expect(framesOf(ws, "agent.undeploy")).toHaveLength(1);
    expect(framesOf(ws, "credentials.update")).toHaveLength(2);
    expect(router.getRoutableAddresses()).toEqual([]);
    await Promise.all(settled);
  });

  test("advancing the fence detaches and rejects the old generation", async () => {
    const router = createAllocatedRouter();
    const ws = await connect(router);
    router.fenceAllocation(identity.allocationId, 2);

    expect(ws.closed).toBe(false);
    expect(router.getRoutableAddresses()).toEqual([]);
    expect(await router.isAllocatedSidecarReady(target)).toBe(false);
  });
});

describe("SidecarRouter current grants on signals and triggers", () => {
  // The guard compares against the run id parsed from a run address.
  const address = "run_grants@deploy.test";
  const runId = "run_grants";
  const runIdentity = { ...identity, workflowRunAddress: address };
  const runTarget = { allocationId: runIdentity.allocationId, generation: 1 };
  const stepGrants = [
    {
      id: "grt-1",
      resource: "tool:posix",
      action: "invoke",
      effect: "allow" as const,
      origin: "system" as const,
      conditions: null,
      expiresAt: null,
      roleId: null,
      principalId: "prn-run",
    },
  ];
  const credentials = {
    bindings: [],
    materials: [
      {
        credentialId: "hub:action:a",
        providerKey: "http",
        origin: "https://hub.test",
        secret: "itx_run_token",
      },
    ],
  };

  function createGrantsRouter(lookups: SidecarLookups) {
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...sidecarAuth(() => [runIdentity]),
      validateSidecarIdentity: async () => true,
      requestTimeoutMs: 500,
      lookups,
    });
    router.fenceAllocation(runIdentity.allocationId, runIdentity.generation);
    return router;
  }

  // Connect and wait for the grants the hub sends the newly routed
  // deployment, so a test sees only the frames it causes. A run whose grants
  // load returns null or fails is sent no frame.
  async function connectSettled(
    router: ReturnType<typeof createGrantsRouter>,
    sendsGrants = true,
  ) {
    const ws = await connect(router, [address]);
    if (sendsGrants) {
      await waitForFrame(ws, (frame) => frame.type === "run.grants");
    }
    return ws;
  }

  // The `run.grants` frames that lead a `mail.inbound`.
  function leadFramesOf(
    ws: ReturnType<typeof createMockWs>,
  ): Record<string, unknown>[] {
    const frames = ws.sent.map(
      (raw): Record<string, unknown> => JSON.parse(raw),
    );
    return frames.flatMap((frame, index) => {
      const lead = frames[index - 1];
      return frame.type === "mail.inbound" && lead?.type === "run.grants"
        ? [lead]
        : [];
    });
  }

  function signalFor(id: string) {
    return {
      agentAddress: address,
      runId: id,
      signalName: "approval",
      signalId: "signal-1",
      payload: { approved: true },
    };
  }

  function types(ws: ReturnType<typeof createMockWs>): string[] {
    return ws.sent.map((raw) => {
      const frame: { type: string } = JSON.parse(raw);
      return frame.type;
    });
  }

  test("an allocated signal is preceded by the run's committed grants on the same generation", async () => {
    const router = createGrantsRouter({
      loadRunGrants: async () => stepGrants,
      loadRunCredentials: async () => credentials,
    });
    const ws = await connectSettled(router);
    const before = ws.sent.length;
    await router.sendSignalDeliverToAllocation(runTarget, signalFor(runId));
    const sent = ws.sent
      .slice(before)
      .map((raw): Record<string, unknown> => JSON.parse(raw));
    expect(sent).toEqual([
      {
        type: "run.grants",
        agentAddress: address,
        generation: runTarget.generation,
        runId,
        stepGrants: JSON.parse(JSON.stringify(stepGrants)),
        credentials,
      },
      expect.objectContaining({
        type: "signal.deliver",
        generation: runTarget.generation,
        runId,
      }),
    ]);
  });

  test("a direct signal is preceded by the run's committed grants", async () => {
    const router = createGrantsRouter({
      loadRunGrants: async () => stepGrants,
    });
    const ws = await connectSettled(router);
    const before = ws.sent.length;
    await router.sendSignalDeliver(signalFor(runId));
    expect(
      ws.sent.slice(before).map((raw) => {
        const frame: { type: string; generation: number } = JSON.parse(raw);
        return [frame.type, frame.generation];
      }),
    ).toEqual([
      ["run.grants", runIdentity.generation],
      ["signal.deliver", runIdentity.generation],
    ]);
    expect(framesOf(ws, "run.grants")[0]).not.toHaveProperty("credentials");
  });

  test("an allocated signal whose grants load fails is still sent", async () => {
    const router = createGrantsRouter({
      loadRunGrants: async () => {
        throw new Error("db down");
      },
    });
    const ws = await connectSettled(router, false);
    const before = ws.sent.length;
    await router.sendSignalDeliverToAllocation(runTarget, signalFor(runId));
    expect(types(ws).slice(before)).toEqual(["signal.deliver"]);
  });

  test("an allocated signal aborted during its grants load sends nothing", async () => {
    const gate = Promise.withResolvers<undefined>();
    const loading = Promise.withResolvers<undefined>();
    let loads = 0;
    const router = createGrantsRouter({
      loadRunGrants: async () => {
        // The first load is the send for the newly routed deployment.
        loads += 1;
        if (loads === 1) return stepGrants;
        loading.resolve(undefined);
        await gate.promise;
        return stepGrants;
      },
    });
    const ws = await connectSettled(router);
    const before = ws.sent.length;
    const abort = new AbortController();
    const sending = router.sendSignalDeliverToAllocation(
      runTarget,
      signalFor(runId),
      abort.signal,
    );
    await loading.promise;
    abort.abort();
    gate.resolve(undefined);
    await expect(sending).rejects.toBeDefined();
    expect(ws.sent.slice(before)).toEqual([]);
  });

  test("a run with no grants, a failed load, or another run id sends only the signal", async () => {
    let loads = 0;
    for (const [loadRunGrants, id, sendsGrants] of [
      [async () => null, runId, false],
      [
        async () => {
          throw new Error("db down");
        },
        runId,
        false,
      ],
      [
        async () => {
          loads += 1;
          return stepGrants;
        },
        "child-run",
        true,
      ],
    ] as const) {
      const router = createGrantsRouter({ loadRunGrants });
      const ws = await connectSettled(router, sendsGrants);
      const before = ws.sent.length;
      await router.sendSignalDeliver(signalFor(id));
      expect(types(ws).slice(before)).toEqual(["signal.deliver"]);
    }
    // Only the send for the newly routed deployment loads; the signal for
    // another run id does not.
    expect(loads).toBe(1);
  });

  function grantsOf(ws: ReturnType<typeof createMockWs>): unknown[] {
    return leadFramesOf(ws).map((frame) => frame["stepGrants"]);
  }

  // The grants a trigger was enqueued with, older than the loaded ones.
  const enqueuedGrants = [
    {
      id: "grt-enqueued",
      resource: "tool:posix",
      action: "invoke",
      effect: "ask" as const,
      origin: "system" as const,
      conditions: null,
      expiresAt: null,
      roleId: null,
      principalId: "prn-run",
    },
  ];

  function dispatch(
    router: ReturnType<typeof createGrantsRouter>,
    signal?: AbortSignal,
  ) {
    return router.sendWorkflowRunDispatchToAllocation(
      runTarget,
      address,
      runId,
      enqueuedGrants,
      "cmF3LW1haWw=",
      "sender@example.test",
      "message-1",
      signal,
    );
  }

  test("a dispatched trigger carries the grants loaded at send time", async () => {
    const router = createGrantsRouter({
      loadRunGrants: async () => stepGrants,
    });
    const ws = await connectSettled(router);
    await dispatch(router);
    expect(types(ws).slice(-2)).toEqual(["run.grants", "mail.inbound"]);
    expect(grantsOf(ws)).toEqual([JSON.parse(JSON.stringify(stepGrants))]);
  });

  test("a dispatched trigger for a run with no principal carries no grants", async () => {
    const router = createGrantsRouter({ loadRunGrants: async () => null });
    const ws = await connectSettled(router, false);
    await dispatch(router);
    expect(grantsOf(ws)).toEqual([[]]);
  });

  test("a dispatched trigger whose load fails keeps its enqueued grants", async () => {
    const router = createGrantsRouter({
      loadRunGrants: async () => {
        throw new Error("db down");
      },
    });
    const ws = await connectSettled(router, false);
    await dispatch(router);
    expect(types(ws).slice(-2)).toEqual(["run.grants", "mail.inbound"]);
    expect(grantsOf(ws)).toEqual([JSON.parse(JSON.stringify(enqueuedGrants))]);
  });

  test("a dispatched trigger aborted during its grants load sends nothing", async () => {
    const controller = new AbortController();
    let loads = 0;
    const router = createGrantsRouter({
      loadRunGrants: async () => {
        // The first load is the send for the newly routed deployment.
        loads += 1;
        if (loads > 1) controller.abort();
        return stepGrants;
      },
    });
    const ws = await connectSettled(router);
    const before = ws.sent.length;
    await expect(dispatch(router, controller.signal)).rejects.toThrow();
    expect(ws.sent.length).toBe(before);
  });

  test("a trigger replayed after a reconnect carries the grants loaded at replay time", async () => {
    const router = createGrantsRouter({
      loadRunGrants: async () => stepGrants,
    });
    const first = await connectSettled(router);
    expect(
      await router.routeMail(
        address,
        "aGVsbG8=",
        "sender@example.test",
        "m-1",
        {
          runId,
          stepGrants: [],
        },
      ),
    ).toBe(true);
    // The trigger went out with the grants it was routed with.
    expect(grantsOf(first)).toEqual([[]]);
    router.handleClose(first);

    const second = createMockWs();
    router.handleOpen(second);
    router.handleMessage(
      second,
      helloFrame(runIdentity.sidecarId, liveIncarnations([address])),
    );
    await waitForFrame(second, (frame) => frame.type === "mail.inbound");
    expect(grantsOf(second)).toEqual([JSON.parse(JSON.stringify(stepGrants))]);
  });

  // Reconnect the sidecar and wait for the replay of the trigger the caller
  // routed.
  async function reconnect(
    router: ReturnType<typeof createGrantsRouter>,
    previous: ReturnType<typeof createMockWs>,
  ) {
    router.handleClose(previous);
    const next = createMockWs();
    router.handleOpen(next);
    router.handleMessage(
      next,
      helloFrame(runIdentity.sidecarId, liveIncarnations([address])),
    );
    await waitForFrame(next, (frame) => frame.type === "mail.inbound");
    return next;
  }

  test("a replay whose load fails falls back to the grants the last replay sent", async () => {
    let fail = false;
    const router = createGrantsRouter({
      loadRunGrants: async () => {
        if (fail) throw new Error("db down");
        return stepGrants;
      },
    });
    const first = await connectSettled(router);
    await router.routeMail(address, "aGVsbG8=", "sender@example.test", "m-1", {
      runId,
      stepGrants: enqueuedGrants,
    });
    const second = await reconnect(router, first);
    expect(grantsOf(second)).toEqual([JSON.parse(JSON.stringify(stepGrants))]);
    fail = true;
    const third = await reconnect(router, second);
    expect(grantsOf(third)).toEqual([JSON.parse(JSON.stringify(stepGrants))]);
  });

  test("a replayed grants frame changes only its grants", async () => {
    const router = createGrantsRouter({
      loadRunGrants: async () => stepGrants,
      loadRunCredentials: async () => credentials,
    });
    const first = await connectSettled(router);
    const senderIdentities = [
      { address: "sender@example.test", publicKey: "b".repeat(64) },
    ];
    await router.routeMail(address, "aGVsbG8=", "sender@example.test", "m-1", {
      runId,
      stepGrants: enqueuedGrants,
      senderIdentities,
    });
    const second = await reconnect(router, first);
    expect(leadFramesOf(second)).toEqual([
      {
        type: "run.grants",
        agentAddress: address,
        generation: runIdentity.generation,
        runId,
        stepGrants: JSON.parse(JSON.stringify(stepGrants)),
        senderIdentities,
        credentials,
      },
    ]);
  });

  test("sendRunGrants sends the run's current grants on the routed generation", async () => {
    let current: typeof stepGrants = [];
    const router = createGrantsRouter({
      loadRunGrants: async () => current,
      loadRunCredentials: async () => credentials,
    });
    const ws = await connectSettled(router);
    const before = ws.sent.length;
    current = stepGrants;

    expect(await router.sendRunGrants(address)).toBe(true);

    expect(
      ws.sent.slice(before).map((raw): unknown => JSON.parse(raw)),
    ).toEqual([
      {
        type: "run.grants",
        agentAddress: address,
        generation: runIdentity.generation,
        runId,
        stepGrants: JSON.parse(JSON.stringify(stepGrants)),
        credentials,
      },
    ]);
  });

  test("sendRunGrants sends an empty grant set when every row is gone", async () => {
    const router = createGrantsRouter({ loadRunGrants: async () => [] });
    const ws = await connectSettled(router);
    const before = ws.sent.length;

    expect(await router.sendRunGrants(address)).toBe(true);

    expect(
      ws.sent
        .slice(before)
        .map((raw): Record<string, unknown> => JSON.parse(raw))
        .map((frame) => [frame["type"], frame["stepGrants"]]),
    ).toEqual([["run.grants", []]]);
  });

  test("sendRunGrants does not load or send for an unrouted address", async () => {
    let loads = 0;
    const router = createGrantsRouter({
      loadRunGrants: async () => {
        loads += 1;
        return stepGrants;
      },
    });
    const ws = await connectSettled(router);
    const before = ws.sent.length;
    const loadsBefore = loads;

    expect(await router.sendRunGrants("run_elsewhere@deploy.test")).toBe(false);
    expect(loads).toBe(loadsBefore);
    expect(ws.sent.length).toBe(before);
  });

  test("sendRunGrants sends nothing for a run with no principal", async () => {
    const router = createGrantsRouter({ loadRunGrants: async () => null });
    const ws = await connectSettled(router, false);
    const before = ws.sent.length;

    expect(await router.sendRunGrants(address)).toBe(false);
    expect(ws.sent.length).toBe(before);
  });

  // A router whose run grants load blocks on its second call, the send under
  // test; the first is the send for the newly routed deployment.
  function createBlockingRouter() {
    let routed = runIdentity;
    const loading = Promise.withResolvers<undefined>();
    const gate = Promise.withResolvers<undefined>();
    let loads = 0;
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...sidecarAuth(() => [routed]),
      validateSidecarIdentity: async () => true,
      requestTimeoutMs: 500,
      lookups: {
        loadRunGrants: async () => {
          loads += 1;
          if (loads === 2) {
            loading.resolve(undefined);
            await gate.promise;
          }
          return stepGrants;
        },
      },
    });
    router.fenceAllocation(routed.allocationId, routed.generation);
    return {
      router,
      loading,
      gate,
      advance(generation: number) {
        routed = { ...routed, generation };
        router.fenceAllocation(routed.allocationId, generation);
      },
    };
  }

  async function connectAt(
    router: ReturnType<typeof createSidecarRouter>,
    generation: number,
  ) {
    const ws = createMockWs();
    router.handleOpen(ws);
    router.handleMessage(
      ws,
      helloFrame(
        runIdentity.sidecarId,
        liveIncarnations([address], generation),
      ),
    );
    await waitForFrame(ws, (frame) => frame.type === "run.grants");
    return ws;
  }

  test("sendRunGrants sends nothing when the route detaches during its load", async () => {
    const { router, loading, gate, advance } = createBlockingRouter();
    const ws = await connectAt(router, runIdentity.generation);
    const before = ws.sent.length;

    const sending = router.sendRunGrants(address);
    await loading.promise;
    advance(runIdentity.generation + 1);
    gate.resolve(undefined);

    expect(await sending).toBe(false);
    expect(types(ws).slice(before)).not.toContain("run.grants");
  });

  test("sendRunGrants sends nothing to a generation routed during its load", async () => {
    const { router, loading, gate, advance } = createBlockingRouter();
    const first = await connectAt(router, runIdentity.generation);

    const sending = router.sendRunGrants(address);
    await loading.promise;
    advance(runIdentity.generation + 1);
    router.handleClose(first);
    const second = await connectAt(router, runIdentity.generation + 1);
    gate.resolve(undefined);

    expect(await sending).toBe(false);
    expect(
      framesOf(second, "run.grants").map((frame) => frame["generation"]),
    ).toEqual([runIdentity.generation + 1]);
  });

  test("sendRunGrants reaches a run that is no longer executable", async () => {
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async () => {
        throw new Error("the run is stopping");
      },
      ...sidecarAuth(() => [runIdentity]),
      validateSidecarIdentity: async () => true,
      requestTimeoutMs: 500,
      lookups: { loadRunGrants: async () => stepGrants },
    });
    router.fenceAllocation(runIdentity.allocationId, runIdentity.generation);
    const ws = await connect(router, [address]);
    await waitForFrame(ws, (frame) => frame.type === "run.grants");
    const before = ws.sent.length;

    expect(await router.sendRunGrants(address)).toBe(true);
    expect(framesOf(ws, "run.grants")).toHaveLength(2);
    expect(ws.sent.length).toBe(before + 1);
  });

  test("a newly routed deployment is sent its committed grants", async () => {
    const router = createGrantsRouter({
      loadRunGrants: async () => stepGrants,
    });
    const ws = await connect(router, [address]);

    const frame = await waitForFrame(ws, (f) => f.type === "run.grants");

    expect(frame).toEqual({
      type: "run.grants",
      agentAddress: address,
      generation: runIdentity.generation,
      runId,
      stepGrants: JSON.parse(JSON.stringify(stepGrants)),
    });
  });
});

type CapturedLog = {
  category: readonly string[];
  level: string;
  message: readonly unknown[];
};

describe("SidecarRouter sender-key resync cap", () => {
  const capturedLogs: CapturedLog[] = [];
  let savedLogConfig: ReturnType<typeof getConfig>;

  beforeAll(() => {
    savedLogConfig = getConfig();
    configureSync({
      reset: true,
      sinks: {
        capture: (record) => {
          capturedLogs.push({
            category: record.category,
            level: record.level,
            message: record.message,
          });
        },
      },
      loggers: [
        { category: [], lowestLevel: "debug", sinks: ["capture"] },
        {
          category: ["logtape", "meta"],
          lowestLevel: "warning",
          sinks: ["capture"],
        },
      ],
    });
  });

  afterAll(() => {
    // A null capture means this file loaded without `@intx/log` having
    // installed its default sink, which cannot happen -- importing the
    // package runs the install. Resetting here instead would leave the
    // worker with no logging configuration at all, and the install
    // cannot re-fire to repair it.
    if (!savedLogConfig) {
      throw new Error(
        "no logging configuration was captured before this suite replaced it",
      );
    }
    configureSync({ reset: true, ...savedLogConfig });
  });

  beforeEach(() => {
    capturedLogs.length = 0;
  });

  function capWarnings(): string[] {
    return capturedLogs
      .filter(
        (r) =>
          r.level === "warning" && r.message.join("").includes("resync cap"),
      )
      .map((r) => r.message.join(""));
  }

  function refreshAddresses(ws: ReturnType<typeof createMockWs>): unknown[] {
    return ws.sent
      .map((raw): Record<string, unknown> => JSON.parse(raw))
      .filter((f) => f.type === "sender.key.refresh")
      .map((f) => f.address);
  }

  test("resolves and refreshes every reported sender under the cap", async () => {
    const key = "ab".repeat(32);
    const router = createSenderKeyRouter(() => Promise.resolve(key));
    const senders = ["usr_a@exclusive", "usr_b@exclusive", "usr_c@exclusive"];
    const ws = await connect(router, [], { cachedSenderAddresses: senders });

    await waitUntil(() => refreshAddresses(ws).length === senders.length);
    expect([...refreshAddresses(ws)].sort()).toEqual([...senders].sort());
    expect(capWarnings()).toEqual([]);
  });

  test("caps an over-large reported set to its first entries and warns", async () => {
    const key = "cd".repeat(32);
    const router = createSenderKeyRouter(() => Promise.resolve(key));
    const reported = Array.from(
      { length: MAX_RESYNC_SENDER_ADDRESSES + 1 },
      (_, i) => `usr_s${String(i)}@exclusive`,
    );
    // The cap runs on the de-duped set, so a generator collision would silently
    // hollow the test; assert distinctness before the behavioral checks.
    expect(new Set(reported).size).toBe(MAX_RESYNC_SENDER_ADDRESSES + 1);

    const ws = await connect(router, [], { cachedSenderAddresses: reported });
    await waitUntil(
      () => refreshAddresses(ws).length >= MAX_RESYNC_SENDER_ADDRESSES,
    );
    // Let any erroneous extra send settle, then confirm the cap held exactly.
    await tick();
    // The sidecar lists the senders that need a repair first, so the cap must
    // keep the head of the report, in order.
    expect(refreshAddresses(ws)).toEqual(
      reported.slice(0, MAX_RESYNC_SENDER_ADDRESSES),
    );

    const warnings = capWarnings();
    expect(warnings).toHaveLength(1);
    expect(warnings[0]).toContain(String(MAX_RESYNC_SENDER_ADDRESSES + 1));
  });

  test("the cachedSenderAddresses frame ceiling stays above the resync cap", () => {
    // These caps live in separate packages (`@intx/types` cannot import from
    // `@intx/hub-sessions`), so the invariant that lets this handler degrade
    // gracefully is only enforceable here, where both are visible. If the frame
    // ceiling ever slipped to or below the resync cap, an over-cap report would
    // fail the frame parse and drop the whole hello frame -- turning the
    // graceful slice-and-log degrade above into a hard reconnect outage.
    expect(MAX_CACHED_SENDER_ADDRESSES_FRAME).toBeGreaterThan(
      MAX_RESYNC_SENDER_ADDRESSES,
    );
  });
});

describe("SidecarRouter pre-ack sender-key interlock", () => {
  const SENDER = "run_sender@exclusive";
  const RECIPIENT = "run_recipient@exclusive";
  const RAW_MESSAGE = "aGVsbG8=";
  const KEY = "ab".repeat(32);
  const ATTEMPT = {
    allocationId: "alloc-sender",
    generation: 1,
    leaseId: "sender-deploy",
  };

  const raceIdentities: Record<
    string,
    Extract<SidecarAuthIdentity, { kind: "allocated" }>
  > = {
    "sc-sender": {
      kind: "allocated",
      sidecarId: "sc-sender",
      allocationId: "alloc-sender",
      tenantId: "tenant-1",
      anchorRunId: "run_sender",
      workflowRunAddress: SENDER,
      generation: 1,
    },
    "sc-recipient": {
      kind: "allocated",
      sidecarId: "sc-recipient",
      allocationId: "alloc-recipient",
      tenantId: "tenant-1",
      anchorRunId: "run_recipient",
      workflowRunAddress: RECIPIENT,
      generation: 1,
    },
  };

  function createInterlockRouter(
    resolveSenderKey: (address: string) => Promise<string | null>,
    materializeMailTriggeredRunGrants: NonNullable<
      SidecarLookups["materializeMailTriggeredRunGrants"]
    > = async () => ({ outcome: "materialized", stepGrants: [] }),
  ) {
    let keyRead = Promise.withResolvers<boolean>();
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...sidecarAuth((sidecarId) => {
        const binding = raceIdentities[sidecarId];
        return binding === undefined ? [] : [binding];
      }),
      validateSidecarIdentity: async () => true,
      requestTimeoutMs: 500,
      mailAckRetryIntervalMs: 10_000,
      // A wide TTL: any delivery the test observes came from a settle, not from
      // the deferred-mail TTL firing.
      mailHoldTTLMs: 60_000,
      lookups: {
        resolveSenderKey: (address) => {
          const read = keyRead;
          keyRead = Promise.withResolvers<boolean>();
          read.resolve(true);
          return resolveSenderKey(address);
        },
        materializeMailTriggeredRunGrants,
        authorizeMailSend: permitAllMailSend,
      },
    });
    router.fenceAllocation("alloc-sender", 1);
    router.fenceAllocation("alloc-recipient", 1);
    return Object.assign(router, { nextKeyRead: () => keyRead.promise });
  }

  async function connectAs(
    router: ReturnType<typeof createSidecarRouter>,
    sidecarId: string,
    agentAddress: string,
  ) {
    const ws = createMockWs();
    router.handleOpen(ws);
    router.handleMessage(
      ws,
      helloFrame(sidecarId, liveIncarnations([agentAddress]), sidecarId),
    );
    await tick();
    return ws;
  }

  function sendMail(
    router: ReturnType<typeof createSidecarRouter>,
    senderWs: ReturnType<typeof createMockWs>,
    rawMessage = RAW_MESSAGE,
  ): void {
    router.handleMessage(
      senderWs,
      JSON.stringify({
        type: "mail.outbound",
        senderAddress: SENDER,
        generation: 1,
        recipients: [RECIPIENT],
        rawMessage,
        delivered: false,
      }),
    );
  }

  function framesOfType(
    ws: ReturnType<typeof createMockWs>,
    type: string,
  ): Record<string, unknown>[] {
    return ws.sent
      .map((raw): Record<string, unknown> => JSON.parse(raw))
      .filter((f) => f.type === type);
  }

  // A parked mail is held before the router reads the sender's key, so that
  // read says it is parked, whatever the router awaits before it. Nothing
  // after a null read leaves the event loop, so one turn lets the handler
  // that made it return.
  async function sendMailAndAwaitKeyRead(
    router: ReturnType<typeof createInterlockRouter>,
    senderWs: ReturnType<typeof createMockWs>,
    rawMessage = RAW_MESSAGE,
  ): Promise<void> {
    const read = router.nextKeyRead();
    sendMail(router, senderWs, rawMessage);
    await read;
    await tick();
  }

  // routeMail derives the delivery key before it sends, and Bun digests an
  // input of 64 bytes or more (85 here) on a work queue, so no number of
  // event-loop turns says a mail has arrived.
  async function deliveredMail(
    ws: ReturnType<typeof createMockWs>,
    count: number,
  ): Promise<Record<string, unknown>[]> {
    await waitUntil(() => framesOfType(ws, "mail.inbound").length >= count);
    return framesOfType(ws, "mail.inbound");
  }

  test("delivers once, promptly, with the sender key when the key is recorded mid-resolve", async () => {
    // The highest-risk failure is a LOST WAKEUP: the key is recorded DURING the
    // resolveSenderKey await, so if the entry were parked AFTER the resolve, only
    // the TTL would free it. Force the settle to land WHILE handleMailOutbound is
    // mid-resolve: the stub, on its FIRST call, fires the settle before returning
    // null (as if the read observed the pre-ack state). The register-before-read
    // parking must already hold an entry for the settle to find.
    let resolveCalls = 0;
    const router = createInterlockRouter(async (address) => {
      expect(address).toBe(SENDER);
      resolveCalls += 1;
      if (resolveCalls === 1) {
        router.noteSenderDeploySettled(ATTEMPT, { recorded: KEY });
        return null;
      }
      return KEY;
    });

    const senderWs = await connectAs(router, "sc-sender", SENDER);
    const recipientWs = await connectAs(router, "sc-recipient", RECIPIENT);

    // Establish the in-flight-deploy precondition the narrowed park gate requires:
    // mark the allocated key-record mid-flight so a null resolve parks rather than
    // delivering keyless.
    router.noteSenderDeployStarted(SENDER, ATTEMPT);
    sendMail(router, senderWs);
    const inbound = await waitForFrame(
      recipientWs,
      (f) => f.type === "mail.inbound" && f.authenticatedSender === SENDER,
    );

    // 1. The recipient never sees the sender as `unknown`: the sender key IS
    //    co-delivered on the run.grants barrier that precedes the mail.
    const grants = framesOfType(recipientWs, "run.grants");
    expect(grants).toHaveLength(1);
    expect(grants[0]?.senderIdentities).toEqual([
      { address: SENDER, publicKey: KEY },
    ]);
    expect(inbound.authenticatedSender).toBe(SENDER);

    // 2. Delivered EXACTLY ONCE at the wire -- the idempotent claim-by-key keeps
    //    the settle's re-drive and the inline branch from both delivering.
    expect(
      framesOfType(recipientWs, "mail.inbound").filter(
        (f) => f.authenticatedSender === SENDER,
      ),
    ).toHaveLength(1);

    // 3. Delivered PROMPTLY: the wide TTL never fired, so the delivery came from
    //    the settle-driven re-drive, not the backstop.
  });

  test("surfaces a pre-ack sender's parked mail as undelivered when its deploy fails", async () => {
    const undelivered: { rawMessage: string; recipients: string[] }[] = [];
    // The key is never recorded: the sender's deploy fails after the mail parks.
    const router = createInterlockRouter(async () => null);
    router.events.on("mail.outbound.undelivered", (payload) => {
      undelivered.push(payload);
    });

    const senderWs = await connectAs(router, "sc-sender", SENDER);
    const recipientWs = await connectAs(router, "sc-recipient", RECIPIENT);

    // Establish the in-flight-deploy precondition the narrowed park gate requires:
    // mark the allocated key-record mid-flight so a null resolve parks rather than
    // delivering keyless.
    router.noteSenderDeployStarted(SENDER, ATTEMPT);
    await sendMailAndAwaitKeyRead(router, senderWs);
    // The mail is parked, not delivered.
    expect(framesOfType(recipientWs, "mail.inbound")).toHaveLength(0);

    router.noteSenderDeploySettled(ATTEMPT, { failed: "deploy timed out" });
    await tick();

    // The parked mail is surfaced for external relay rather than hung forever,
    // and it never reaches the recipient keyless.
    expect(undelivered).toEqual([
      { rawMessage: RAW_MESSAGE, recipients: [RECIPIENT] },
    ]);
    expect(framesOfType(recipientWs, "mail.inbound")).toHaveLength(0);
  });

  for (const generation of [1, 2]) {
    test(`ignores old callbacks after recovery starts another attempt at generation ${String(generation)}`, async () => {
      const router = createInterlockRouter(async () => null);
      const senderWs = await connectAs(router, "sc-sender", SENDER);
      const recipientWs = await connectAs(router, "sc-recipient", RECIPIENT);
      const dropped: unknown[] = [];
      router.events.on("mail.outbound.undelivered", (mail) => {
        dropped.push(mail);
      });
      router.noteSenderDeployStarted(SENDER, ATTEMPT);
      await sendMailAndAwaitKeyRead(router, senderWs);
      router.noteSenderDeploySettled(
        { allocationId: ATTEMPT.allocationId, generation: ATTEMPT.generation },
        { failed: "previous initialization did not commit" },
      );
      expect(dropped).toHaveLength(1);

      const next = { ...ATTEMPT, generation, leaseId: "next-initializer" };
      router.noteSenderDeployStarted(SENDER, next);
      await sendMailAndAwaitKeyRead(router, senderWs);
      router.noteSenderDeploySettled(ATTEMPT, { recorded: KEY });
      router.noteSenderDeploySettled(ATTEMPT, { failed: "late failure" });
      await tick();
      expect(dropped).toHaveLength(1);
      expect(framesOfType(recipientWs, "mail.inbound")).toHaveLength(0);

      // An old callback that delivered the mail would have bound KEY, and
      // that delivery can arrive after the check above.
      const nextKey = "cd".repeat(32);
      router.noteSenderDeploySettled(next, { recorded: nextKey });
      expect(await deliveredMail(recipientWs, 1)).toHaveLength(1);
      expect(
        framesOfType(recipientWs, "run.grants")[0]?.senderIdentities,
      ).toEqual([{ address: SENDER, publicKey: nextKey }]);
      expect(dropped).toHaveLength(1);
    });
  }

  test("a newer attempt cannot capture a completed attempt's scheduled mail delivery", async () => {
    const router = createInterlockRouter(async () => null);
    const senderWs = await connectAs(router, "sc-sender", SENDER);
    const recipientWs = await connectAs(router, "sc-recipient", RECIPIENT);
    router.noteSenderDeployStarted(SENDER, ATTEMPT);
    await sendMailAndAwaitKeyRead(router, senderWs);

    router.noteSenderDeploySettled(ATTEMPT, { recorded: KEY });
    const next = { ...ATTEMPT, leaseId: "next-initializer" };
    router.noteSenderDeployStarted(SENDER, next);
    await sendMailAndAwaitKeyRead(router, senderWs);
    expect(await deliveredMail(recipientWs, 1)).toHaveLength(1);
    expect(
      framesOfType(recipientWs, "run.grants")[0]?.senderIdentities,
    ).toEqual([{ address: SENDER, publicKey: KEY }]);

    const nextKey = "cd".repeat(32);
    router.noteSenderDeploySettled(next, { recorded: nextKey });
    expect(await deliveredMail(recipientWs, 2)).toHaveLength(2);
    expect(
      framesOfType(recipientWs, "run.grants")[1]?.senderIdentities,
    ).toEqual([{ address: SENDER, publicKey: nextKey }]);
  });

  test("overlapping deferred replays keep each signing key adjacent to its mail", async () => {
    const materialize = Promise.withResolvers<boolean>();
    const bothMaterializing = Promise.withResolvers<boolean>();
    let materializations = 0;
    const router = createInterlockRouter(
      async () => null,
      async () => {
        materializations += 1;
        if (materializations === 2) bothMaterializing.resolve(true);
        await materialize.promise;
        return { outcome: "materialized", stepGrants: [] };
      },
    );
    const senderWs = await connectAs(router, "sc-sender", SENDER);
    const recipientWs = await connectAs(router, "sc-recipient", RECIPIENT);
    const keys = [KEY, "cd".repeat(32)];
    try {
      for (const [index, key] of keys.entries()) {
        const attempt = { ...ATTEMPT, leaseId: `initializer-${String(index)}` };
        router.noteSenderDeployStarted(SENDER, attempt);
        await sendMailAndAwaitKeyRead(
          router,
          senderWs,
          btoa(`Message-ID: <message-${String(index)}>\r\n\r\nhello`),
        );
        router.noteSenderDeploySettled(attempt, { recorded: key });
      }
      await bothMaterializing.promise;
      materialize.resolve(true);
      await deliveredMail(recipientWs, 2);

      const frames = recipientWs.sent
        .map((raw): Record<string, unknown> => JSON.parse(raw))
        .filter(
          (frame) =>
            frame.type === "run.grants" || frame.type === "mail.inbound",
        );
      expect(frames).toMatchObject([
        {
          type: "run.grants",
          senderIdentities: [{ address: SENDER, publicKey: keys[0] }],
        },
        { type: "mail.inbound", messageId: "<message-0>" },
        {
          type: "run.grants",
          senderIdentities: [{ address: SENDER, publicKey: keys[1] }],
        },
        { type: "mail.inbound", messageId: "<message-1>" },
      ]);
    } finally {
      materialize.resolve(true);
      await tick();
      for (const frame of framesOfType(recipientWs, "mail.inbound")) {
        router.handleMessage(
          recipientWs,
          JSON.stringify({
            type: "mail.inbound.ack",
            agentAddress: RECIPIENT,
            generation: 1,
            messageId: frame.messageId,
            authenticatedSender: frame.authenticatedSender,
          }),
        );
      }
      await tick();
      router.handleClose(senderWs);
      router.handleClose(recipientWs);
    }
  });

  test("rebuilding an advanced fence settles an old attempt after a lost cleanup response", async () => {
    const router = createInterlockRouter(async () => null);
    const senderWs = await connectAs(router, "sc-sender", SENDER);
    const dropped: unknown[] = [];
    router.events.on("mail.outbound.undelivered", (mail) => {
      dropped.push(mail);
    });
    router.noteSenderDeployStarted(SENDER, ATTEMPT);
    await sendMailAndAwaitKeyRead(router, senderWs);
    router.fenceAllocation(ATTEMPT.allocationId, 2);
    expect(dropped).toHaveLength(1);
    expect(() =>
      router.noteSenderDeployStarted(SENDER, {
        ...ATTEMPT,
        generation: 2,
        leaseId: "replacement",
      }),
    ).not.toThrow();
    router.noteSenderDeploySettled(
      { ...ATTEMPT, generation: 2 },
      { failed: "test cleanup" },
    );
  });

  test("a failure notification can start a new attempt without the old settlement clearing it", async () => {
    const router = createInterlockRouter(async () => null);
    const senderWs = await connectAs(router, "sc-sender", SENDER);
    const recipientWs = await connectAs(router, "sc-recipient", RECIPIENT);
    const next = { ...ATTEMPT, leaseId: "next-initializer" };
    router.events.on("mail.outbound.undelivered", () => {
      router.noteSenderDeployStarted(SENDER, next);
    });
    router.noteSenderDeployStarted(SENDER, ATTEMPT);
    await sendMailAndAwaitKeyRead(router, senderWs);
    router.noteSenderDeploySettled(
      { allocationId: ATTEMPT.allocationId, generation: ATTEMPT.generation },
      { failed: "previous initialization did not commit" },
    );
    await sendMailAndAwaitKeyRead(router, senderWs);
    expect(framesOfType(recipientWs, "mail.inbound")).toHaveLength(0);
    router.noteSenderDeploySettled(next, { recorded: KEY });
    expect(await deliveredMail(recipientWs, 1)).toHaveLength(1);
    // A cleared attempt would have delivered the mail with no key, and that
    // delivery can arrive after the check above.
    expect(
      framesOfType(recipientWs, "run.grants")[0]?.senderIdentities,
    ).toEqual([{ address: SENDER, publicKey: KEY }]);
  });

  test("a settle only wakes mail parked under its own deploy attempt", async () => {
    // A settle names the allocated deploy attempt it completes, and wakes the
    // mail of the sender that attempt started. Prove the interlock is
    // attempt-sensitive: a settle for another allocation does NOT wake this
    // sender's parked mail; only its own attempt does. A diverging key would
    // silently drop the mail to the TTL.
    //
    // `recordedKey` models the durable public-key write the settle reports: null
    // while the run is pre-ack (mail parks), then the key once recorded, so the
    // settle-driven re-drive resolves it exactly as production does after the
    // write happens-before the settle.
    let recordedKey: string | null = null;
    const router = createInterlockRouter(async () => recordedKey);
    const senderWs = await connectAs(router, "sc-sender", SENDER);
    const recipientWs = await connectAs(router, "sc-recipient", RECIPIENT);

    // Establish the in-flight-deploy precondition the narrowed park gate requires:
    // mark the allocated key-record mid-flight so a null resolve parks rather than
    // delivering keyless.
    router.noteSenderDeployStarted(SENDER, ATTEMPT);
    await sendMailAndAwaitKeyRead(router, senderWs);

    // The key is now recorded. A settle for a DIFFERENT allocation matches no
    // open attempt, so the sender's mail stays parked even though its key would
    // now resolve -- proving the wake is keyed on the exact attempt. It records
    // another key, so a mail it woke would not carry KEY below.
    recordedKey = KEY;
    router.noteSenderDeploySettled(
      { ...ATTEMPT, allocationId: "alloc-recipient" },
      { recorded: "cd".repeat(32) },
    );
    await tick();
    expect(framesOfType(recipientWs, "mail.inbound")).toHaveLength(0);

    // The sender's own attempt wakes it and it delivers with the key.
    router.noteSenderDeploySettled(ATTEMPT, { recorded: KEY });
    const inbound = await waitForFrame(
      recipientWs,
      (f) => f.type === "mail.inbound" && f.authenticatedSender === SENDER,
    );
    expect(inbound.authenticatedSender).toBe(SENDER);
    const grants = framesOfType(recipientWs, "run.grants");
    expect(grants).toHaveLength(1);
    expect(grants[0]?.senderIdentities).toEqual([
      { address: SENDER, publicKey: KEY },
    ]);
  });

  test("delivers a run sender's mail keyless when no deploy is in flight and the key does not resolve", async () => {
    // A run sender whose deploy already acked (or never had one) has NO settle
    // coming: parking a null resolve would strand the mail to the TTL. With no
    // in-flight deploy the narrowed gate resolves inline and delivers keyless,
    // co-delivering no sender identity, rather than parking. This is the
    // already-settled-run / transient-fault case that must NOT be held.
    const undelivered: { rawMessage: string; recipients: string[] }[] = [];
    const router = createInterlockRouter(async () => null);
    router.events.on("mail.outbound.undelivered", (payload) => {
      undelivered.push(payload);
    });

    const senderWs = await connectAs(router, "sc-sender", SENDER);
    const recipientWs = await connectAs(router, "sc-recipient", RECIPIENT);

    // No noteSenderDeployStarted and no pendingDeploys entry: no settle is
    // guaranteed, so the gate does not park.
    sendMail(router, senderWs);
    const inbound = await waitForFrame(
      recipientWs,
      (f) => f.type === "mail.inbound" && f.authenticatedSender === SENDER,
    );
    expect(inbound.authenticatedSender).toBe(SENDER);

    // The mail is delivered exactly once, keyless: the run.grants barrier carries
    // no sender identity because the key did not resolve.
    expect(
      framesOfType(recipientWs, "mail.inbound").filter(
        (f) => f.authenticatedSender === SENDER,
      ),
    ).toHaveLength(1);
    const grants = framesOfType(recipientWs, "run.grants");
    expect(grants).toHaveLength(1);
    expect(grants[0]?.senderIdentities).toBeUndefined();

    // It was neither parked nor TTL-dropped: nothing surfaced as undelivered.
    expect(undelivered).toEqual([]);
  });

  test("delivers a run sender's mail keyless while its deploy is in flight with no allocated attempt open", async () => {
    // Only an allocated attempt's completion or failure settles a run sender's
    // parked mail. A deploy in flight with no attempt open has nothing that
    // settles it, so parking would strand the mail to the TTL; the gate
    // delivers it keyless instead.
    const undelivered: { rawMessage: string; recipients: string[] }[] = [];
    const router = createInterlockRouter(async () => null);
    router.events.on("mail.outbound.undelivered", (payload) => {
      undelivered.push(payload);
    });

    const senderWs = await connectAs(router, "sc-sender", SENDER);
    const recipientWs = await connectAs(router, "sc-recipient", RECIPIENT);

    // The sender's deploy is sent and not yet answered, and no
    // noteSenderDeployStarted opened an attempt for it.
    const deploying = router
      .sendAgentDeployToAllocation(
        { allocationId: ATTEMPT.allocationId, generation: ATTEMPT.generation },
        SENDER,
        config,
        TEST_WORKFLOW,
      )
      .catch((cause: unknown) => cause);
    await waitUntil(() => framesOfType(senderWs, "agent.deploy").length === 1);

    sendMail(router, senderWs);
    const inbound = await waitForFrame(
      recipientWs,
      (f) => f.type === "mail.inbound" && f.authenticatedSender === SENDER,
    );
    expect(inbound.authenticatedSender).toBe(SENDER);
    const grants = framesOfType(recipientWs, "run.grants");
    expect(grants).toHaveLength(1);
    expect(grants[0]?.senderIdentities).toBeUndefined();
    expect(undelivered).toEqual([]);

    router.handleClose(senderWs);
    await deploying;
  });

  test("does not park a run sender's mail to an external recipient even with a deploy in flight", async () => {
    // The co-delivered key is only ever consumed by a run recipient. Mail to a
    // purely external recipient never uses it, so the gate takes the normal path
    // immediately -- even while the run's deploy is in flight -- rather than
    // holding the mail. The external recipient surfaces as undelivered for the
    // host to relay, which proves the mail was not parked.
    const EXTERNAL_RECIPIENT = "alice@external.com";
    const undelivered: { rawMessage: string; recipients: string[] }[] = [];
    const router = createInterlockRouter(async () => null);
    router.events.on("mail.outbound.undelivered", (payload) => {
      undelivered.push(payload);
    });

    const senderWs = await connectAs(router, "sc-sender", SENDER);

    // A deploy IS in flight for the sender, so the run-sender park branch would
    // trigger if it were reached; the external-only recipient short-circuits it.
    router.noteSenderDeployStarted(SENDER, ATTEMPT);
    router.handleMessage(
      senderWs,
      JSON.stringify({
        type: "mail.outbound",
        senderAddress: SENDER,
        generation: 1,
        recipients: [EXTERNAL_RECIPIENT],
        rawMessage: RAW_MESSAGE,
        delivered: false,
      }),
    );
    await waitUntil(() => undelivered.length > 0);

    // The mail took the normal path immediately: the external recipient is
    // reported undelivered for host relay rather than being held for a settle.
    expect(undelivered).toEqual([
      { rawMessage: RAW_MESSAGE, recipients: [EXTERNAL_RECIPIENT] },
    ]);
  });
});
