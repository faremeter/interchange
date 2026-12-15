/* eslint-disable @typescript-eslint/no-non-null-assertion -- refs[0]! always follows expect(refs).toHaveLength(1) */
import { describe, test, expect, afterAll, spyOn } from "bun:test";
import { type } from "arktype";
import { Hono } from "hono";
import { upgradeWebSocket, websocket } from "hono/bun";
import {
  createSidecarRouter,
  type SidecarAuthIdentity,
  type SidecarRouterConfig,
  type WsHandle,
} from "@intx/hub-sessions";
import { permitAllMailSend } from "@intx/hub-sessions/testing";
import { PackRejectedError } from "@intx/pack-transport";
import { createInMemoryTransport } from "@intx/mail-memory";
import { createEd25519Crypto, generateKeyPair } from "@intx/crypto";
import { base64Encode } from "@intx/types";
import type { InboundDelivery } from "@intx/types/message-id";
import type { HarnessConfig } from "@intx/types/inference-config";

import {
  answerMalformedRequestFrame,
  classifyPackRejectReason,
  cleartextTransportWarning,
  createHubLink,
  type DeployRouter,
  type ReconnectScheduler,
} from "./hub-link";
import {
  DeploymentRejectedError,
  DEFAULT_SIDECAR_CAPACITY,
  MAX_DEPLOYMENT_ERROR_LENGTH,
  SidecarFrame,
  type AgentDeployErrorFrame,
  type AgentDeployFrame,
  type AgentUndeployErrorFrame,
  type HostedIncarnation,
  type PackRejectFrame,
  type SessionErrorFrame,
  type WorkflowControlAckFrame,
} from "@intx/types/sidecar";
import type { RepoId } from "@intx/types/repo";

import type { SessionManager } from "../session-manager";
import type { ResolvedInboundMailPolicy } from "./inbound-signature";

// These tests exercise routing and protocol, not admission policy, so they
// hand the seam a policy that admits every outcome -- inbound mail routes as it
// did before enforcement, keeping the tests focused on what they assert.
const admitAllInboundMailPolicy: ResolvedInboundMailPolicy = {
  clean: "admit",
  error: "admit",
  untrustedFrom: "admit",
  mismatchedFrom: "admit",
  absentFrom: "admit",
  invalid: "admit",
  missing: "admit",
  unknown: "admit",
};

// These tests exercise routing and the hub-link protocol, not handshake
// auth, so the router accepts any token and keys off the claimed id.
const testIdentities = new Map<string, SidecarAuthIdentity>();
function ensureTestIdentity(sidecarId: string) {
  const existing = testIdentities.get(sidecarId);
  if (existing !== undefined) return existing;
  const identity = {
    kind: "allocated" as const,
    sidecarId,
    allocationId: `allocation-${sidecarId}`,
    tenantId: "tenant-test",
    anchorRunId: `anchor-${sidecarId}`,
    workflowRunAddress: "workflow",
    generation: 1,
  };
  testIdentities.set(sidecarId, identity);
  return identity;
}
const acceptAnySidecar = {
  authenticateSidecar: async ({ sidecarId }: { sidecarId: string }) => ({
    sidecarId,
  }),
  resolveSidecarBindings: async (sidecarId: string) => [
    ensureTestIdentity(sidecarId),
  ],
} satisfies Pick<
  SidecarRouterConfig,
  "authenticateSidecar" | "resolveSidecarBindings"
>;

function prepareAllocationFrame(
  router: ReturnType<typeof createSidecarRouter>,
  data: string,
): void {
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test server parses the handshake frame emitted by the typed HubLink under test
  const frame = JSON.parse(data) as {
    type?: string;
    sidecarId?: string;
    incarnations?: { address: string }[];
  };
  if (frame.type !== "hello" || frame.sidecarId === undefined) return;
  router.fenceAllocation(`allocation-${frame.sidecarId}`, 1);
  const identity = ensureTestIdentity(frame.sidecarId);
  const reported = frame.incarnations?.[0];
  if (frame.incarnations?.length === 1 && reported !== undefined) {
    Object.assign(identity, { workflowRunAddress: reported.address });
  }
}

// One live incarnation of `address` at the generation the test allocation
// holds, for `getIncarnations`.
function liveIncarnation(address: string) {
  return [{ address, generation: 1, state: "live" as const }];
}

function allocationTargetFor(
  router: ReturnType<typeof createSidecarRouter>,
  agentAddress: string,
) {
  const sidecarId = router.getConnectedSidecars()[0];
  if (sidecarId === undefined) throw new Error("No test sidecar is connected");
  const identity = testIdentities.get(sidecarId);
  if (identity === undefined || identity.kind !== "allocated") {
    throw new Error(`No allocation identity for ${sidecarId}`);
  }
  Object.assign(identity, { workflowRunAddress: agentAddress });
  return {
    allocationId: identity.allocationId,
    generation: identity.generation,
  };
}

function sendAgentDeploy(
  router: ReturnType<typeof createSidecarRouter>,
  agentAddress: string,
  config: HarnessConfig,
  workflow: AgentDeployFrame["workflow"] = TEST_WORKFLOW,
) {
  return router.sendAgentDeployToAllocation(
    allocationTargetFor(router, agentAddress),
    agentAddress,
    config,
    workflow,
  );
}

/**
 * Test-only deploy router: surface a public key on the ack. Production stages the deploy through the workflow-run
 * substrate; the tests here exercise the link's surface against the router
 * directly.
 */
function createTestDeployRouter(): DeployRouter {
  return {
    async deploy() {
      return { publicKey: "aa".repeat(32) };
    },
  };
}

/**
 * Convenience spread for `createHubLink({ ... })` call sites that use a
 * sessions mock.
 */
function withTestDeployBindings(): {
  deployRouter: DeployRouter;
  resolveSenderCrypto: () => undefined;
  lookupInboundMailPolicy: () => ResolvedInboundMailPolicy;
  cacheSenderKey: () => Promise<void>;
  evictSenderKey: () => Promise<void>;
} {
  return {
    deployRouter: createTestDeployRouter(),
    // These tests do not exercise the inbound signature compare, so the verify
    // resolves no cached key and the refresh/evict sinks are no-ops.
    resolveSenderCrypto: () => undefined,
    lookupInboundMailPolicy: () => admitAllInboundMailPolicy,
    cacheSenderKey: async () => undefined,
    evictSenderKey: async () => undefined,
  };
}
import { waitUntil } from "@intx/types/testing";

function createMockSessionManager(): SessionManager {
  return {
    deleteAgentDir: () => Promise.resolve(),
    getSessionId: (_agentAddress: string) => undefined,
  };
}

const TEST_CONFIG: HarnessConfig = {
  sessionId: "ses_test-session-1",
  agentAddress: "agent-1@test.interchange",
  sources: [
    {
      id: "anthropic:claude-sonnet-5",
      provider: "anthropic",
      baseURL: "https://api.anthropic.com",
      credentialId: "sk-test",
      model: "claude-sonnet-5",
    },
  ],
  defaultSource: "anthropic:claude-sonnet-5",
};

const TEST_WORKFLOW: AgentDeployFrame["workflow"] = {
  sources: {},
  sourceRef: {
    source: { kind: "registry", registry: "npmjs" },
    closure: { schemaVersion: "1", topLevel: [], entries: [] },
  },
};

const VALID_MESSAGE = new TextEncoder().encode(
  [
    "From: external@remote.interchange",
    "To: agent-1@test.interchange",
    "Date: Thu, 17 Apr 2026 12:00:00 +0000",
    "Message-ID: <test-1@remote.interchange>",
    "Subject: Hello from hub",
    "Content-Type: text/plain",
    "",
    "Test body",
  ].join("\r\n"),
);

// ---------------------------------------------------------------------------
// Test server
// ---------------------------------------------------------------------------

type TestEnv = {
  server: ReturnType<typeof Bun.serve>;
  router: ReturnType<typeof createSidecarRouter>;
  agentEvents: { addr: string; sid: string; event: unknown }[];
  outboundMail: { rawMessage: string; recipients: string[] }[];
  /**
   * Every frame the sidecar sent, in arrival order. The router consumes frames
   * without reporting them, so a test whose subject is what the SIDECAR emits
   * -- the heartbeat is one -- has this to wait on instead of a duration.
   */
  sidecarFrames: string[];
  /**
   * Send a frame to the sidecar that connected last, for a frame type the
   * hub router does not send but a sidecar still handles.
   */
  sendToSidecar(frame: object): void;
};

function startTestServer(): TestEnv {
  const agentEvents: TestEnv["agentEvents"] = [];
  const outboundMail: TestEnv["outboundMail"] = [];
  const sidecarFrames: TestEnv["sidecarFrames"] = [];

  const router = createSidecarRouter({
    withExecutableWorkflowRun: async (_target, send) => send(),
    ...acceptAnySidecar,
    validateSidecarIdentity: async () => true,
    requestTimeoutMs: 5000,
    lookups: {
      readWorkflowRunRefTips: async () => STOPPED_REF_TIPS,
      authorizeMailSend: permitAllMailSend,
    },
  });
  router.events.on("agent.event", ({ agentAddress, sessionId, event }) => {
    agentEvents.push({ addr: agentAddress, sid: sessionId, event });
  });
  router.events.on(
    "mail.outbound.undelivered",
    ({ rawMessage, recipients }) => {
      outboundMail.push({ rawMessage, recipients });
    },
  );

  const handles: WsHandle[] = [];
  const app = new Hono();
  app.get(
    "/ws",
    upgradeWebSocket((_c) => {
      let handle: WsHandle;
      return {
        onOpen(_evt, ws) {
          handle = {
            send(data: string) {
              ws.send(data);
            },
            close() {
              ws.close();
            },
          };
          handles.push(handle);
          router.handleOpen(handle);
        },
        onMessage(evt, _ws) {
          if (typeof evt.data === "string") {
            sidecarFrames.push(evt.data);
            prepareAllocationFrame(router, evt.data);
            router.handleMessage(handle, evt.data);
          }
        },
        onClose(_evt, _ws) {
          router.handleClose(handle);
        },
      };
    }),
  );

  const server = Bun.serve({
    fetch: app.fetch,
    websocket,
    port: 0,
  });

  return {
    server,
    router,
    agentEvents,
    outboundMail,
    sidecarFrames,
    sendToSidecar(frame) {
      const handle = handles.at(-1);
      if (handle === undefined) {
        throw new Error("No sidecar is connected to the test hub");
      }
      handle.send(JSON.stringify(frame));
    },
  };
}

// A bare hub endpoint that welcomes every hello, answers pings, and records
// every frame the sidecar sends. `send` delivers a frame to the sidecar that
// connected last. `silence` stops answering that connection's pings, so the
// sidecar drops it the way it drops a Hub it can no longer reach.
function startWelcomingHub(onFrame?: (raw: string) => void): {
  server: ReturnType<typeof Bun.serve>;
  frames: string[];
  send(frame: object): void;
  silence(): void;
} {
  const frames: string[] = [];
  const sockets: { send(data: string): void; silenced: boolean }[] = [];
  const app = new Hono();
  app.get(
    "/ws",
    upgradeWebSocket((_c) => {
      const socket = {
        send(_data: string): void {
          throw new Error("The test hub socket is not open yet");
        },
        silenced: false,
      };
      return {
        onOpen(_evt, ws) {
          socket.send = (data) => {
            ws.send(data);
          };
          sockets.push(socket);
        },
        onMessage(evt, ws) {
          if (typeof evt.data !== "string") return;
          frames.push(evt.data);
          onFrame?.(evt.data);
          const frame: { type: string } = JSON.parse(evt.data);
          if (frame.type === "hello") {
            ws.send(JSON.stringify({ type: "welcome", routed: [] }));
          }
          if (frame.type === "ping" && !socket.silenced) {
            ws.send(JSON.stringify({ type: "pong" }));
          }
        },
      };
    }),
  );
  const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });
  const current = () => {
    const socket = sockets.at(-1);
    if (socket === undefined) {
      throw new Error("No sidecar is connected to the test hub");
    }
    return socket;
  };
  return {
    server,
    frames,
    send(frame) {
      current().send(JSON.stringify(frame));
    },
    silence() {
      current().silenced = true;
    },
  };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

// Longer than the runner's budget, so an acknowledgement, not the clock,
// settles each workflow control request.
const CONTROL_TIMEOUT_MS = 60_000;

// The ref tips a stopped test worker reports, which the test Hub holds.
const STOPPED_REF_TIPS = {
  "refs/heads/main": "c".repeat(40),
  "refs/heads/events": null,
};

const env = startTestServer();

afterAll(async () => {
  await env.server.stop(true);
});

describe("sidecar↔hub integration", () => {
  test("advertises configured capacity in hello", async () => {
    const capacity = {
      maxActiveDeployments: 512,
      maxRetainedDeployments: 1024,
    };
    const hello =
      Promise.withResolvers<Extract<SidecarFrame, { type: "hello" }>>();
    const hub = startWelcomingHub((raw) => {
      const frame = SidecarFrame.assert(JSON.parse(raw));
      if (frame.type === "hello") hello.resolve(frame);
    });
    const client = createHubLink({
      capacity,
      hubURL: `ws://localhost:${hub.server.port}/ws`,
      sidecarId: "capacity-advertisement",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
    });
    try {
      client.connect();
      expect((await hello.promise).capacity).toEqual(capacity);
    } finally {
      client.close();
      await hub.server.stop(true);
    }
  });

  test.each([true, false])(
    "preserves only a proven deployment rejection across the link: %s",
    async (rejected) => {
      const hello = Promise.withResolvers<undefined>();
      const answered = Promise.withResolvers<SidecarFrame>();
      const hub = startWelcomingHub((raw) => {
        const frame = SidecarFrame.assert(JSON.parse(raw));
        if (frame.type === "hello") hello.resolve(undefined);
        if (frame.type === "agent.deploy.error") answered.resolve(frame);
      });
      const client = createHubLink({
        capacity: DEFAULT_SIDECAR_CAPACITY,
        hubURL: `ws://localhost:${hub.server.port}/ws`,
        sidecarId: "deploy-rejection",
        token: "test-token",
        transport: createInMemoryTransport(),
        sessions: createMockSessionManager(),
        ...withTestDeployBindings(),
        deployRouter: {
          deploy: async () => {
            if (rejected)
              throw new DeploymentRejectedError(
                "capacity_full",
                "No active slot",
              );
            throw new Error("No active slot");
          },
        },
      });
      try {
        client.connect();
        await hello.promise;
        hub.send({
          type: "agent.deploy",
          requestId: "deploy-capacity",
          agentAddress: "run_capacity@example.test",
          generation: 1,
          config: TEST_CONFIG,
          workflow: TEST_WORKFLOW,
        });
        expect(await answered.promise).toEqual({
          type: "agent.deploy.error",
          requestId: "deploy-capacity",
          agentAddress: "run_capacity@example.test",
          generation: 1,
          error: {
            code: rejected ? "capacity_full" : "deployment_failed",
            message: "No active slot",
          },
        });
      } finally {
        client.close();
        await hub.server.stop(true);
      }
    },
  );

  test.each(["kept", "refused"] as const)(
    "forwards a %s retention decision in its control acknowledgement",
    async (retention) => {
      const hello = Promise.withResolvers<undefined>();
      const acknowledged = Promise.withResolvers<SidecarFrame>();
      const hub = startWelcomingHub((raw) => {
        const frame = SidecarFrame.assert(JSON.parse(raw));
        if (frame.type === "hello") hello.resolve(undefined);
        if (
          frame.type === "workflow.control.ack" &&
          frame.requestId === "retain-copy"
        )
          acknowledged.resolve(frame);
      });
      const bindings = withTestDeployBindings();
      const client = createHubLink({
        capacity: DEFAULT_SIDECAR_CAPACITY,
        hubURL: `ws://localhost:${hub.server.port}/ws`,
        sidecarId: "retention-ack",
        token: "test-token",
        transport: createInMemoryTransport(),
        sessions: createMockSessionManager(),
        ...bindings,
        deployRouter: {
          ...bindings.deployRouter,
          control: async () => ({ retention }),
        },
      });
      try {
        client.connect();
        await hello.promise;
        hub.send({
          type: "workflow.control",
          requestId: "retain-copy",
          action: "retain",
          runId: "run_retained",
          agentAddress: "run_retained@example.test",
          generation: 1,
          reason: "The workflow has ended",
        });
        expect(await acknowledged.promise).toEqual({
          type: "workflow.control.ack",
          requestId: "retain-copy",
          retention,
        });
      } finally {
        client.close();
        await hub.server.stop(true);
      }
    },
  );

  test("fits a failed control's error to the bound on sidecar text", async () => {
    const hello = Promise.withResolvers<undefined>();
    const acknowledged = Promise.withResolvers<SidecarFrame>();
    const hub = startWelcomingHub((raw) => {
      const frame = SidecarFrame.assert(JSON.parse(raw));
      if (frame.type === "hello") hello.resolve(undefined);
      if (
        frame.type === "workflow.control.ack" &&
        frame.requestId === "long-error"
      )
        acknowledged.resolve(frame);
    });
    const bindings = withTestDeployBindings();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${hub.server.port}/ws`,
      sidecarId: "long-error",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...bindings,
      deployRouter: {
        ...bindings.deployRouter,
        control: async () => {
          throw new Error("x".repeat(MAX_DEPLOYMENT_ERROR_LENGTH * 2));
        },
      },
    });
    try {
      client.connect();
      await hello.promise;
      hub.send({
        type: "workflow.control",
        requestId: "long-error",
        action: "standby",
        runId: "run_long",
        agentAddress: "run_long@example.test",
        generation: 1,
        reason: "Asked for standby",
      });
      expect(await acknowledged.promise).toMatchObject({
        type: "workflow.control.ack",
        requestId: "long-error",
        error: expect.stringMatching(/^x+\.\.\.$/),
      });
    } finally {
      client.close();
      await hub.server.stop(true);
    }
  });

  test("serializes a standby-if-idle notIdle outcome with error and quietForMs on workflow.control.ack", async () => {
    const hello = Promise.withResolvers<undefined>();
    const acknowledged = Promise.withResolvers<SidecarFrame>();
    const hub = startWelcomingHub((raw) => {
      const frame = SidecarFrame.assert(JSON.parse(raw));
      if (frame.type === "hello") hello.resolve(undefined);
      if (
        frame.type === "workflow.control.ack" &&
        frame.requestId === "standby-if-idle-1"
      )
        acknowledged.resolve(frame);
    });
    const bindings = withTestDeployBindings();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${hub.server.port}/ws`,
      sidecarId: "standby-if-idle",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...bindings,
      deployRouter: {
        ...bindings.deployRouter,
        control: async () => ({
          notIdle: {
            reason: "The deployment was not put in standby: still busy",
            quietForMs: 4_567.9,
          },
        }),
      },
    });
    try {
      client.connect();
      await hello.promise;
      hub.send({
        type: "workflow.control",
        requestId: "standby-if-idle-1",
        action: "standby-if-idle",
        minQuietMs: 10_000,
        runId: "run_idle",
        agentAddress: "run_idle@example.test",
        generation: 1,
        reason: "Put in standby if idle",
      });
      expect(await acknowledged.promise).toEqual({
        type: "workflow.control.ack",
        requestId: "standby-if-idle-1",
        error: "The deployment was not put in standby: still busy",
        quietForMs: 4_567,
      });
    } finally {
      client.close();
      await hub.server.stop(true);
    }
  });

  test("a cancellation finishing after reconnect does not reply on the new connection, and learns its connection closed", async () => {
    const sockets: TestSocket[] = [];
    const stopped = Promise.withResolvers<undefined>();
    class TestSocket extends EventTarget {
      static readonly OPEN = 1;
      readyState = 1;
      readonly sent: string[] = [];
      constructor(_url: string | URL) {
        super();
        sockets.push(this);
      }
      send(raw: string) {
        this.sent.push(raw);
        const frame: unknown = JSON.parse(raw);
        if (
          typeof frame === "object" &&
          frame !== null &&
          "type" in frame &&
          frame.type === "workflow.control.ack" &&
          "requestId" in frame &&
          frame.requestId === "stop"
        ) {
          stopped.resolve(undefined);
        }
      }
      close() {
        this.readyState = 3;
        this.dispatchEvent(new Event("close"));
      }
      receive(frame: unknown) {
        this.dispatchEvent(
          new MessageEvent("message", { data: JSON.stringify(frame) }),
        );
      }
    }
    const originalWebSocket = globalThis.WebSocket;
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- controlled transport double implements the WebSocket members this link uses
    globalThis.WebSocket = TestSocket as unknown as typeof WebSocket;
    const started = Promise.withResolvers<undefined>();
    const release = Promise.withResolvers<undefined>();
    const finished = Promise.withResolvers<undefined>();
    const reconnect = Promise.withResolvers<() => void>();
    let cancelSignal: AbortSignal | undefined;
    const bindings = withTestDeployBindings();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: "ws://localhost/control-test",
      sidecarId: "control-reconnect",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...bindings,
      scheduleReconnect(callback) {
        reconnect.resolve(callback);
        return () => undefined;
      },
      deployRouter: {
        ...bindings.deployRouter,
        async control(frame, { signal }) {
          if (frame.action === "stop") return { refTips: STOPPED_REF_TIPS };
          cancelSignal = signal;
          started.resolve(undefined);
          await release.promise;
          finished.resolve(undefined);
          return {};
        },
      },
    });
    try {
      client.connect();
      const first = sockets[0];
      if (first === undefined) throw new Error("Missing first socket");
      first.dispatchEvent(new Event("open"));
      const command = {
        type: "workflow.control",
        runId: "run_control",
        agentAddress: "run_control@example.test",
        generation: 1,
        reason: "Stop",
      };
      first.receive({ ...command, action: "cancel", requestId: "cancel" });
      await started.promise;
      expect(cancelSignal?.aborted).toBe(false);
      first.close();
      expect(cancelSignal?.aborted).toBe(true);
      (await reconnect.promise)();
      const second = sockets[1];
      if (second === undefined) throw new Error("Missing second socket");
      second.dispatchEvent(new Event("open"));
      release.resolve(undefined);
      await finished.promise;
      second.receive({ ...command, action: "stop", requestId: "stop" });
      await stopped.promise;
      expect(second.sent.map((raw) => JSON.parse(raw))).toEqual([
        {
          type: "hello",
          sidecarId: "control-reconnect",
          token: "test-token",
          capacity: DEFAULT_SIDECAR_CAPACITY,
          incarnations: [],
        },
        {
          type: "workflow.control.ack",
          requestId: "stop",
          refTips: STOPPED_REF_TIPS,
        },
      ]);
      expect(first.sent).toHaveLength(1);
    } finally {
      release.resolve(undefined);
      client.close();
      globalThis.WebSocket = originalWebSocket;
    }
  });

  test("forced stop passes a pending cancellation without releasing its acknowledgement early", async () => {
    const sidecarId = "control-preemption";
    const identity = ensureTestIdentity(sidecarId);
    if (identity.kind !== "allocated")
      throw new Error("Expected allocated identity");
    const connected = Promise.withResolvers<undefined>();
    env.router.events.on("sidecar.allocated.connected", ({ allocationId }) => {
      if (allocationId === identity.allocationId) connected.resolve(undefined);
    });
    const started = Promise.withResolvers<undefined>();
    const release = Promise.withResolvers<undefined>();
    const bindings = withTestDeployBindings();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${env.server.port}/ws`,
      sidecarId,
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...bindings,
      deployRouter: {
        ...bindings.deployRouter,
        async control(frame) {
          if (frame.action === "stop") return { refTips: STOPPED_REF_TIPS };
          started.resolve(undefined);
          await release.promise;
          return {};
        },
      },
    });
    client.connect();
    await connected.promise;
    let cancellationAcknowledged = false;
    const cancel = env.router
      .sendWorkflowControl(
        identity,
        {
          runId: identity.anchorRunId,
          agentAddress: identity.workflowRunAddress,
          action: "cancel",
          reason: "Stop",
        },
        CONTROL_TIMEOUT_MS,
      )
      .then(() => {
        cancellationAcknowledged = true;
      });
    const cancelResult = cancel.catch((cause: unknown) => cause);
    try {
      await Promise.race([started.promise, cancelResult]);
      await env.router.sendWorkflowControl(
        identity,
        {
          runId: identity.anchorRunId,
          agentAddress: identity.workflowRunAddress,
          action: "stop",
          reason: "Grace expired",
        },
        CONTROL_TIMEOUT_MS,
      );
      expect(cancellationAcknowledged).toBe(false);
      release.resolve(undefined);
      expect(await cancelResult).toBeUndefined();
    } finally {
      release.resolve(undefined);
      await cancelResult;
      const disconnected = Promise.withResolvers<undefined>();
      const wasConnected = env.router
        .getConnectedSidecars()
        .includes(sidecarId);
      env.router.events.on("sidecar.disconnect", ({ allocated }) => {
        if (
          allocated.some(
            (binding) => binding.allocationId === identity.allocationId,
          )
        )
          disconnected.resolve(undefined);
      });
      client.close();
      if (wasConnected) await disconnected.promise;
      await new Promise<void>((resolve) => setImmediate(resolve));
    }
  });

  test("sidecar registers with hub on connect", async () => {
    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${env.server.port}/ws`,
      sidecarId: "test-sidecar",
      token: "test-token",

      transport,
      sessions,
      ...withTestDeployBindings(),
    });

    client.connect();
    try {
      await waitUntil(() =>
        env.router.getConnectedSidecars().includes("test-sidecar"),
      );
      expect(env.router.getConnectedSidecars()).toContain("test-sidecar");
    } finally {
      client.close();
      await waitUntil(
        () => !env.router.getConnectedSidecars().includes("test-sidecar"),
      );
    }
  });

  test("hub sends a deploy and the sidecar acks", async () => {
    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${env.server.port}/ws`,
      sidecarId: "sc-create",
      token: "test-token",

      transport,
      sessions,
      ...withTestDeployBindings(),
    });

    client.connect();
    try {
      await waitUntil(() =>
        env.router.getConnectedSidecars().includes("sc-create"),
      );

      await sendAgentDeploy(
        env.router,
        "agent-1@test.interchange",
        TEST_CONFIG,
      );

      // The deploy resolves against the ack; the sidecar stays connected
      // after handling it.
      expect(env.router.getConnectedSidecars()).toContain("sc-create");
    } finally {
      client.close();
      await waitUntil(
        () => !env.router.getConnectedSidecars().includes("sc-create"),
      );
    }
  });

  test("sidecar forwards agent events to hub", async () => {
    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();
    const startLength = env.agentEvents.length;
    // Events are best-effort and go out only once the Hub has routed the
    // incarnation, which the welcome reports.
    const routed = Promise.withResolvers<string[]>();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${env.server.port}/ws`,
      sidecarId: "sc-events",
      token: "test-token",

      transport,
      sessions,
      ...withTestDeployBindings(),
      getIncarnations: () => liveIncarnation("agent-1@test.interchange"),
      onWorkflowAddressesRoutable: (addresses) => {
        routed.resolve(addresses);
      },
    });

    client.connect();
    try {
      expect(await routed.promise).toEqual(["agent-1@test.interchange"]);

      client.sendEvent("agent-1@test.interchange", 1, "sess-1", {
        type: "reactor.start",
        seq: 0,
        data: {},
      });

      await waitUntil(() => env.agentEvents.length > startLength);
      const event = env.agentEvents[env.agentEvents.length - 1];
      expect(event?.addr).toBe("agent-1@test.interchange");
      expect(event?.sid).toBe("sess-1");
      expect(event?.event).toEqual({
        type: "reactor.start",
        seq: 0,
        data: {},
      });
    } finally {
      client.close();
      await waitUntil(
        () => !env.router.getConnectedSidecars().includes("sc-events"),
      );
    }
  });

  test("sidecar forwards outbound mail to hub", async () => {
    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();
    const { generateKeyPair, createEd25519Crypto } = await import(
      "@intx/crypto"
    );
    const kp = await generateKeyPair();
    transport.register("sender@test.interchange", createEd25519Crypto(kp));

    const startLength = env.outboundMail.length;
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${env.server.port}/ws`,
      sidecarId: "sc-mail-out",
      token: "test-token",

      transport,
      sessions,
      ...withTestDeployBindings(),
      getIncarnations: () => liveIncarnation("sender@test.interchange"),
    });

    client.connect();
    try {
      await waitUntil(() =>
        env.router.getConnectedSidecars().includes("sc-mail-out"),
      );

      const senderTransport = transport.getTransportFor(
        "sender@test.interchange",
      );
      await senderTransport.send({
        to: "remote@other.interchange",
        type: "conversation.message",
        content: "Hello from sidecar",
      });

      await waitUntil(() => env.outboundMail.length > startLength);
      const mail = env.outboundMail[env.outboundMail.length - 1];
      expect(mail?.recipients).toEqual(["remote@other.interchange"]);
    } finally {
      client.close();
      await waitUntil(
        () => !env.router.getConnectedSidecars().includes("sc-mail-out"),
      );
    }
  });

  test("disconnect cleans up routing table", async () => {
    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();
    const deploymentAddress = "run_disc1@integration.interchange";

    const bindings = withTestDeployBindings();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${env.server.port}/ws`,
      sidecarId: "sc-disconnect",
      token: "test-token",
      transport,
      sessions,
      ...bindings,
      getIncarnations: () => liveIncarnation(deploymentAddress),
    });

    client.connect();
    // Routability lags the connection: it lands only after the hub routes
    // the incarnations the hello reports, so wait on the routable address
    // directly.
    await waitUntil(() =>
      env.router.getRoutableAddresses().includes(deploymentAddress),
    );

    client.close();
    await waitUntil(
      () => !env.router.getConnectedSidecars().includes("sc-disconnect"),
    );
    expect(env.router.getRoutableAddresses()).not.toContain(deploymentAddress);
  });

  test("sidecar sends pings and hub responds with pongs", async () => {
    const pingEnv = startTestServer();

    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();

    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${pingEnv.server.port}/ws`,
      sidecarId: "sc-ping",
      token: "test-token",

      transport,
      sessions,
      ...withTestDeployBindings(),
      pingIntervalMs: 100,
    });

    try {
      client.connect();
      await waitUntil(() =>
        pingEnv.router.getConnectedSidecars().includes("sc-ping"),
      );

      // The heartbeat closes the link at the first tick that finds no pong
      // within two ping intervals, so the SECOND tick is where a missing pong
      // takes the connection down. Waiting for a third ping therefore waits
      // past that point: the sidecar only reaches it by having been answered.
      const pings = () =>
        pingEnv.sidecarFrames.filter(
          (frame) => JSON.parse(frame).type === "ping",
        );
      await waitUntil(() => pings().length >= 3);

      // The sidecar should still be connected (pongs keep it alive).
      expect(pingEnv.router.getConnectedSidecars()).toContain("sc-ping");
    } finally {
      client.close();
      await pingEnv.server.stop(true);
    }
  });

  test("a Hub pack for any other repo kind is rejected and not applied", async () => {
    const restored: unknown[] = [];
    const hub = startWelcomingHub();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${hub.server.port}/ws`,
      sidecarId: "sc-other-kind-pack",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      applyWorkflowRunPack: async (args) => {
        restored.push(args);
      },
    });
    const rejects = () =>
      hub.frames
        .map((s): { type: string; reason?: string; detail?: string } =>
          JSON.parse(s),
        )
        .filter((frame) => frame.type === "repo.pack.reject");

    client.connect();
    try {
      await waitUntil(() =>
        hub.frames.some((s) => JSON.parse(s).type === "hello"),
      );
      const transfer = {
        agentAddress: "run_other_kind@workflow.test",
        generation: 1,
        repoId: { kind: "skill", id: "asset-1" },
        transferId: "transfer-other-kind",
      };
      hub.send({
        type: "repo.pack.push",
        ...transfer,
        seq: 0,
        data: base64Encode(new Uint8Array([7, 8, 9])),
      });
      hub.send({
        type: "repo.pack.done",
        ...transfer,
        ref: "refs/heads/main",
        commitSha: "c".repeat(40),
      });

      await waitUntil(() => rejects().length > 0);
      expect(rejects()[0]).toMatchObject({
        reason: "corrupt",
        detail: expect.stringContaining("not skill"),
      });
      expect(restored).toEqual([]);
    } finally {
      client.close();
      await hub.server.stop(true);
    }
  });

  test("workflow-run packs route through the restore boundary", async () => {
    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();
    const restoreCalls: {
      agentAddress: string;
      repoId: RepoId;
      ref: string;
      commitSha: string;
      pack: Uint8Array;
    }[] = [];
    const address = "run_restore@workflow.test";
    const repoId: RepoId = {
      kind: "workflow-run",
      id: "run_restore-workflow-test",
    };

    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${env.server.port}/ws`,
      sidecarId: "sc-workflow-restore-route",
      token: "test-token",
      transport,
      sessions,
      ...withTestDeployBindings(),
      applyWorkflowRunPack: async (args) => {
        restoreCalls.push(args);
      },
    });

    client.connect();
    try {
      await waitUntil(() =>
        env.router.getConnectedSidecars().includes("sc-workflow-restore-route"),
      );

      const pack = new Uint8Array([7, 8, 9]);
      await env.router.sendWorkflowRunPackToAllocation(
        allocationTargetFor(env.router, address),
        address,
        pack,
        "refs/heads/events",
        "c".repeat(40),
      );

      expect(restoreCalls).toEqual([
        {
          agentAddress: address,
          repoId,
          ref: "refs/heads/events",
          commitSha: "c".repeat(40),
          pack,
        },
      ]);
    } finally {
      client.close();
      await waitUntil(
        () =>
          !env.router
            .getConnectedSidecars()
            .includes("sc-workflow-restore-route"),
      );
    }
  });

  test("close cancels a pending reconnect scheduled by the previous disconnect", async () => {
    const reconnectEnv = startTestServer();

    // Inject a fake scheduler so we can observe the reconnect callback
    // and the delay it was scheduled with directly, rather than waiting
    // for a real timer. The cancel function nils the captured callback;
    // after close() the callback must be gone, otherwise the bug is
    // present.
    let pendingReconnect: (() => void) | null = null;
    const scheduledDelays: number[] = [];
    const fakeScheduleReconnect: ReconnectScheduler = (cb, delayMs) => {
      pendingReconnect = cb;
      scheduledDelays.push(delayMs);
      return () => {
        pendingReconnect = null;
      };
    };

    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${reconnectEnv.server.port}/ws`,
      sidecarId: "sc-reconnect-race",
      token: "test-token",

      transport,
      sessions,
      ...withTestDeployBindings(),
      scheduleReconnect: fakeScheduleReconnect,
    });

    try {
      client.connect();
      await waitUntil(() =>
        reconnectEnv.router
          .getConnectedSidecars()
          .includes("sc-reconnect-race"),
      );

      // Force a disconnect by stopping the server. The WebSocket fires
      // its close event on the client, which schedules a reconnect
      // through the fake scheduler.
      await reconnectEnv.server.stop(true);
      await waitUntil(() => pendingReconnect !== null);

      // This link supplies no `reconnectDelayMs`, so the delay the seam
      // receives is the link's own `DEFAULT_RECONNECT_DELAY_MS`. Reading
      // it off the injected scheduler is what pins that constant --
      // nothing here measures elapsed time.
      expect(scheduledDelays).toEqual([3_000]);

      // close() must cancel the scheduled reconnect. Without the fix
      // the cancel function never runs and pendingReconnect stays
      // non-null.
      client.close();
      expect(pendingReconnect).toBeNull();
    } finally {
      client.close();
      await reconnectEnv.server.stop(true);
    }
  });

  test("a configured reconnectDelayMs is the delay the reconnect is scheduled with", async () => {
    const reconnectEnv = startTestServer();

    // The other half of the pin above: the sidecar's
    // `SIDECAR_RECONNECT_DELAY_MS` arrives here as `reconnectDelayMs`, so
    // this is where a link that drops the option -- or substitutes its own
    // default for a supplied one -- is caught. The scheduler seam reports
    // the delay as a number, so the assertion needs no clock.
    const configuredDelayMs = 250;
    const scheduledDelays: number[] = [];
    const fakeScheduleReconnect: ReconnectScheduler = (_cb, delayMs) => {
      scheduledDelays.push(delayMs);
      // The callback is never fired, so no second connect attempt runs and
      // there is nothing for close() to cancel.
      return () => undefined;
    };

    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${reconnectEnv.server.port}/ws`,
      sidecarId: "sc-reconnect-delay",
      token: "test-token",
      transport,
      sessions,
      ...withTestDeployBindings(),
      reconnectDelayMs: configuredDelayMs,
      scheduleReconnect: fakeScheduleReconnect,
    });

    try {
      client.connect();
      await waitUntil(() =>
        reconnectEnv.router
          .getConnectedSidecars()
          .includes("sc-reconnect-delay"),
      );

      await reconnectEnv.server.stop(true);
      await waitUntil(() => scheduledDelays.length > 0);

      expect(scheduledDelays).toEqual([configuredDelayMs]);
    } finally {
      client.close();
      await reconnectEnv.server.stop(true);
    }
  });

  test("mailInboundRouter claims an address and skips the legacy fallback", async () => {
    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();
    // The deployment address is what the hub routes mail to. The
    // sidecar reports it in its hello so the hub-side router routes
    // it. Routing a mail.inbound for it goes through the link's switch
    // case, which must consult mailInboundRouter first and -- on a
    // non-null return -- skip transport.deliver and
    // sessions.commitInboundMail.
    const deploymentAddress = "run_mail1@integration.interchange";

    const routed: { address: string; delivery: InboundDelivery }[] = [];
    const mailInboundRouter = {
      tryRoute(
        address: string,
        delivery: InboundDelivery,
      ): Promise<void> | null {
        routed.push({ address, delivery });
        return Promise.resolve();
      },
    };

    const bindings = withTestDeployBindings();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${env.server.port}/ws`,
      sidecarId: "sc-multistep-mail",
      token: "test-token",
      transport,
      sessions,
      ...bindings,
      mailInboundRouter,
      getIncarnations: () => liveIncarnation(deploymentAddress),
    });

    client.connect();
    try {
      await waitUntil(() =>
        env.router.getRoutableAddresses().includes(deploymentAddress),
      );

      const encoded = base64Encode(VALID_MESSAGE);
      const accepted = await env.router.routeMail(
        deploymentAddress,
        encoded,
        "user@integration.interchange",
      );
      expect(accepted).toBe(true);

      await waitUntil(() => routed.length > 0);

      expect(routed).toHaveLength(1);
      expect(routed[0]?.address).toBe(deploymentAddress);
      expect(routed[0]?.delivery.rawMessage).toEqual(VALID_MESSAGE);
      expect(routed[0]?.delivery.authenticatedSender).toBe(
        "user@integration.interchange",
      );
    } finally {
      client.close();
      await waitUntil(
        () => !env.router.getConnectedSidecars().includes("sc-multistep-mail"),
      );
    }
  });

  test("drainInboundRouter dispatches an inbound drain.deliver frame", async () => {
    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();
    const deploymentAddress = "run_drain1@integration.interchange";

    const routed: { agentAddress: string; deadlineMs: number }[] = [];
    const drainInboundRouter = {
      async tryRoute(frame: {
        agentAddress: string;
        deadlineMs: number;
      }): Promise<boolean> {
        routed.push({
          agentAddress: frame.agentAddress,
          deadlineMs: frame.deadlineMs,
        });
        return true;
      },
    };

    const bindings = withTestDeployBindings();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${env.server.port}/ws`,
      sidecarId: "sc-drain-router",
      token: "test-token",
      transport,
      sessions,
      ...bindings,
      drainInboundRouter,
      getIncarnations: () => liveIncarnation(deploymentAddress),
    });

    client.connect();
    try {
      await waitUntil(() =>
        env.router.getRoutableAddresses().includes(deploymentAddress),
      );

      env.router.sendDrain({
        agentAddress: deploymentAddress,
        deadlineMs: 4_321,
      });

      await waitUntil(() => routed.length > 0);

      expect(routed).toHaveLength(1);
      expect(routed[0]?.agentAddress).toBe(deploymentAddress);
      expect(routed[0]?.deadlineMs).toBe(4_321);
    } finally {
      client.close();
      await waitUntil(
        () => !env.router.getConnectedSidecars().includes("sc-drain-router"),
      );
    }
  });

  const OLD_FRAME_SOURCE = {
    id: "primary",
    provider: "anthropic",
    baseURL: "https://api.anthropic.com",
    credentialId: "sk-primary",
    model: "claude-primary",
  };

  // An older hub can still send `sources.update`; send it raw and return the
  // sidecar's answer to it.
  async function answerToSourcesUpdate(
    agentAddress: string,
    requestId: string,
  ): Promise<{ type?: string; error?: string }> {
    env.sendToSidecar({
      type: "sources.update",
      requestId,
      agentAddress,
      generation: 1,
      sources: [OLD_FRAME_SOURCE],
      defaultSource: "primary",
    });
    const answer = () =>
      env.sidecarFrames
        .map((raw): { requestId?: string; type?: string; error?: string } =>
          JSON.parse(raw),
        )
        .find((frame) => frame.requestId === requestId);
    await waitUntil(() => answer() !== undefined);
    const found = answer();
    if (found === undefined) throw new Error("no answer");
    return found;
  }

  test("an old sources.update is answered with session.error", async () => {
    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();
    const deploymentAddress = "run_srcold@integration.interchange";

    const bindings = withTestDeployBindings();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${env.server.port}/ws`,
      sidecarId: "sc-sources-old",
      token: "test-token",
      transport,
      sessions,
      ...bindings,
      getIncarnations: () => liveIncarnation(deploymentAddress),
    });

    client.connect();
    try {
      await waitUntil(() =>
        env.router.getRoutableAddresses().includes(deploymentAddress),
      );
      // The sidecar does not accept a source change on a live deployment.
      // It answers the request so that the hub does not wait for its
      // timeout, and the link stays up for the next frame.
      const answer = await answerToSourcesUpdate(
        deploymentAddress,
        "sources-old",
      );
      expect(answer.type).toBe("session.error");
      expect(answer.error).toMatch(/sources\.update is not supported/);
      expect(env.router.getConnectedSidecars()).toContain("sc-sources-old");
    } finally {
      client.close();
      await waitUntil(
        () => !env.router.getConnectedSidecars().includes("sc-sources-old"),
      );
    }
  });

  test("two pushes to the same (repoId, ref) reach the Hub one at a time", async () => {
    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();

    // The order in which the sidecar writes each `repo.pack.done` frame to
    // its socket and the Hub answers each push. The spy logs a frame as the
    // sidecar sends it, before the Hub sees it, so the log shows when the
    // sender put each push on the wire.
    const events: string[] = [];
    const transferIds: string[] = [];
    let running = 0;
    let maxRunning = 0;
    let receiveCount = 0;
    const aEntered = Promise.withResolvers<undefined>();
    const releaseA = Promise.withResolvers<undefined>();
    const wfrRouter = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...acceptAnySidecar,
      validateSidecarIdentity: async () => true,
      requestTimeoutMs: 5000,
      lookups: {
        authorizeMailSend: permitAllMailSend,
        async receiveWorkflowRunPack(_repoId, _pack, _ref, _commitSha) {
          receiveCount += 1;
          const isA = receiveCount === 1;
          running += 1;
          maxRunning = Math.max(maxRunning, running);
          try {
            if (isA) {
              aEntered.resolve(undefined);
              await releaseA.promise;
              events.push("answer A");
              return { accepted: false, reason: "corrupt" };
            }
            events.push("answer B");
            return { accepted: true };
          } finally {
            running -= 1;
          }
        },
      },
    });

    const wfrApp = new Hono();
    wfrApp.get(
      "/ws",
      upgradeWebSocket((_c) => {
        let handle: WsHandle;
        return {
          onOpen(_evt, ws) {
            handle = {
              send(data: string) {
                ws.send(data);
              },
              close() {
                ws.close();
              },
            };
            wfrRouter.handleOpen(handle);
          },
          onMessage(evt, _ws) {
            if (typeof evt.data !== "string") return;
            prepareAllocationFrame(wfrRouter, evt.data);
            wfrRouter.handleMessage(handle, evt.data);
          },
          onClose(_evt, _ws) {
            wfrRouter.handleClose(handle);
          },
        };
      }),
    );

    const wfrServer = Bun.serve({
      fetch: wfrApp.fetch,
      websocket,
      port: 0,
    });

    const welcomed = Promise.withResolvers<boolean>();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${wfrServer.port}/ws`,
      sidecarId: "sc-wfr-serialize",
      token: "test-token",
      transport,
      sessions,
      ...withTestDeployBindings(),
      onWorkflowAddressesRoutable: () => {
        welcomed.resolve(true);
      },
    });

    const originalSend = WebSocket.prototype.send;
    let sendSpy: ReturnType<typeof spyOn> | undefined;
    try {
      sendSpy = spyOn(WebSocket.prototype, "send").mockImplementation(function (
        this: WebSocket,
        data,
      ) {
        if (typeof data === "string") {
          const parsed: unknown = JSON.parse(data);
          if (
            typeof parsed === "object" &&
            parsed !== null &&
            "type" in parsed &&
            parsed.type === "repo.pack.done" &&
            "transferId" in parsed &&
            typeof parsed.transferId === "string"
          ) {
            transferIds.push(parsed.transferId);
            events.push(transferIds.length === 1 ? "done A" : "done B");
          }
        }
        originalSend.call(this, data);
      });
      client.connect();
      await welcomed.promise;

      // Deploy an agent so the sender's outbound pack frames carry a
      // routable address; otherwise the hub drops the push as
      // "unrouted agent" before it ever reaches `receiveWorkflowRunPack`.
      const agentAddress = "serialize-agent@test.interchange";
      await sendAgentDeploy(wfrRouter, agentAddress, TEST_CONFIG);
      await waitUntil(() =>
        wfrRouter.getRoutableAddresses().includes(agentAddress),
      );

      const repoId = {
        kind: "workflow-run",
        // `workflowRunRepoIdForAddress(agentAddress).id`, kept literal so the
        // test pins the repo id.
        id: "serialize-agent-test-interchange",
      } as const;
      const ref = "refs/heads/events";
      const commitSha = "a".repeat(40);
      const pack = new Uint8Array([1, 2, 3, 4, 5]);

      // Both pushes start in the same tick. A sender that does not hold B
      // writes every frame of both pushes before A reaches the Hub.
      const pushA = client.pushWorkflowRunPack({
        agentAddress,
        generation: 1,
        repoId,
        pack,
        ref,
        commitSha,
        oldSha: null,
      });
      const pushB = client.pushWorkflowRunPack({
        agentAddress,
        generation: 1,
        repoId,
        pack,
        ref,
        commitSha,
        oldSha: null,
      });

      // A's receive is held, so the Hub has not answered A. Only the
      // per-(repoId, ref) queue keeps B off the wire until it does.
      await aEntered.promise;
      expect(events).toEqual(["done A"]);
      releaseA.resolve(undefined);

      await expect(pushA).rejects.toThrow(/reason=corrupt/);
      await pushB;

      expect(maxRunning).toBe(1);
      expect(events).toEqual(["done A", "answer A", "done B", "answer B"]);
      expect(transferIds).toHaveLength(2);
      expect(new Set(transferIds).size).toBe(2);
    } finally {
      sendSpy?.mockRestore();
      client.close();
      await waitUntil(
        () => !wfrRouter.getConnectedSidecars().includes("sc-wfr-serialize"),
      );
      await wfrServer.stop(true);
    }
  });

  test.each(["corrupt", "path_violation"] as const)(
    "a push the Hub rejects is not resent (%s)",
    async (reason) => {
      const doneFrames: string[] = [];
      const rejectingRouter = createSidecarRouter({
        withExecutableWorkflowRun: async (_target, send) => send(),
        ...acceptAnySidecar,
        validateSidecarIdentity: async () => true,
        requestTimeoutMs: 5000,
        lookups: {
          async receiveWorkflowRunPack() {
            return { accepted: false, reason };
          },
        },
      });
      const rejectingApp = new Hono();
      rejectingApp.get(
        "/ws",
        upgradeWebSocket((_c) => {
          let handle: WsHandle;
          return {
            onOpen(_evt, ws) {
              handle = {
                send(data: string) {
                  ws.send(data);
                },
                close() {
                  ws.close();
                },
              };
              rejectingRouter.handleOpen(handle);
            },
            onMessage(evt, _ws) {
              if (typeof evt.data !== "string") return;
              if (evt.data.includes('"repo.pack.done"'))
                doneFrames.push(evt.data);
              prepareAllocationFrame(rejectingRouter, evt.data);
              rejectingRouter.handleMessage(handle, evt.data);
            },
            onClose(_evt, _ws) {
              rejectingRouter.handleClose(handle);
            },
          };
        }),
      );
      const rejectingServer = Bun.serve({
        fetch: rejectingApp.fetch,
        websocket,
        port: 0,
      });
      const welcomed = Promise.withResolvers<boolean>();
      const client = createHubLink({
        capacity: DEFAULT_SIDECAR_CAPACITY,
        hubURL: `ws://localhost:${rejectingServer.port}/ws`,
        sidecarId: "sc-wfr-no-retry",
        token: "test-token",
        transport: createInMemoryTransport(),
        sessions: createMockSessionManager(),
        ...withTestDeployBindings(),
        onWorkflowAddressesRoutable: () => {
          welcomed.resolve(true);
        },
      });

      client.connect();
      try {
        await welcomed.promise;
        const agentAddress = "no-retry-agent@test.interchange";
        await sendAgentDeploy(rejectingRouter, agentAddress, TEST_CONFIG);
        await waitUntil(() =>
          rejectingRouter.getRoutableAddresses().includes(agentAddress),
        );

        const pushed = client.pushWorkflowRunPack({
          agentAddress,
          generation: 1,
          repoId: {
            kind: "workflow-run",
            id: "no-retry-agent-test-interchange",
          },
          pack: new Uint8Array([1, 2, 3]),
          ref: "refs/heads/events",
          commitSha: "b".repeat(40),
          oldSha: "a".repeat(40),
        });

        await expect(pushed).rejects.toThrow(new RegExp(`reason=${reason}`));
        expect(doneFrames.map((frame): unknown => JSON.parse(frame))).toEqual([
          expect.objectContaining({ oldSha: "a".repeat(40) }),
        ]);
      } finally {
        client.close();
        await waitUntil(
          () =>
            !rejectingRouter.getConnectedSidecars().includes("sc-wfr-no-retry"),
        );
        await rejectingServer.stop(true);
      }
    },
  );

  test("a push the Hub refuses for its old tip carries the Hub's ref tip", async () => {
    const hub = startWelcomingHub();
    const welcomed = Promise.withResolvers<boolean>();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${hub.server.port}/ws`,
      sidecarId: "sc-wfr-ref-tip",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      onWorkflowAddressesRoutable: () => {
        welcomed.resolve(true);
      },
    });
    const agentAddress = "ref-tip-agent@test.interchange";
    const repoId: RepoId = {
      kind: "workflow-run",
      id: "ref-tip-agent-test-interchange",
    };

    client.connect();
    try {
      await welcomed.promise;
      const pushed = client.pushWorkflowRunPack({
        agentAddress,
        generation: 1,
        repoId,
        pack: new Uint8Array([1, 2, 3]),
        ref: "refs/heads/events",
        commitSha: "b".repeat(40),
        oldSha: "a".repeat(40),
      });
      const done = () =>
        hub.frames
          .map((raw): { type: string; transferId?: string } => JSON.parse(raw))
          .find((frame) => frame.type === "repo.pack.done");
      await waitUntil(() => done() !== undefined);
      hub.send({
        type: "repo.pack.reject",
        agentAddress,
        repoId,
        transferId: done()?.transferId,
        reason: "incorrect_old_value",
        refTip: "c".repeat(40),
      });

      const rejection: unknown = await pushed.catch((error: unknown) => error);
      expect(rejection).toBeInstanceOf(PackRejectedError);
      expect(rejection).toMatchObject({
        reason: "incorrect_old_value",
        refTip: "c".repeat(40),
      });
    } finally {
      client.close();
      await hub.server.stop(true);
    }
  });
});

describe("initial handshake on connect", () => {
  test("reports every held incarnation and holds reports until the welcome", async () => {
    const frames: string[] = [];
    const sockets: { send(data: string): void }[] = [];
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        onOpen(_evt, ws) {
          sockets.push(ws);
        },
        onMessage(evt, _ws) {
          if (typeof evt.data === "string") {
            frames.push(evt.data);
          }
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });

    const fullError = "Its workflow child ended itself: ".padEnd(
      MAX_DEPLOYMENT_ERROR_LENGTH,
      "x",
    );
    const incarnations = [
      {
        address: "live@integration.interchange",
        generation: 3,
        state: "live" as const,
      },
      {
        address: "deploying@integration.interchange",
        generation: 1,
        state: "deploying" as const,
      },
      {
        address: "leaving@integration.interchange",
        generation: 2,
        state: "tearing-down" as const,
        error: fullError,
      },
      {
        address: "kept@integration.interchange",
        generation: 4,
        state: "stopped" as const,
        retention: "kept" as const,
        error: fullError,
      },
    ];
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-hello",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      getIncarnations: () => incarnations,
    });
    const types = () =>
      frames.map((raw) => {
        const frame: { type: string } = JSON.parse(raw);
        return frame.type;
      });

    client.connect();
    try {
      // An event is best-effort and goes nowhere before the welcome, and so
      // does a stop report, which the sidecar sends again after it; a woken
      // report and the register are owed and wait for it.
      client.sendEvent("live@integration.interchange", 3, "sess-queued", {
        type: "reactor.start",
        seq: 0,
        data: {},
      });
      const stopped = {
        agentAddress: "live@integration.interchange",
        generation: 3,
        error: fullError,
        refTips: { "refs/heads/main": "c".repeat(40) },
      };
      client.sendDeploymentStopped(stopped);
      const woken = {
        agentAddress: "live@integration.interchange",
        generation: 3,
        reason: "Woken by mail",
      };
      client.sendDeploymentWoken(woken);
      client.sendSignalCorrelationRegister({
        correlationId: "corr-queued",
        runId: "run-1",
        anchorRunId: "anchor-1",
        agentAddress: "live@integration.interchange",
        generation: 3,
        kind: "approval",
        approvalSnapshot: {
          name: "tool",
          description: "a tool",
          inputSchema: {},
          arguments: {},
        },
      });

      await waitUntil(() => types().includes("hello"));
      expect(types()).toEqual(["hello"]);
      const hello: { sidecarId: string; incarnations: unknown } = JSON.parse(
        frames[0]!,
      );
      expect(hello.sidecarId).toBe("sc-hello");
      expect(hello.incarnations).toEqual(incarnations);

      sockets[0]!.send(JSON.stringify({ type: "welcome", routed: [] }));
      await waitUntil(() => types().includes("signal.correlation.register"));
      expect(types()).toEqual([
        "hello",
        "deployment.woken",
        "signal.correlation.register",
      ]);
      expect(JSON.parse(frames[1]!)).toEqual({
        type: "deployment.woken",
        ...woken,
      });

      client.sendDeploymentStopped(stopped);
      await waitUntil(() => types().includes("deployment.stopped"));
      expect(JSON.parse(frames.at(-1)!)).toEqual({
        type: "deployment.stopped",
        ...stopped,
      });
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("a register waiting for the welcome is not retried into the queue", async () => {
    const frames: string[] = [];
    const sockets: { send(data: string): void }[] = [];
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        onOpen(_evt, ws) {
          sockets.push(ws);
        },
        onMessage(evt, _ws) {
          if (typeof evt.data === "string") {
            frames.push(evt.data);
          }
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });
    const armedRetries = new Set<() => void>();
    const fireArmedRetries = () => {
      for (const retry of [...armedRetries]) {
        armedRetries.delete(retry);
        retry();
      }
    };
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-register-held",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      registerAckMaxAttempts: 3,
      scheduleRegisterRetry: (retry) => {
        armedRetries.add(retry);
        return () => armedRetries.delete(retry);
      },
      getIncarnations: () => [],
    });
    const types = () =>
      frames.map((raw) => {
        const frame: { type: string } = JSON.parse(raw);
        return frame.type;
      });

    const register = (correlationId: string) => {
      client.sendSignalCorrelationRegister({
        correlationId,
        runId: "run-1",
        anchorRunId: "anchor-1",
        agentAddress: "live@integration.interchange",
        generation: 1,
        kind: "approval",
        approvalSnapshot: {
          name: "tool",
          description: "a tool",
          inputSchema: {},
          arguments: {},
        },
      });
    };
    const registersFor = (correlationId: string) =>
      frames.filter((raw) => {
        const frame: { type: string; correlationId?: string } = JSON.parse(raw);
        return (
          frame.type === "signal.correlation.register" &&
          frame.correlationId === correlationId
        );
      });

    client.connect();
    try {
      await waitUntil(() => types().includes("hello"));
      register("corr-held");
      // Every retry the held register arms comes due before the welcome; a
      // retry that resends would queue a copy behind the held one.
      expect(armedRetries.size).toBe(1);
      fireArmedRetries();
      expect(armedRetries.size).toBe(0);

      sockets[0]!.send(JSON.stringify({ type: "welcome", routed: [] }));
      await waitUntil(() => registersFor("corr-held").length === 1);
      // The socket delivers in send order, so any copy the welcome flushed
      // arrives before the marker sent after it.
      register("corr-marker");
      await waitUntil(() => registersFor("corr-marker").length === 1);
      expect(registersFor("corr-held")).toHaveLength(1);
      expect(types()[0]).toBe("hello");
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("wake reports owed during an outage leave the queue to mail and go out once per incarnation", async () => {
    const frames: string[] = [];
    const sockets: { send(data: string): void; close(): void }[] = [];
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        onOpen(_evt, ws) {
          sockets.push(ws);
        },
        onMessage(evt, _ws) {
          if (typeof evt.data === "string") frames.push(evt.data);
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });
    const sender = "run_outage@integration.interchange";
    const sleepers = Array.from(
      { length: 1100 },
      (_, index) => `run_sleeper${String(index)}@integration.interchange`,
    );
    const transport = createInMemoryTransport();
    transport.register(sender, createEd25519Crypto(await generateKeyPair()));
    let reconnect = Promise.withResolvers<() => void>();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-wakes",
      token: "test-token",
      transport,
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      getIncarnations: () =>
        [sender, ...sleepers].map((address) => ({
          address,
          generation: 1,
          state: "live" as const,
        })),
      scheduleReconnect(callback) {
        reconnect.resolve(callback);
        return () => undefined;
      },
    });
    const parsed = () =>
      frames.map((raw) => {
        const frame: {
          type: string;
          agentAddress?: string;
          reason?: string;
          delivered?: boolean;
        } = JSON.parse(raw);
        return frame;
      });
    const hellos = () =>
      parsed().filter((frame) => frame.type === "hello").length;
    // Each connection's frames, from its hello on.
    const sinceHello = (count: number) => {
      const all = parsed();
      let seen = 0;
      const start = all.findIndex(
        (frame) => frame.type === "hello" && (seen += 1) === count,
      );
      return start < 0 ? [] : all.slice(start);
    };
    const welcome = async (index: number) => {
      await waitUntil(() => hellos() === index + 1);
      sockets[index]!.send(JSON.stringify({ type: "welcome", routed: [] }));
    };
    const dropAndReconnect = async () => {
      sockets[sockets.length - 1]!.close();
      const callback = await reconnect.promise;
      reconnect = Promise.withResolvers<() => void>();
      return callback;
    };
    const mail = (content: string) =>
      transport.getTransportFor(sender).send({
        to: "remote@example.test",
        type: "conversation.message",
        content,
      });
    // A mail goes out to be routed, then again marked delivered for audit.
    const mailed = (count: number) =>
      parsed().filter(
        (frame) => frame.type === "mail.outbound" && frame.delivered !== true,
      ).length === count;

    client.connect();
    try {
      await welcome(0);
      const resume = await dropAndReconnect();
      for (const address of sleepers) {
        client.sendDeploymentWoken({
          agentAddress: address,
          generation: 1,
          reason: "Woken by timer",
        });
      }
      // A later wake of the same incarnation replaces the one held for it,
      // and one the sidecar no longer holds is not reported.
      client.sendDeploymentWoken({
        agentAddress: sleepers[0]!,
        generation: 1,
        reason: "Woken by mail",
      });
      client.sendDeploymentWoken({
        agentAddress: "run_gone@integration.interchange",
        generation: 1,
        reason: "Woken by mail",
      });
      await mail("mail during the outage");

      resume();
      await welcome(1);
      await waitUntil(() => mailed(1));
      const second = sinceHello(2);
      const woken = second.filter((frame) => frame.type === "deployment.woken");
      expect(woken.map((frame) => frame.agentAddress)).toEqual(sleepers);
      expect(woken[0]?.reason).toBe("Woken by mail");
      expect(second.findIndex((frame) => frame.type === "mail.outbound")).toBe(
        1 + sleepers.length,
      );

      // A report the Hub already has is not sent again on the next connection.
      (await dropAndReconnect())();
      await welcome(2);
      await mail("mail after the next reconnect");
      await waitUntil(() => mailed(2));
      expect(
        sinceHello(3).some((frame) => frame.type === "deployment.woken"),
      ).toBe(false);
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("an outage that fills the queue drops audit copies before it refuses mail to route", async () => {
    const frames: string[] = [];
    const sockets: { send(data: string): void }[] = [];
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        onOpen(_evt, ws) {
          sockets.push(ws);
        },
        onMessage(evt, _ws) {
          if (typeof evt.data === "string") frames.push(evt.data);
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });
    const sender = "run_outage@integration.interchange";
    const transport = createInMemoryTransport();
    transport.register(sender, createEd25519Crypto(await generateKeyPair()));
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-outage",
      token: "test-token",
      transport,
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      getIncarnations: () => [
        { address: sender, generation: 1, state: "live" },
      ],
    });
    const send = (index: number) =>
      transport.getTransportFor(sender).send({
        to: "remote@example.test",
        type: "conversation.message",
        content: `mail ${String(index)}`,
      });
    const mailFrames = () =>
      frames.flatMap((raw) => {
        const frame: { type: string; delivered?: boolean } = JSON.parse(raw);
        return frame.type === "mail.outbound" ? [frame] : [];
      });

    client.connect();
    try {
      // The Hub never welcomes, so every send queues a routing frame and an
      // audit copy.
      await waitUntil(() => frames.length > 0);
      for (let index = 0; index < 1024; index += 1) await send(index);
      await expect(send(1024)).rejects.toThrow(
        "The outbound queue is full of mail waiting for the Hub",
      );

      sockets[0]!.send(JSON.stringify({ type: "welcome", routed: [] }));
      await waitUntil(() => mailFrames().length === 1024);
      expect(mailFrames().every((frame) => frame.delivered !== true)).toBe(
        true,
      );
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("an outage that fills the queue drops an arriving correlation registration before an audit copy", async () => {
    const frames: string[] = [];
    const sockets: { send(data: string): void }[] = [];
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        onOpen(_evt, ws) {
          sockets.push(ws);
        },
        onMessage(evt, _ws) {
          if (typeof evt.data === "string") frames.push(evt.data);
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });
    const sender = "run_outage_register@integration.interchange";
    const transport = createInMemoryTransport();
    transport.register(sender, createEd25519Crypto(await generateKeyPair()));
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-outage-register",
      token: "test-token",
      transport,
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      getIncarnations: () => [
        { address: sender, generation: 1, state: "live" },
      ],
      // The acker would resend the dropped registration once welcomed, so only
      // the queue may decide whether it reaches the Hub.
      registerAckMaxAttempts: 1,
    });
    const sent = (type: string) =>
      frames.flatMap((raw) => {
        const frame: { type: string; delivered?: boolean } = JSON.parse(raw);
        return frame.type === type ? [frame] : [];
      });

    client.connect();
    try {
      // 512 sends queue 512 frames to route and 512 audit copies, which fills
      // the queue exactly while the Hub has not welcomed the connection.
      await waitUntil(() => frames.length > 0);
      for (let index = 0; index < 512; index += 1) {
        await transport.getTransportFor(sender).send({
          to: "remote@example.test",
          type: "conversation.message",
          content: `mail ${String(index)}`,
        });
      }
      client.sendSignalCorrelationRegister({
        correlationId: "corr-during-outage",
        runId: "run-1",
        anchorRunId: "anchor-1",
        agentAddress: sender,
        generation: 1,
        kind: "approval",
        approvalSnapshot: {
          name: "tool",
          description: "a tool",
          inputSchema: {},
          arguments: {},
        },
      });

      sockets[0]!.send(JSON.stringify({ type: "welcome", routed: [] }));
      await waitUntil(
        () =>
          sent("mail.outbound").length +
            sent("signal.correlation.register").length >=
          1024,
      );
      expect(sent("signal.correlation.register")).toHaveLength(0);
      expect(
        sent("mail.outbound").filter((frame) => frame.delivered === true),
      ).toHaveLength(512);
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("refuses a send that names more than one workflow deployment", async () => {
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({})),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });
    const sender = "run_multi@integration.interchange";
    // Relay-only, as the sidecar's is, so the sender's own copy is relayed.
    const transport = createInMemoryTransport({ relayOnly: true });
    transport.register(sender, createEd25519Crypto(await generateKeyPair()));
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-multi",
      token: "test-token",
      transport,
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      getIncarnations: () => [
        { address: sender, generation: 1, state: "live" },
      ],
    });
    const scoped = transport.getTransportFor(sender);
    try {
      await expect(
        scoped.send({
          to: "run_other@integration.interchange",
          cc: sender,
          type: "conversation.message",
          content: "reply that copies its sender",
        }),
      ).rejects.toThrow("a mail may name only one");
      await expect(
        scoped.send({
          to: "run_other@integration.interchange",
          cc: "person@example.test",
          type: "conversation.message",
          content: "one deployment",
        }),
      ).resolves.toMatchObject({ status: "queued" });
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("sends a hello with no incarnations when none is held", async () => {
    const frames: string[] = [];
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        onMessage(evt, _ws) {
          if (typeof evt.data === "string") {
            frames.push(evt.data);
          }
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });

    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-hello-empty",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      getIncarnations: () => [],
    });

    client.connect();
    try {
      await waitUntil(() => frames.length > 0);
      const parsed = frames.map((raw) => {
        const frame: { type: string; incarnations?: [] } = JSON.parse(raw);
        return frame;
      });
      expect(parsed.map((frame) => frame.type)).toEqual(["hello"]);
      expect(parsed[0]?.incarnations).toEqual([]);
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("blocks every held address from the moment a connection opens until its welcome routes it", async () => {
    const frames: string[] = [];
    const sockets: { send(data: string): void }[] = [];
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        onOpen(_evt, ws) {
          sockets.push(ws);
        },
        onMessage(evt, _ws) {
          if (typeof evt.data === "string") {
            frames.push(evt.data);
          }
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });
    const events: string[] = [];

    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-blocked-at-open",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      getIncarnations: () => [
        {
          address: "restored@integration.interchange",
          generation: 1,
          state: "live",
        },
      ],
      onWorkflowAddressesUnroutable: (addresses) => {
        events.push(`unroutable ${addresses.join(",")}`);
      },
      onWorkflowAddressesRoutable: (addresses) => {
        events.push(`routable ${addresses.join(",")}`);
      },
    });

    client.connect();
    try {
      await waitUntil(() => frames.length > 0);
      expect(events).toEqual(["unroutable restored@integration.interchange"]);

      sockets[0]!.send(
        JSON.stringify({
          type: "welcome",
          routed: [
            { address: "restored@integration.interchange", generation: 1 },
          ],
        }),
      );
      await waitUntil(() => events.length === 2);
      expect(events).toEqual([
        "unroutable restored@integration.interchange",
        "routable restored@integration.interchange",
      ]);
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("hands on the Hub's history tips of every held incarnation the welcome reports, routed or not", async () => {
    const sockets: { send(data: string): void }[] = [];
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        onOpen(_evt, ws) {
          sockets.push(ws);
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });
    const welcomed = Promise.withResolvers<{
      addresses: string[];
      refTips: ReadonlyMap<string, unknown>;
    }>();
    const live = "live@integration.interchange";
    const stopped = "stopped@integration.interchange";
    const tips = {
      "refs/heads/main": "a".repeat(40),
      "refs/heads/events": null,
    };

    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-hub-tips",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      getIncarnations: () => [
        { address: live, generation: 1, state: "live" },
        {
          address: stopped,
          generation: 1,
          state: "stopped",
          error: "the run ended itself",
        },
      ],
      onWorkflowAddressesRoutable: (addresses, refTips) => {
        welcomed.resolve({ addresses, refTips });
      },
    });

    client.connect();
    try {
      await waitUntil(() => sockets.length > 0);
      sockets[0]!.send(
        JSON.stringify({
          type: "welcome",
          routed: [{ address: live, generation: 1 }],
          refTips: {
            [live]: tips,
            [stopped]: tips,
            "not-held@integration.interchange": tips,
          },
        }),
      );
      const { addresses, refTips } = await welcomed.promise;
      expect(addresses).toEqual([live]);
      expect(refTips).toEqual(
        new Map([
          [live, tips],
          [stopped, tips],
        ]),
      );
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("has every held incarnation send its history whole when a Hub older than tips welcomes it", async () => {
    const sockets: { send(data: string): void }[] = [];
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        onOpen(_evt, ws) {
          sockets.push(ws);
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });
    const welcomed = Promise.withResolvers<{
      addresses: string[];
      refTips: ReadonlyMap<string, unknown>;
    }>();
    const live = "live@integration.interchange";
    const stopped = "stopped@integration.interchange";

    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-older-hub",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      getIncarnations: () => [
        { address: live, generation: 1, state: "live" },
        {
          address: stopped,
          generation: 1,
          state: "stopped",
          error: "the run ended itself",
        },
      ],
      onWorkflowAddressesRoutable: (addresses, refTips) => {
        welcomed.resolve({ addresses, refTips });
      },
    });

    client.connect();
    try {
      await waitUntil(() => sockets.length > 0);
      sockets[0]!.send(
        JSON.stringify({
          type: "welcome",
          routed: [{ address: live, generation: 1 }],
        }),
      );
      const { addresses, refTips } = await welcomed.promise;
      expect(addresses).toEqual([live]);
      expect(refTips).toEqual(
        new Map([
          [live, {}],
          [stopped, {}],
        ]),
      );
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("reconnects when the Hub does not answer hello in time", async () => {
    const frames: string[] = [];
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        onMessage(evt, _ws) {
          if (typeof evt.data === "string") {
            frames.push(evt.data);
          }
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });

    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-unanswered",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      welcomeTimeoutMs: 30,
      reconnectDelayMs: 10,
    });

    client.connect();
    try {
      client.sendSignalCorrelationRegister({
        correlationId: "corr-held",
        runId: "run-1",
        anchorRunId: "anchor-1",
        agentAddress: "live@integration.interchange",
        generation: 1,
        kind: "approval",
        approvalSnapshot: {
          name: "tool",
          description: "a tool",
          inputSchema: {},
          arguments: {},
        },
      });
      await waitUntil(
        () => frames.filter((s) => JSON.parse(s).type === "hello").length >= 2,
      );
      // The queued register never went out: no connection was welcomed.
      expect(frames.map((raw) => JSON.parse(raw).type)).toEqual(
        frames.map(() => "hello"),
      );
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("sendSignalCorrelationRegister throws on a registration with no snapshot", () => {
    // Regression cover for the existing fail-loud guard in the producer: the
    // ask rail always carries a snapshot, so a registration without one is a
    // wiring defect the producer refuses to send. The guard fires
    // synchronously before the frame is built, so no connection is needed.
    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: "ws://localhost:1/ws",
      sidecarId: "sc-throw",
      token: "test-token",
      transport,
      sessions,
      ...withTestDeployBindings(),
      getIncarnations: () => [],
    });

    try {
      expect(() =>
        client.sendSignalCorrelationRegister({
          correlationId: "corr-throw",
          runId: "run-1",
          anchorRunId: "dep-1",
          agentAddress: "run_dep@integration.interchange",
          generation: 1,
          kind: "approval",
        }),
      ).toThrow(/corr-throw/);
    } finally {
      client.close();
    }
  });

  test("sendSignalCorrelationRegister ships a register frame carrying the approval snapshot", async () => {
    const { server, frames } = startWelcomingHub();

    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();

    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-register-snapshot",
      token: "test-token",
      transport,
      sessions,
      ...withTestDeployBindings(),
      getIncarnations: () => [],
    });

    const snapshot = {
      name: "charge_card",
      description: "Charge the customer's card",
      inputSchema: { type: "object" },
      arguments: { amount: 100 },
    };

    client.connect();
    try {
      await waitUntil(() => frames.some((s) => JSON.parse(s).type === "hello"));
      client.sendSignalCorrelationRegister({
        correlationId: "corr-1",
        runId: "run-1",
        anchorRunId: "dep-1",
        agentAddress: "run_reg2@integration.interchange",
        generation: 4,
        kind: "approval",
        approvalSnapshot: snapshot,
      });
      await waitUntil(() =>
        frames.some(
          (s) => JSON.parse(s).type === "signal.correlation.register",
        ),
      );
      const frame = frames
        .map((s) => JSON.parse(s))
        .find(
          (f: { type: string }) => f.type === "signal.correlation.register",
        );
      expect(frame.correlationId).toBe("corr-1");
      expect(frame.generation).toBe(4);
      expect(frame.snapshot).toEqual(snapshot);
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("an ack from the hub settles the register retry", async () => {
    const allFrames: string[] = [];
    const app = new Hono();
    // Acks "corr-ack" and deliberately ignores "corr-unacked". The unacked
    // correlation is the test's clock: its watchdog was armed AFTER the acked
    // one and carries the same interval, so its retry cannot reach the socket
    // before a retry of the acked one would have. Seeing it is proof the acked
    // correlation's window has passed, which a pause could only guess at.
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        onMessage(evt, ws) {
          if (typeof evt.data !== "string") return;
          allFrames.push(evt.data);
          const frame: { type: string; correlationId?: string } = JSON.parse(
            evt.data,
          );
          if (frame.type === "hello") {
            ws.send(JSON.stringify({ type: "welcome", routed: [] }));
          }
          if (
            frame.type === "signal.correlation.register" &&
            frame.correlationId === "corr-ack"
          ) {
            ws.send(
              JSON.stringify({
                type: "signal.correlation.register.ack",
                agentAddress: "run_reg_ack@integration.interchange",
                correlationId: frame.correlationId,
              }),
            );
          }
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });

    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();

    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-register-ack",
      token: "test-token",
      transport,
      sessions,
      ...withTestDeployBindings(),
      getIncarnations: () => [],
      // The watchdog here races a real round trip: the ack has to travel the
      // socket and be handled before the acked correlation's own watchdog
      // fires, or the retry this test forbids is the correct behaviour. At
      // thirty milliseconds a loaded machine loses that race -- observed
      // once in five runs of the unit pass at thirty-two workers -- so the
      // interval is several times the loopback trip it surrounds.
      registerAckTimeoutMs: 300,
      registerAckMaxAttempts: 10,
    });

    const registersFor = (correlationId: string): string[] =>
      allFrames.filter((s) => {
        const frame: { type: string; correlationId?: string } = JSON.parse(s);
        return (
          frame.type === "signal.correlation.register" &&
          frame.correlationId === correlationId
        );
      });

    const approvalSnapshot = {
      name: "charge_card",
      description: "Charge the customer's card",
      inputSchema: { type: "object" },
      arguments: { amount: 100 },
    };

    client.connect();
    try {
      await waitUntil(() =>
        allFrames.some((s) => JSON.parse(s).type === "hello"),
      );
      client.sendSignalCorrelationRegister({
        correlationId: "corr-ack",
        runId: "run-1",
        anchorRunId: "dep-1",
        agentAddress: "run_reg_ack@integration.interchange",
        generation: 1,
        kind: "approval",
        approvalSnapshot,
      });
      client.sendSignalCorrelationRegister({
        correlationId: "corr-unacked",
        runId: "run-2",
        anchorRunId: "dep-1",
        agentAddress: "run_reg_ack@integration.interchange",
        generation: 1,
        kind: "approval",
        approvalSnapshot,
      });

      // The unacked correlation's watchdog has fired and resent. Both frames
      // travel the one socket in send order, so a retry of the acked
      // correlation would already be recorded here -- and there is none.
      await waitUntil(() => registersFor("corr-unacked").length >= 2);
      expect(registersFor("corr-ack")).toHaveLength(1);
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("a push before the welcome sends nothing and fails as a lost connection", async () => {
    const allFrames: string[] = [];
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        onMessage(evt, _ws) {
          if (typeof evt.data === "string") allFrames.push(evt.data);
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-push-unwelcomed",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      getIncarnations: () =>
        liveIncarnation("run_early@integration.interchange"),
    });

    client.connect();
    try {
      await waitUntil(() =>
        allFrames.some((s) => JSON.parse(s).type === "hello"),
      );
      await expect(
        client.pushWorkflowRunPack({
          agentAddress: "run_early@integration.interchange",
          generation: 1,
          repoId: {
            kind: "workflow-run",
            id: "run_early-integration-interchange",
          },
          pack: new Uint8Array([1, 2, 3]),
          ref: "refs/heads/events",
          commitSha: "a".repeat(40),
          oldSha: null,
        }),
      ).rejects.toThrow("Connection lost");
      expect(
        allFrames.filter((s) => JSON.parse(s).type.startsWith("repo.pack.")),
      ).toEqual([]);
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("an undeploy of an older generation than the one held leaves it alone", async () => {
    const address = "run_lifecycle@integration.interchange";
    let held: HostedIncarnation | undefined;
    const calls: string[] = [];
    const hub = startWelcomingHub();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${hub.server.port}/ws`,
      sidecarId: "sc-lifecycle",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      deployRouter: {
        async deploy(frame) {
          calls.push(`deploy ${String(frame.generation)}`);
          held = {
            address: frame.agentAddress,
            generation: frame.generation,
            state: "live",
          };
          return { publicKey: "aa".repeat(32) };
        },
        async undeploy(frame) {
          calls.push(`undeploy ${String(frame.generation)}`);
          held = undefined;
        },
      },
      getIncarnations: () => (held === undefined ? [] : [held]),
    });
    const answerTo = async (requestId: string) => {
      const answers = () =>
        hub.frames
          .map((s): { requestId?: string } => JSON.parse(s))
          .filter((frame) => frame.requestId === requestId);
      await waitUntil(() => answers().length > 0);
      return answers()[0];
    };
    const deploy = (requestId: string, generation: number) => {
      hub.send({
        type: "agent.deploy",
        requestId,
        agentAddress: address,
        generation,
        config: TEST_CONFIG,
        workflow: TEST_WORKFLOW,
      });
    };
    const undeploy = (requestId: string, generation: number) => {
      hub.send({
        type: "agent.undeploy",
        requestId,
        agentAddress: address,
        generation,
        reason: "test",
      });
    };

    client.connect();
    try {
      await waitUntil(() =>
        hub.frames.some((s) => JSON.parse(s).type === "hello"),
      );
      deploy("deploy-2", 2);
      expect(await answerTo("deploy-2")).toMatchObject({
        type: "agent.deploy.ack",
        generation: 2,
      });

      // Nothing of generation 1 is held here, so its undeploy does not reach
      // the router.
      undeploy("undeploy-1", 1);
      expect(await answerTo("undeploy-1")).toMatchObject({
        type: "agent.undeploy.ack",
        generation: 1,
      });
      expect(calls).toEqual(["deploy 2"]);

      undeploy("undeploy-2", 2);
      expect(await answerTo("undeploy-2")).toMatchObject({
        type: "agent.undeploy.ack",
        generation: 2,
      });
      expect(calls).toEqual(["deploy 2", "undeploy 2"]);
    } finally {
      client.close();
      await hub.server.stop(true);
    }
  });

  test("an undeploy whose connection closed before its turn still runs, and only its answers are dropped", async () => {
    const address = "run_orphan@integration.interchange";
    const calls: string[] = [];
    const deploying = Promise.withResolvers<boolean>();
    const finishDeploy = Promise.withResolvers<boolean>();
    const retryReceived = Promise.withResolvers<undefined>();
    const hub = startWelcomingHub();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${hub.server.port}/ws`,
      sidecarId: "sc-orphan",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      cacheSenderKey: async () => {
        retryReceived.resolve(undefined);
      },
      pingIntervalMs: 20,
      reconnectDelayMs: 10,
      deployRouter: {
        async deploy() {
          calls.push("deploy");
          deploying.resolve(true);
          await finishDeploy.promise;
          return { publicKey: "aa".repeat(32) };
        },
        async undeploy(frame) {
          calls.push(`undeploy ${frame.requestId}`);
        },
      },
    });
    const hellos = () =>
      hub.frames.filter((s) => JSON.parse(s).type === "hello");

    client.connect();
    try {
      await waitUntil(() => hellos().length === 1);
      hub.send({
        type: "agent.deploy",
        requestId: "deploy-1",
        agentAddress: address,
        generation: 1,
        config: TEST_CONFIG,
        workflow: TEST_WORKFLOW,
      });
      await deploying.promise;
      // The undeploy waits on the address's lane behind the deploy, and the
      // connection that carried it drops before its turn comes.
      hub.send({
        type: "agent.undeploy",
        requestId: "undeploy-1",
        agentAddress: address,
        generation: 1,
        reason: "released",
      });
      hub.silence();
      await waitUntil(() => hellos().length === 2);

      // Retry on the new socket while the original teardown is still queued.
      hub.send({
        type: "agent.undeploy",
        requestId: "undeploy-2",
        agentAddress: address,
        generation: 1,
        reason: "released",
      });
      hub.send({
        type: "sender.key.refresh",
        address: "sentinel@tenant.example",
        publicKey: "aa".repeat(32),
      });
      await retryReceived.promise;
      finishDeploy.resolve(true);
      const answered = () =>
        hub.frames.flatMap((raw) => {
          const frame: { requestId?: string } = JSON.parse(raw);
          return frame.requestId === undefined ? [] : [frame.requestId];
        });
      await waitUntil(() => answered().includes("undeploy-2"));
      expect(calls).toEqual(["deploy", "undeploy undeploy-1"]);
      expect(answered()).toEqual(["undeploy-2"]);
    } finally {
      client.close();
      await hub.server.stop(true);
    }
  });

  test("an undeployed incarnation's queued reports never reach the Hub", async () => {
    const frames: string[] = [];
    const sockets: { send(data: string): void }[] = [];
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        onOpen(_evt, ws) {
          sockets.push(ws);
        },
        onMessage(evt, _ws) {
          if (typeof evt.data === "string") {
            frames.push(evt.data);
          }
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });
    const removed = "run_removed@integration.interchange";
    const neighbour = "run_neighbour@integration.interchange";
    const held = new Map<string, HostedIncarnation>([
      [removed, { address: removed, generation: 1, state: "live" }],
      [neighbour, { address: neighbour, generation: 1, state: "live" }],
    ]);
    const welcomed = Promise.withResolvers<undefined>();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-forget",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      getIncarnations: () => [...held.values()],
      onWorkflowAddressesRoutable: () => {
        welcomed.resolve(undefined);
      },
      deployRouter: {
        async deploy() {
          throw new Error("unused");
        },
        async undeploy(frame) {
          held.delete(frame.agentAddress);
        },
      },
    });
    const register = (agentAddress: string, correlationId: string) => {
      client.sendSignalCorrelationRegister({
        correlationId,
        runId: "run-1",
        anchorRunId: "anchor-1",
        agentAddress,
        generation: 1,
        kind: "approval",
        approvalSnapshot: {
          name: "tool",
          description: "a tool",
          inputSchema: {},
          arguments: {},
        },
      });
    };
    const sent = () =>
      frames.map(
        (raw): { type: string; requestId?: string; correlationId?: string } =>
          JSON.parse(raw),
      );

    client.connect();
    try {
      await waitUntil(() => frames.length > 0);
      register(removed, "corr-removed");
      sockets[0]!.send(
        JSON.stringify({
          type: "agent.undeploy",
          requestId: "undeploy-removed",
          agentAddress: removed,
          generation: 1,
          reason: "released",
        }),
      );
      await waitUntil(() =>
        sent().some((frame) => frame.requestId === "undeploy-removed"),
      );

      sockets[0]!.send(JSON.stringify({ type: "welcome", routed: [] }));
      await welcomed.promise;
      // The welcome sends the queue before the neighbour registers, so a
      // queued register of the removed incarnation would reach the Hub first.
      register(neighbour, "corr-neighbour");
      await waitUntil(() =>
        sent().some((frame) => frame.correlationId === "corr-neighbour"),
      );
      expect(
        sent().filter((frame) => frame.correlationId === "corr-removed"),
      ).toEqual([]);
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("an undeployed incarnation's register retries end with its undeploy", async () => {
    const frames: string[] = [];
    const sockets: { send(data: string): void }[] = [];
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        onOpen(_evt, ws) {
          sockets.push(ws);
        },
        onMessage(evt, _ws) {
          if (typeof evt.data === "string") {
            frames.push(evt.data);
          }
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });
    const removed = "run_removed@integration.interchange";
    const neighbour = "run_neighbour@integration.interchange";
    const held = new Map<string, HostedIncarnation>([
      [removed, { address: removed, generation: 1, state: "live" }],
      [neighbour, { address: neighbour, generation: 1, state: "live" }],
    ]);
    const welcomed = Promise.withResolvers<undefined>();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-forget-retries",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      // Retries that never run out keep the removed register retrying until
      // its undeploy lands, however long that takes.
      registerAckTimeoutMs: 20,
      registerAckMaxAttempts: Number.MAX_SAFE_INTEGER,
      getIncarnations: () => [...held.values()],
      onWorkflowAddressesRoutable: () => {
        welcomed.resolve(undefined);
      },
      deployRouter: {
        async deploy() {
          throw new Error("unused");
        },
        async undeploy(frame) {
          held.delete(frame.agentAddress);
        },
      },
    });
    const register = (agentAddress: string, correlationId: string) => {
      client.sendSignalCorrelationRegister({
        correlationId,
        runId: "run-1",
        anchorRunId: "anchor-1",
        agentAddress,
        generation: 1,
        kind: "approval",
        approvalSnapshot: {
          name: "tool",
          description: "a tool",
          inputSchema: {},
          arguments: {},
        },
      });
    };
    const sent = () =>
      frames.map(
        (raw): { type: string; requestId?: string; correlationId?: string } =>
          JSON.parse(raw),
      );
    const registers = (correlationId: string) =>
      sent().filter((frame) => frame.correlationId === correlationId).length;

    client.connect();
    try {
      await waitUntil(() => frames.length > 0);
      sockets[0]!.send(JSON.stringify({ type: "welcome", routed: [] }));
      await welcomed.promise;
      register(removed, "corr-removed");
      sockets[0]!.send(
        JSON.stringify({
          type: "agent.undeploy",
          requestId: "undeploy-removed",
          agentAddress: removed,
          generation: 1,
          reason: "released",
        }),
      );
      await waitUntil(() =>
        sent().some((frame) => frame.requestId === "undeploy-removed"),
      );
      const beforeUndeploy = registers("corr-removed");
      expect(beforeUndeploy).toBeGreaterThan(0);

      // The neighbour's first retry is due a full retry interval after the
      // undeploy was answered, so a retry of the removed register that the
      // undeploy left running would reach the Hub before it.
      register(neighbour, "corr-neighbour");
      await waitUntil(() => registers("corr-neighbour") >= 2);
      expect(registers("corr-removed")).toBe(beforeUndeploy);
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("a Hub frame for another generation than the one held is refused", async () => {
    const address = "run_refused@integration.interchange";
    const hub = startWelcomingHub();
    const drained: number[] = [];
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${hub.server.port}/ws`,
      sidecarId: "sc-refused",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      getIncarnations: () => [{ address, generation: 2, state: "live" }],
      drainInboundRouter: {
        async tryRoute(frame) {
          drained.push(frame.generation);
          return true;
        },
      },
      credentialsInboundRouter: {
        async tryRoute() {
          return true;
        },
      },
    });

    client.connect();
    try {
      await waitUntil(() =>
        hub.frames.some((s) => JSON.parse(s).type === "hello"),
      );
      // Frames for one address are handled in arrival order, so once the
      // current generation's drain is routed, the two before it were handled.
      hub.send({
        type: "drain.deliver",
        agentAddress: address,
        generation: 1,
        deadlineMs: 10,
      });
      hub.send({
        type: "credentials.update",
        requestId: "credentials-stale",
        agentAddress: address,
        generation: 1,
        delivery: { bindings: [], materials: [] },
      });
      hub.send({
        type: "drain.deliver",
        agentAddress: address,
        generation: 2,
        deadlineMs: 10,
      });
      await waitUntil(() => drained.length > 0);
      expect(drained).toEqual([2]);
      const answer = () =>
        hub.frames
          .map((s): { requestId?: string } => JSON.parse(s))
          .find((frame) => frame.requestId === "credentials-stale");
      await waitUntil(() => answer() !== undefined);
      expect(answer()).toMatchObject({
        type: "session.error",
        error: `${address} generation 2 is hosted here, not generation 1`,
      });
    } finally {
      client.close();
      await hub.server.stop(true);
    }
  });

  test("a Hub frame for an address not held here or not live is refused", async () => {
    const stopped = "run_stopped@integration.interchange";
    const deploying = "run_deploying@integration.interchange";
    const unknown = "run_unknown@integration.interchange";
    const hub = startWelcomingHub();
    const drained: string[] = [];
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${hub.server.port}/ws`,
      sidecarId: "sc-refused-states",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      getIncarnations: () => [
        { address: stopped, generation: 1, state: "stopped" },
        { address: deploying, generation: 1, state: "deploying" },
      ],
      drainInboundRouter: {
        async tryRoute(frame) {
          drained.push(frame.agentAddress);
          return true;
        },
      },
      credentialsInboundRouter: {
        async tryRoute() {
          return true;
        },
      },
    });

    client.connect();
    try {
      await waitUntil(() =>
        hub.frames.some((s) => JSON.parse(s).type === "hello"),
      );
      // Frames for one address are handled in arrival order, so the answer to
      // each address's credentials update proves its drain was handled first.
      for (const address of [stopped, deploying, unknown]) {
        hub.send({
          type: "drain.deliver",
          agentAddress: address,
          generation: 1,
          deadlineMs: 10,
        });
        hub.send({
          type: "credentials.update",
          requestId: `credentials-${address}`,
          agentAddress: address,
          generation: 1,
          delivery: { bindings: [], materials: [] },
        });
      }
      const answer = (address: string) =>
        hub.frames
          .map((s): { requestId?: string } => JSON.parse(s))
          .find((frame) => frame.requestId === `credentials-${address}`);
      await waitUntil(() =>
        [stopped, deploying, unknown].every(
          (address) => answer(address) !== undefined,
        ),
      );
      expect(drained).toEqual([]);
      expect(answer(stopped)).toMatchObject({
        type: "session.error",
        error: `${stopped} generation 1 is stopped`,
      });
      expect(answer(deploying)).toMatchObject({
        type: "session.error",
        error: `${deploying} generation 1 is deploying`,
      });
      expect(answer(unknown)).toMatchObject({
        type: "session.error",
        error: `${unknown} is not hosted here`,
      });
    } finally {
      client.close();
      await hub.server.stop(true);
    }
  });

  test("refuses a Hub pack for an address it holds", async () => {
    const address = "run_held@integration.interchange";
    const repoId = {
      kind: "workflow-run",
      id: "run_held-integration-interchange",
    };
    const applied: string[] = [];
    const hub = startWelcomingHub();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${hub.server.port}/ws`,
      sidecarId: "sc-held-pack",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      getIncarnations: () => [{ address, generation: 2, state: "live" }],
      applyWorkflowRunPack: async (args) => {
        applied.push(args.commitSha);
      },
    });
    const sendPackFor = (transferId: string, generation: number) => {
      hub.send({
        type: "repo.pack.push",
        agentAddress: address,
        generation,
        repoId,
        transferId,
        seq: 0,
        data: "BwgJ",
      });
      hub.send({
        type: "repo.pack.done",
        agentAddress: address,
        generation,
        repoId,
        transferId,
        ref: "refs/heads/events",
        commitSha: "c".repeat(40),
      });
    };
    const answerTo = async (transferId: string) => {
      const answers = () =>
        hub.frames
          .map((raw): { transferId?: string } => JSON.parse(raw))
          .filter((frame) => frame.transferId === transferId);
      await waitUntil(() => answers().length > 0);
      return answers()[0];
    };

    client.connect();
    try {
      await waitUntil(() =>
        hub.frames.some((s) => JSON.parse(s).type === "hello"),
      );
      for (const generation of [2, 1]) {
        sendPackFor(`seed-${String(generation)}`, generation);
        expect(await answerTo(`seed-${String(generation)}`)).toMatchObject({
          type: "repo.pack.reject",
          reason: "conflict",
        });
      }
      expect(applied).toEqual([]);
    } finally {
      client.close();
      await hub.server.stop(true);
    }
  });

  test("an unacked register is retried on the watchdog up to the cap", async () => {
    const allFrames: string[] = [];
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        // Deliberately never ack the register, so the client's watchdog fires.
        onMessage(evt, ws) {
          if (typeof evt.data !== "string") return;
          allFrames.push(evt.data);
          const frame: { type: string } = JSON.parse(evt.data);
          if (frame.type === "hello") {
            ws.send(JSON.stringify({ type: "welcome", routed: [] }));
          }
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });

    const transport = createInMemoryTransport();
    const sessions = createMockSessionManager();

    const welcomed = Promise.withResolvers<undefined>();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-register-retry",
      token: "test-token",
      transport,
      sessions,
      ...withTestDeployBindings(),
      getIncarnations: () => [],
      registerAckTimeoutMs: 40,
      registerAckMaxAttempts: 3,
      onWorkflowAddressesRoutable: () => {
        welcomed.resolve(undefined);
      },
    });

    const registersFor = (correlationId: string): string[] =>
      allFrames.filter((s) => {
        const frame: { type: string; correlationId?: string } = JSON.parse(s);
        return (
          frame.type === "signal.correlation.register" &&
          frame.correlationId === correlationId
        );
      });

    const approvalSnapshot = {
      name: "charge_card",
      description: "Charge the customer's card",
      inputSchema: { type: "object" },
      arguments: { amount: 100 },
    };

    client.connect();
    try {
      // A register sent before the welcome is only queued, and its watchdog
      // gives it up if it fires before the welcome lands.
      await welcomed.promise;
      client.sendSignalCorrelationRegister({
        correlationId: "corr-retry",
        runId: "run-1",
        anchorRunId: "dep-1",
        agentAddress: "run_reg_retry@integration.interchange",
        generation: 1,
        kind: "approval",
        approvalSnapshot,
      });
      // The subject's first retry is on the socket, so its watchdog has
      // fired once.
      await waitUntil(() => registersFor("corr-retry").length >= 2);

      // "corr-late" is the test's clock. Its watchdog is armed after that
      // fire and carries the same interval, so each of its timers falls due
      // after the subject's matching one, and a timer heap fires in due
      // order. Its third send therefore cannot reach the one shared socket
      // before a fourth send of the subject would have.
      client.sendSignalCorrelationRegister({
        correlationId: "corr-late",
        runId: "run-2",
        anchorRunId: "dep-1",
        agentAddress: "run_reg_retry@integration.interchange",
        generation: 1,
        kind: "approval",
        approvalSnapshot,
      });
      await waitUntil(() => registersFor("corr-late").length >= 3);

      // Three sends total (initial plus two retries), then the acker gives
      // up: the fire that would have carried a fourth is the one that found
      // the budget spent.
      expect(registersFor("corr-retry")).toHaveLength(3);
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("a released register is not resent", async () => {
    const allFrames: string[] = [];
    let frameArrived = (): void => undefined;
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        // Never ack, so every register that is not released is resent.
        onMessage(evt, ws) {
          if (typeof evt.data !== "string") return;
          allFrames.push(evt.data);
          frameArrived();
          const frame: { type: string } = JSON.parse(evt.data);
          if (frame.type === "hello") {
            ws.send(JSON.stringify({ type: "welcome", routed: [] }));
          }
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });
    const armedRetries = new Set<() => void>();
    const fireArmedRetries = () => {
      for (const retry of [...armedRetries]) {
        armedRetries.delete(retry);
        retry();
      }
    };

    const welcomed = Promise.withResolvers<undefined>();
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-register-release",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      getIncarnations: () => [],
      registerAckMaxAttempts: 3,
      scheduleRegisterRetry: (retry) => {
        armedRetries.add(retry);
        return () => armedRetries.delete(retry);
      },
      onWorkflowAddressesRoutable: () => {
        welcomed.resolve(undefined);
      },
    });

    const agentAddress = "run_reg_release@integration.interchange";
    const registersFor = (correlationId: string): number =>
      allFrames.filter((s) => {
        const frame: { type: string; correlationId?: string } = JSON.parse(s);
        return (
          frame.type === "signal.correlation.register" &&
          frame.correlationId === correlationId
        );
      }).length;
    const untilRegisters = async (correlationId: string, count: number) => {
      while (registersFor(correlationId) < count) {
        const arrived = Promise.withResolvers<undefined>();
        frameArrived = () => {
          arrived.resolve(undefined);
        };
        if (registersFor(correlationId) >= count) break;
        await arrived.promise;
      }
    };
    const register = (
      correlationId: string,
      runId: string,
      generation: number,
    ): void => {
      client.sendSignalCorrelationRegister({
        correlationId,
        runId,
        anchorRunId: "dep-1",
        agentAddress,
        generation,
        kind: "approval",
        approvalSnapshot: {
          name: "charge_card",
          description: "Charge the customer's card",
          inputSchema: { type: "object" },
          arguments: { amount: 100 },
        },
      });
    };

    client.connect();
    try {
      await welcomed.promise;
      register("corr-retired", "run-1", 1);
      register("corr-ended", "run-2", 1);
      register("corr-other-generation", "run-2", 2);
      // Sent last, so its frames arrive after every other register's.
      register("corr-held", "run-1", 1);
      client.releaseSignalCorrelationRegisters({
        runId: "run-1",
        correlationId: "corr-retired",
        agentAddress,
        generation: 1,
      });
      client.releaseSignalCorrelationRegisters({
        runId: "run-2",
        agentAddress,
        generation: 1,
      });

      fireArmedRetries();
      fireArmedRetries();
      await untilRegisters("corr-held", 3);

      expect(registersFor("corr-retired")).toBe(1);
      expect(registersFor("corr-ended")).toBe(1);
      expect(registersFor("corr-other-generation")).toBe(3);
    } finally {
      client.close();
      await server.stop(true);
    }
  });

  test("a register released while it waits for the link is not sent", async () => {
    const registers: string[] = [];
    const heldArrived = Promise.withResolvers<undefined>();
    const app = new Hono();
    app.get(
      "/ws",
      upgradeWebSocket((_c) => ({
        onMessage(evt, ws) {
          if (typeof evt.data !== "string") return;
          const frame: { type: string; correlationId?: string } = JSON.parse(
            evt.data,
          );
          if (frame.type === "hello") {
            ws.send(JSON.stringify({ type: "welcome", routed: [] }));
          }
          if (frame.type !== "signal.correlation.register") return;
          registers.push(String(frame.correlationId));
          if (frame.correlationId === "corr-held") {
            heldArrived.resolve(undefined);
          }
        },
      })),
    );
    const server = Bun.serve({ fetch: app.fetch, websocket, port: 0 });
    const client = createHubLink({
      capacity: DEFAULT_SIDECAR_CAPACITY,
      hubURL: `ws://localhost:${server.port}/ws`,
      sidecarId: "sc-register-release-queued",
      token: "test-token",
      transport: createInMemoryTransport(),
      sessions: createMockSessionManager(),
      ...withTestDeployBindings(),
      getIncarnations: () => [],
      // No retry fires, so a register reaches the Hub only from the queue.
      scheduleRegisterRetry: () => () => undefined,
    });
    const agentAddress = "run_reg_release_queued@integration.interchange";
    const register = (correlationId: string): void => {
      client.sendSignalCorrelationRegister({
        correlationId,
        runId: "run-1",
        anchorRunId: "dep-1",
        agentAddress,
        generation: 1,
        kind: "approval",
        approvalSnapshot: {
          name: "charge_card",
          description: "Charge the customer's card",
          inputSchema: { type: "object" },
          arguments: { amount: 100 },
        },
      });
    };

    // Both are queued: the link has not connected yet. The queue goes out in
    // order, so the released one would arrive before the held one.
    register("corr-retired");
    register("corr-held");
    client.releaseSignalCorrelationRegisters({
      runId: "run-1",
      correlationId: "corr-retired",
      agentAddress,
      generation: 1,
    });
    client.connect();
    try {
      await heldArrived.promise;

      expect(registers).toEqual(["corr-held"]);
    } finally {
      client.close();
      await server.stop(true);
    }
  });
});

describe("answerMalformedRequestFrame", () => {
  type Answer =
    | SessionErrorFrame
    | AgentDeployErrorFrame
    | AgentUndeployErrorFrame
    | WorkflowControlAckFrame
    | PackRejectFrame;

  test("answers an old sources.update with session.error carrying the requestId", () => {
    const sent: Answer[] = [];
    // `HubFrame` has no `sources.update`, so an older hub's frame fails the
    // top-level parse but keeps its type and requestId.
    const answered = answerMalformedRequestFrame(
      {
        type: "sources.update",
        requestId: "req-1",
        agentAddress: "run_x@example.com",
        sources: [{}],
        defaultSource: "x",
      },
      "sources[0].id must be a string",
      (frame) => sent.push(frame),
    );
    expect(answered).toBe(true);
    expect(sent).toHaveLength(1);
    expect(sent[0]).toMatchObject({
      type: "session.error",
      requestId: "req-1",
      error: expect.stringMatching(/sources\.update is not supported/),
    });
  });

  test("answers a malformed workflow.control with an error ack carrying the requestId", () => {
    const sent: Answer[] = [];
    // An action this sidecar does not know, as a newer Hub could send.
    const answered = answerMalformedRequestFrame(
      {
        type: "workflow.control",
        requestId: "req-control",
        agentAddress: "run_control@example.com",
        generation: 2,
        runId: "run_control",
        action: "not-an-action",
      },
      "action must be a known action",
      (frame) => sent.push(frame),
    );
    expect(answered).toBe(true);
    expect(sent).toEqual([
      {
        type: "workflow.control.ack",
        requestId: "req-control",
        error:
          "malformed workflow.control frame: action must be a known action",
      },
    ]);
  });

  test("answers a malformed agent.deploy with agent.deploy.error naming its request and incarnation", () => {
    const sent: Answer[] = [];
    const answered = answerMalformedRequestFrame(
      {
        type: "agent.deploy",
        requestId: "req-deploy",
        agentAddress: "run_deploy@example.com",
        generation: 3,
      },
      "config must be an object",
      (frame) => sent.push(frame),
    );
    expect(answered).toBe(true);
    expect(sent).toHaveLength(1);
    expect(sent[0]).toMatchObject({
      type: "agent.deploy.error",
      requestId: "req-deploy",
      agentAddress: "run_deploy@example.com",
      generation: 3,
      error: {
        code: "deployment_failed",
        message: expect.stringMatching(/malformed agent.deploy frame/),
      },
    });
  });

  test("does not answer a malformed agent.deploy whose generation is unrecoverable", () => {
    const sent: Answer[] = [];
    const answered = answerMalformedRequestFrame(
      {
        type: "agent.deploy",
        requestId: "req-deploy",
        agentAddress: "run_deploy@example.com",
        generation: "three",
      },
      "generation must be a number",
      (frame) => sent.push(frame),
    );
    expect(answered).toBe(false);
    expect(sent).toHaveLength(0);
  });

  test("drops an unhandled request-shaped frame instead of answering it", () => {
    // A request-shaped frame whose type is in none of the answerable sets
    // (session.error / lifecycle / pack reject) has no requester to
    // answer, so a malformed one is dropped rather than answered.
    for (const frameType of ["some.unhandled.request", "another.unknown"]) {
      const sent: Answer[] = [];
      const answered = answerMalformedRequestFrame(
        {
          type: frameType,
          requestId: "req-2",
          agentAddress: "run_x@example.com",
        },
        "payload must be valid",
        (frame) => sent.push(frame),
      );
      expect(answered).toBe(false);
      expect(sent).toHaveLength(0);
    }
  });

  test("answers a malformed agent.undeploy with agent.undeploy.error", () => {
    const sent: Answer[] = [];
    const answered = answerMalformedRequestFrame(
      {
        type: "agent.undeploy",
        requestId: "req-undeploy",
        agentAddress: "run_undeploy@example.com",
        generation: 2,
      },
      "reason must be a string",
      (frame) => sent.push(frame),
    );
    expect(answered).toBe(true);
    expect(sent[0]).toMatchObject({
      type: "agent.undeploy.error",
      requestId: "req-undeploy",
      agentAddress: "run_undeploy@example.com",
      generation: 2,
      error: expect.stringMatching(/malformed agent.undeploy frame/),
    });
  });

  test.each(["agent.deploy", "agent.undeploy"])(
    "cuts a malformed %s's long validation summary to a reply the Hub accepts",
    (frameType) => {
      const sent: Answer[] = [];
      const answered = answerMalformedRequestFrame(
        {
          type: frameType,
          requestId: "req-long",
          agentAddress: "run_long@example.com",
          generation: 1,
        },
        "x".repeat(MAX_DEPLOYMENT_ERROR_LENGTH * 2),
        (frame) => sent.push(frame),
      );
      expect(answered).toBe(true);
      expect(sent).toHaveLength(1);
      expect(SidecarFrame(sent[0]) instanceof type.errors).toBe(false);
    },
  );

  test("answers a malformed repo.pack frame with repo.pack.reject on its transferId", () => {
    for (const frameType of ["repo.pack.push", "repo.pack.done"]) {
      const sent: Answer[] = [];
      const answered = answerMalformedRequestFrame(
        {
          type: frameType,
          agentAddress: "run_pack@example.com",
          repoId: { kind: "workflow-run", id: "dep-1" },
          transferId: "xfer-1",
          seq: "not-a-number",
        },
        "a nested field is malformed",
        (frame) => sent.push(frame),
      );
      expect(answered).toBe(true);
      expect(sent[0]).toMatchObject({
        type: "repo.pack.reject",
        transferId: "xfer-1",
        reason: "corrupt",
      });
    }
  });

  test("does not answer a repo.pack frame with no recoverable transferId", () => {
    const sent: Answer[] = [];
    const answered = answerMalformedRequestFrame(
      {
        type: "repo.pack.push",
        agentAddress: "run_pack@example.com",
        repoId: { kind: "workflow-run", id: "dep-1" },
      },
      "bad",
      (frame) => sent.push(frame),
    );
    expect(answered).toBe(false);
    expect(sent).toHaveLength(0);
  });

  test("does not answer a repo.pack frame whose repoId is itself malformed", () => {
    const sent: Answer[] = [];
    const answered = answerMalformedRequestFrame(
      {
        type: "repo.pack.push",
        agentAddress: "run_pack@example.com",
        transferId: "xfer-3",
        repoId: { kind: "not-a-real-kind" },
      },
      "bad",
      (frame) => sent.push(frame),
    );
    expect(answered).toBe(false);
    expect(sent).toHaveLength(0);
  });

  test("recovers a non-pack frame that carries a malformed repoId-shaped field", () => {
    // repoId is validated only inside the pack branch, so a requestId- or
    // agentAddress-correlated frame that happens to carry a garbage
    // repoId still recovers through its own correlation key.
    const sent: Answer[] = [];
    const answered = answerMalformedRequestFrame(
      {
        type: "credentials.update",
        requestId: "req-9",
        repoId: { kind: "not-a-real-kind" },
        delivery: {},
      },
      "delivery invalid",
      (frame) => sent.push(frame),
    );
    expect(answered).toBe(true);
    expect(sent[0]).toMatchObject({
      type: "session.error",
      requestId: "req-9",
    });
  });

  test("does not answer a credentials.update with no recoverable requestId", () => {
    const sent: Answer[] = [];
    const answered = answerMalformedRequestFrame(
      { type: "credentials.update", delivery: {} },
      "bad",
      (frame) => sent.push(frame),
    );
    expect(answered).toBe(false);
    expect(sent).toHaveLength(0);
  });

  test("does not answer a fire-and-forget frame even with a requestId present", () => {
    const sent: Answer[] = [];
    const answered = answerMalformedRequestFrame(
      { type: "signal.deliver", agentAddress: "x", requestId: "r" },
      "bad",
      (frame) => sent.push(frame),
    );
    expect(answered).toBe(false);
    expect(sent).toHaveLength(0);
  });

  test("does not answer a frame with no recognizable type", () => {
    const sent: Answer[] = [];
    const answered = answerMalformedRequestFrame(
      { garbage: true },
      "bad",
      (frame) => sent.push(frame),
    );
    expect(answered).toBe(false);
    expect(sent).toHaveLength(0);
  });
});

describe("classifyPackRejectReason", () => {
  test("keeps missing_objects", () => {
    expect(
      classifyPackRejectReason(
        "missing_objects: commit abc is neither in the receiver's store nor in the pack",
      ),
    ).toBe("missing_objects");
  });

  test("classifies a seed that would move existing history as conflict", () => {
    expect(
      classifyPackRejectReason(
        "workflow_run_restore_conflict: refs/heads/main of run@example.com is already at abc here",
      ),
    ).toBe("conflict");
  });

  test("classifies anything else as corrupt", () => {
    expect(
      classifyPackRejectReason(
        "workflow_run_restore_invalid: a Hub pack must restore a workflow-run repo, not skill",
      ),
    ).toBe("corrupt");
  });
});

describe("cleartextTransportWarning", () => {
  test("warns on cleartext ws:// to a non-loopback host", () => {
    expect(
      cleartextTransportWarning("ws://hub.example.com/api/sidecars/ws"),
    ).toContain("cleartext ws://");
    expect(
      cleartextTransportWarning("ws://10.0.0.5:3000/api/sidecars/ws"),
    ).toContain("cleartext ws://");
  });

  test("normalizes the host, so an uppercase remote still warns", () => {
    expect(
      cleartextTransportWarning("ws://HUB.EXAMPLE.COM/api/sidecars/ws"),
    ).toContain("cleartext ws://");
  });

  test("stays silent for cleartext ws:// to a loopback host", () => {
    for (const url of [
      "ws://localhost/api/sidecars/ws",
      "ws://localhost:3000/api/sidecars/ws",
      "ws://127.0.0.1:3000/api/sidecars/ws",
      "ws://[::1]:3000/api/sidecars/ws",
    ]) {
      expect(cleartextTransportWarning(url)).toBeNull();
    }
  });

  test("stays silent for wss:// regardless of host", () => {
    expect(
      cleartextTransportWarning("wss://hub.example.com/api/sidecars/ws"),
    ).toBeNull();
  });

  test("throws on a malformed hub URL rather than reporting no warning", () => {
    expect(() => cleartextTransportWarning("not a url")).toThrow();
  });
});
