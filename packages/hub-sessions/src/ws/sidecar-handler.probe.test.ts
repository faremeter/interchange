import { describe, test, expect } from "bun:test";
import type { ToolPackageManifest } from "@intx/types/tool-packages";
import type { WorkflowDefinitionSource } from "@intx/types/workflow-sources";
import { waitUntil } from "@intx/types/testing";
import { createSidecarRouter } from "./sidecar-handler";
import { type SendProbeArgs } from "./sidecar-contracts";
import { type WsHandle } from "./pending-tracker";
import { helloFrame, sidecarAuth } from "./sidecar-handler.test-helpers";

type TestRouter = ReturnType<typeof createSidecarRouter>;

// Accept-any authentication: probe selection is address-independent, so the
// handshake just needs to succeed to land the sidecar in `connections`.
const acceptAnySidecar = sidecarAuth((sidecarId) => [
  {
    kind: "probe",
    sidecarId,
    allocationId: `allocation-${sidecarId}`,
    tenantId: "tenant-test",
    generation: 1,
  },
]);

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

// Let the async register key-existence gate settle before reading routing.
async function tick(): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, 0));
}

// `sendProbe` is optional on `SidecarRouter` (a capability not every consumer
// implements); the concrete router always provides it. Capture it behind a
// guard so the tests call a definite function without a non-null assertion.
function sendProbe(router: TestRouter, args: SendProbeArgs) {
  return router.sendProbeToAllocation(
    { allocationId: "allocation-sc-1", generation: 1 },
    args,
  );
}

// Register a token-authed sidecar with ZERO addresses -- exactly the
// pre-deploy state a probe selects. Returns the mock socket so the test can
// read the outbound probe frame and drive replies back through it.
async function registerBareSidecar(
  router: TestRouter,
  sidecarId: string,
): Promise<ReturnType<typeof createMockWs>> {
  const ws = createMockWs();
  router.fenceAllocation(`allocation-${sidecarId}`, 1);
  router.handleOpen(ws);
  router.handleMessage(ws, helloFrame(sidecarId, [], "tok"));
  await tick();
  return ws;
}

function findProbeRequestId(
  ws: ReturnType<typeof createMockWs>,
): string | undefined {
  for (const raw of ws.sent) {
    const frame: unknown = JSON.parse(raw);
    if (
      typeof frame === "object" &&
      frame !== null &&
      "type" in frame &&
      frame.type === "workflow.probe.request" &&
      "requestId" in frame &&
      typeof frame.requestId === "string"
    ) {
      return frame.requestId;
    }
  }
  return undefined;
}

// Pull the correlation id off the outbound `workflow.probe.request` the router
// sent to the fake sidecar, so a reply can be minted against it. `sendProbe`
// resolves the connection on an async path, so the frame is not on the socket
// the instant it is called: wait for the frame itself rather than for a turn
// of the event loop to have been enough.
async function probeRequestId(
  ws: ReturnType<typeof createMockWs>,
): Promise<string> {
  let requestId: string | undefined;
  await waitUntil(() => {
    requestId = findProbeRequestId(ws);
    return requestId !== undefined;
  });
  if (requestId === undefined) {
    throw new Error("router sent no workflow.probe.request frame");
  }
  return requestId;
}

const source: WorkflowDefinitionSource = {
  kind: "registry",
  registry: "npmjs",
};

const closure: ToolPackageManifest = {
  schemaVersion: "1",
  topLevel: [{ name: "@acme/workflow", version: "1.0.0" }],
  entries: [
    {
      name: "@acme/workflow",
      version: "1.0.0",
      source: {
        kind: "registry",
        registry: "npmjs",
        integrity: "sha512-deadbeef",
      },
    },
  ],
};

const probeArgs: SendProbeArgs = {
  source,
  closure,
  entry: "./workflow.js",
};

// A minimal projection that satisfies the closed `WorkflowProjectionDefinition`
// wire schema: a single `step`-kind step covered by stepOrder.
const projection = {
  id: "wf-probe",
  triggers: [],
  stepOrder: ["s1"],
  steps: { s1: { kind: "step", id: "s1" } },
};

describe("SidecarRouter workflow probe", () => {
  test("probe-scoped capacity routes no workflow address it reports", async () => {
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...acceptAnySidecar,
      validateSidecarIdentity: async () => true,
    });
    const ws = createMockWs();
    router.fenceAllocation("allocation-sc-1", 1);
    router.handleOpen(ws);
    router.handleMessage(
      ws,
      helloFrame(
        "sc-1",
        [{ address: "workflow@example.test", generation: 1, state: "live" }],
        "tok",
      ),
    );
    await waitUntil(() =>
      ws.sent.some((raw) => raw.includes('"agent.undeploy"')),
    );

    expect(ws.closed).toBe(false);
    expect(router.getRoutableAddresses()).toEqual([]);
    expect(ws.sent.map((raw): unknown => JSON.parse(raw))).toContainEqual({
      type: "agent.undeploy",
      requestId: expect.any(String),
      agentAddress: "workflow@example.test",
      generation: 1,
      reason: "The Hub does not keep this incarnation on this sidecar",
    });
  });

  test("probe-scoped capacity cannot send mail for an address it does not host", async () => {
    let persisted = false;
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...acceptAnySidecar,
      validateSidecarIdentity: async () => true,
      lookups: {
        async persistMail() {
          persisted = true;
          return [];
        },
      },
    });
    const ws = await registerBareSidecar(router, "sc-1");

    router.handleMessage(
      ws,
      JSON.stringify({
        type: "mail.outbound",
        senderAddress: "probe@example.test",
        generation: 1,
        rawMessage: "From: probe@example.test\r\n\r\nnope",
        recipients: ["outside@example.test"],
        delivered: true,
      }),
    );
    await tick();

    expect(persisted).toBe(false);
    expect(ws.closed).toBe(false);
  });

  test("happy path resolves with the sidecar's inert probe result", async () => {
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...acceptAnySidecar,
      validateSidecarIdentity: async () => true,
    });
    const ws = await registerBareSidecar(router, "sc-1");

    const promise = sendProbe(router, probeArgs);
    const requestId = await probeRequestId(ws);

    const grants = ["tool:send_mail", "mail.address:wf@local"];
    const wireHash = "abc123";
    // The un-flattened walk snapshot rides the frame alongside the flattened
    // `grants`, carrying the per-step `grantEffects` map (a `tool:` grant gated
    // behind approval) and the definition's `grantRequirements` that the
    // flattened union discards.
    const grantWalkSnapshot = {
      perStep: [
        {
          stepId: "s1",
          grants: ["tool:send_mail", "mail.address:wf@local"],
          grantEffects: { "tool:send_mail": "ask" as const },
        },
      ],
      grantRequirements: [
        { resource: "mailbox", action: "send", source: "creator" as const },
      ],
    };
    router.handleMessage(
      ws,
      JSON.stringify({
        type: "workflow.probe.result",
        requestId,
        projection,
        grants,
        grantWalkSnapshot,
        wireHash,
      }),
    );

    await expect(promise).resolves.toEqual({
      projection,
      grants,
      grantWalkSnapshot,
      wireHash,
    });
  });

  test("a workflow.probe.error reply rejects the probe with its error", async () => {
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...acceptAnySidecar,
      validateSidecarIdentity: async () => true,
    });
    const ws = await registerBareSidecar(router, "sc-1");

    const promise = sendProbe(router, probeArgs);
    const requestId = await probeRequestId(ws);

    router.handleMessage(
      ws,
      JSON.stringify({
        type: "workflow.probe.error",
        requestId,
        error: "evaluation threw",
      }),
    );

    await expect(promise).rejects.toThrow("evaluation threw");
  });

  test("no reply rejects the probe after probeTimeoutMs", async () => {
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...acceptAnySidecar,
      validateSidecarIdentity: async () => true,
      probeTimeoutMs: 20,
    });
    await registerBareSidecar(router, "sc-1");

    const promise = sendProbe(router, probeArgs);

    await expect(promise).rejects.toThrow(/timed out after 20ms/);
  });

  test("disconnect sweeps the in-flight probe and rejects it", async () => {
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...acceptAnySidecar,
      validateSidecarIdentity: async () => true,
    });
    const ws = await registerBareSidecar(router, "sc-1");

    const promise = sendProbe(router, probeArgs);
    // The request frame on the socket says the probe is registered as pending:
    // the tracker stores its entry before the frame is sent.
    await probeRequestId(ws);
    // The probe never enters the address maps, so handleClose's ws-keyed sweep
    // is its only disconnect cleanup.
    router.handleClose(ws);

    await expect(promise).rejects.toThrow(/sc-1 disconnected/);
  });

  test("an empty connection registry throws immediately", async () => {
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...acceptAnySidecar,
      validateSidecarIdentity: async () => true,
    });

    router.fenceAllocation("allocation-sc-1", 1);
    await expect(sendProbe(router, probeArgs)).rejects.toThrow(
      "Allocated sidecar is not connected",
    );
  });
});
