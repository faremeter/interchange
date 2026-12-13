// Helpers the standby tests share: put a deployment in standby over the link,
// or drive the lifecycle service's sweep to it as the Hub does.

import { sidecar as sidecarTable, sidecarAllocation } from "@intx/db/schema";
import {
  WorkflowControlHistoryPendingError,
  createWorkflowHistoryReceiveTracker,
  createWorkflowLifecycleService,
  createWorkflowRunReader,
} from "@intx/hub-sessions";
import type { TestDb } from "@intx/test-harness/db-harness";

import {
  fireMailTrigger,
  waitFor,
  type DeployFlowEnv,
  type FireMailTriggerOpts,
} from "../hub-agent/lib/deploy-flow-env";

// Longer than any test's budget, so the worker's acknowledgement, not the
// clock, settles a control request.
export const CONTROL_TIMEOUT_MS = 300_000;

const MANIFEST_DIGEST = "1".repeat(64);

type AllocationTarget = { allocationId: string; generation: number };

export async function sendMailAndWaitForReceipt(
  env: DeployFlowEnv,
  address: string,
  options: FireMailTriggerOpts & { messageId: string },
): Promise<void> {
  const received = Promise.withResolvers<undefined>();
  const unsubscribe = env.hub.router.events.on(
    "mail.inbound.acknowledged",
    (ack) => {
      if (ack.agentAddress === address && ack.messageId === options.messageId) {
        received.resolve(undefined);
      }
    },
  );
  try {
    await fireMailTrigger(env, address, { ...options, trackDelivery: true });
    await received.promise;
  } finally {
    unsubscribe();
  }
}

// The standby attempt can overtake the child's last pushes; a repeated one
// answers again once that history has landed.
export async function putInStandby(
  env: DeployFlowEnv,
  target: AllocationTarget,
): Promise<void> {
  await waitFor(
    async () => {
      try {
        await env.hub.router.putAllocationInStandby(
          target,
          "standby",
          CONTROL_TIMEOUT_MS,
        );
        return true;
      } catch (error) {
        if (error instanceof WorkflowControlHistoryPendingError) return false;
        throw error;
      }
    },
    { diagnostics: env.sidecarDiagnostics },
  );
}

async function seedAllocation(
  db: TestDb["db"],
  ids: { tenantId: string; deploymentId: string; sidecarId: string },
  target: AllocationTarget,
): Promise<void> {
  const provisioner = {
    provisionerId: "test",
    provisionerApiVersion: 2 as const,
    provisionerBindingFingerprint: "test:1",
    adapterManifestDigest: MANIFEST_DIGEST,
  };
  await db.insert(sidecarTable).values({
    id: ids.sidecarId,
    tokenHashSha256: new Uint8Array(32),
    ...provisioner,
  });
  await db.insert(sidecarAllocation).values({
    id: target.allocationId,
    tenantId: ids.tenantId,
    anchorRunId: ids.deploymentId,
    ...provisioner,
    maxDisconnectedMs: 900_000,
    sidecarId: ids.sidecarId,
    status: "allocated",
    generation: target.generation,
    ensureAcceptedGeneration: target.generation,
  });
}

// A lifecycle service for one deployment, whose allocation this records, the
// sweep that carries out its standby and wake requests and its automatic
// standby, and the commands it has sent the sidecar.
export async function startStandbySweep(
  env: DeployFlowEnv,
  db: TestDb["db"],
  opts: {
    tenantId: string;
    deploymentId: string;
    target: AllocationTarget;
    sidecarQuietMs?: number;
  },
) {
  const { tenantId, deploymentId, target } = opts;
  await seedAllocation(
    db,
    { tenantId, deploymentId, sidecarId: env.identity.primary.sidecarId },
    target,
  );
  // The commands sent and not yet settled, and the next one to settle.
  let inFlight = 0;
  let commandSettled = Promise.withResolvers<undefined>();
  // The sweep pauses between passes on this clock.
  let nowMs = Date.now();
  type Sent = "standby" | "idle-check" | "idle-standby" | "wake";
  const sent: Sent[] = [];
  const send = (action: Sent) => {
    sent.push(action);
    inFlight += 1;
  };
  const router = env.hub.router;
  const lifecycle = createWorkflowLifecycleService({
    db,
    retentionRouter: router,
    runReader: createWorkflowRunReader(env.hub.agentRepoStore.repoStore),
    historyReceives: createWorkflowHistoryReceiveTracker(),
    dispatchProjection: { recover: async () => undefined },
    standbyRouter: {
      putAllocationInStandby: (...args) => {
        send("standby");
        return router.putAllocationInStandby(...args);
      },
      putAllocationInStandbyIfIdle: (allocation, minQuietMs, ...rest) => {
        send("idle-standby");
        return router.putAllocationInStandbyIfIdle(
          allocation,
          opts.sidecarQuietMs ?? minQuietMs,
          ...rest,
        );
      },
      checkAllocationIdle: (allocation, minQuietMs, timeoutMs) => {
        send("idle-check");
        return router.checkAllocationIdle(
          allocation,
          opts.sidecarQuietMs ?? minQuietMs,
          timeoutMs,
        );
      },
      wakeAllocation: (...args) => {
        send("wake");
        return router.wakeAllocation(...args);
      },
      getIdleStandbyCandidates: () => router.getIdleStandbyCandidates(),
      holdsAllocatedBinding: (target) => router.holdsAllocatedBinding(target),
    },
    onStandbyCommandSettled: () => {
      inFlight -= 1;
      commandSettled.resolve(undefined);
      commandSettled = Promise.withResolvers<undefined>();
    },
    now: () => new Date(nowMs),
  });
  const standby = async () =>
    (await lifecycle.getStatus(tenantId, deploymentId))?.standby;
  // The state once the pending request is carried out. This run is the only
  // one the sweep has work for, so a pass that selects a run sends its command,
  // and sends it again once that settles unanswered: the sidecar's first answer
  // can wait on history the child is still pushing.
  const settled = async () => {
    for (;;) {
      const current = await standby();
      if (current?.state !== "entering" && current?.state !== "waking")
        return current;
      if (inFlight > 0) await commandSettled.promise;
      // The sweep selects nothing while it pauses between passes.
      else if (!(await lifecycle.reconcileNext())) nowMs += 1_000;
    }
  };
  const drainInFlight = async (): Promise<void> => {
    while (inFlight > 0) await commandSettled.promise;
  };
  const untilInStandby = async (): Promise<void> => {
    const current = await settled();
    if (current === null || current === undefined) {
      throw new Error("the run ended before standby");
    }
    if (current.state !== "standby") {
      throw new Error(`standby was refused: ${String(current.reason)}`);
    }
  };
  return {
    lifecycle,
    standby,
    settled,
    drainInFlight,
    untilInStandby,
    advanceBy(ms: number) {
      nowMs += ms;
    },
    commands: () => [...sent],
  };
}
