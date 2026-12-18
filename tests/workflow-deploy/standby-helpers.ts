// Helpers the standby tests share: put a deployment in standby over the link,
// or drive the lifecycle service's sweep to it as the Hub does.

import {
  WorkflowControlHistoryPendingError,
  WorkflowControlInitializingError,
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
// answers again once that history has landed. A standby attempt that a
// restarting child puts off is answered as initializing; with
// `whileRestarting`, for a test whose mail wakes the child between tries, that
// is asked again too.
export async function putInStandby(
  env: DeployFlowEnv,
  target: AllocationTarget,
  { whileRestarting = false }: { whileRestarting?: boolean } = {},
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
        if (
          whileRestarting &&
          error instanceof WorkflowControlInitializingError
        ) {
          return false;
        }
        throw error;
      }
    },
    { diagnostics: env.sidecarDiagnostics },
  );
}

// A lifecycle service for one deployment, the sweep that carries out its
// standby and wake requests and its automatic standby, and the commands it
// has sent the sidecar.
export async function startStandbySweep(
  env: DeployFlowEnv,
  db: TestDb["db"],
  opts: {
    tenantId: string;
    deploymentId: string;
    sidecarQuietMs?: number;
  },
) {
  const { tenantId, deploymentId } = opts;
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
    historyReceives: env.hub.historyReceives,
    dispatchProjection: env.workflowDispatch.projection,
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
