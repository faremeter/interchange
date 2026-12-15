import { describe, expect, test } from "bun:test";

import { chunkPack } from "@intx/pack-transport";
import type { RepoId } from "@intx/types/repo";
import { DeploymentRejectedError } from "@intx/types/sidecar";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";

import {
  connectAllocated,
  createAllocatedRouter,
  createMockWs,
  deployReply,
  helloFrame,
  lastRequest,
  packUpdateDoneFrame,
  parsedFrames,
  sidecarAuth,
  TEST_CONFIG,
  TEST_WORKFLOW,
  TEST_IDENTITY,
  TEST_TARGET,
  tick,
  undeployAck,
} from "./sidecar-handler.test-helpers";
import { createSidecarRouter } from "./sidecar-handler";
import {
  isDeployFrameFailure,
  SidecarIdentityValidationError,
} from "./sidecar-errors";
import { type SidecarAuthIdentity } from "./sidecar-contracts";

function lastFrame(ws: { sent: string[] }): Record<string, unknown> {
  const raw = ws.sent.at(-1);
  if (raw === undefined) throw new Error("Expected a frame");
  const parsed: unknown = JSON.parse(raw);
  if (typeof parsed !== "object" || parsed === null) {
    throw new Error("Expected an object frame");
  }
  const frame: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(parsed)) {
    frame[key] = value;
  }
  return frame;
}

describe("SidecarRouter allocation initialization cancellation", () => {
  test.each(["deploy", "restore"] as const)(
    "rechecks connection ownership and abort before admitted %s sends",
    async (operation) => {
      for (const change of ["abort", "disconnect", "fence"] as const) {
        const entered = Promise.withResolvers<undefined>();
        const release = Promise.withResolvers<undefined>();
        const controller = new AbortController();
        const router = createAllocatedRouter({
          withExecutableWorkflowRun: async (_target, send) => {
            entered.resolve(undefined);
            await release.promise;
            return send();
          },
        });
        const ws = await connectAllocated(router);
        const before = [...ws.sent];
        const sending = (
          operation === "deploy"
            ? router.sendAgentDeployToAllocation(
                TEST_TARGET,
                TEST_IDENTITY.workflowRunAddress,
                TEST_CONFIG,
                TEST_WORKFLOW,
                controller.signal,
              )
            : router.sendWorkflowRunPackToAllocation(
                TEST_TARGET,
                TEST_IDENTITY.workflowRunAddress,
                new Uint8Array([1]),
                "refs/heads/main",
                "a".repeat(40),
                controller.signal,
              )
        ).catch((cause: unknown) => cause);
        try {
          await Promise.race([entered.promise, sending]);
          if (change === "abort") controller.abort(new Error("Lease lost"));
          if (change === "disconnect") router.handleClose(ws);
          if (change === "fence")
            router.fenceAllocation(
              TEST_TARGET.allocationId,
              TEST_TARGET.generation + 1,
            );
          release.resolve(undefined);
          expect(await sending).toBeInstanceOf(Error);
          if (operation === "deploy")
            expect(await sending).toMatchObject({ frameSent: false });
          // Advancing the fence tells the sidecar to undeploy the replaced
          // generation, which is all that may reach it.
          expect(
            ws.sent
              .slice(before.length)
              .map((raw) => lastFrame({ sent: [raw] }).type),
          ).toEqual(change === "fence" ? ["agent.undeploy"] : []);
          expect(router.getRoutableAddresses()).toEqual([]);
        } finally {
          release.resolve(undefined);
          router.handleClose(ws);
          await sending;
        }
      }
    },
  );

  test("a transaction failure after the deploy send preserves the possibly-live outcome", async () => {
    const failure = new Error("Admission commit response lost");
    const router = createAllocatedRouter({
      withExecutableWorkflowRun: async (_target, send) => {
        send();
        throw failure;
      },
    });
    const ws = await connectAllocated(router);
    try {
      const error = await router
        .sendAgentDeployToAllocation(
          TEST_TARGET,
          TEST_IDENTITY.workflowRunAddress,
          TEST_CONFIG,
          TEST_WORKFLOW,
        )
        .catch((cause: unknown) => cause);
      expect(error).toMatchObject({ frameSent: true, cause: failure });
      expect(lastFrame(ws)["type"]).toBe("agent.deploy");
    } finally {
      // Reject the orphaned reply wait too: it must already have an owner.
      router.handleClose(ws);
    }
  });

  test("owns an acknowledgement failure while admission is still finishing", async () => {
    const sent = Promise.withResolvers<undefined>();
    const release = Promise.withResolvers<undefined>();
    const router = createAllocatedRouter({
      withExecutableWorkflowRun: async (_target, send) => {
        const result = send();
        sent.resolve(undefined);
        await release.promise;
        return result;
      },
    });
    const ws = await connectAllocated(router);
    const sending = router
      .sendAgentDeployToAllocation(
        TEST_TARGET,
        TEST_IDENTITY.workflowRunAddress,
        TEST_CONFIG,
        TEST_WORKFLOW,
      )
      .catch((cause: unknown) => cause);
    try {
      await Promise.race([sent.promise, sending]);
      router.handleMessage(
        ws,
        deployReply(ws, { error: "Worker rejected deployment" }),
      );
      await tick();
      expect(router.getRoutableAddresses()).toEqual([]);
      release.resolve(undefined);
      expect(await sending).toMatchObject({
        frameSent: true,
        message: "Worker rejected deployment",
      });
    } finally {
      release.resolve(undefined);
      router.handleClose(ws);
      await sending;
    }
  });

  for (const change of ["cancel", "disconnect", "reject"] as const) {
    test(`does not send after ${change} while persisting the deployment attempt`, async () => {
      const controller = new AbortController();
      const router = createAllocatedRouter();
      const ws = await connectAllocated(router);
      const entered = Promise.withResolvers<boolean>();
      const release = Promise.withResolvers<boolean>();
      const before = [...ws.sent];
      const sent = router
        .sendAgentDeployToAllocation(
          TEST_TARGET,
          TEST_IDENTITY.workflowRunAddress,
          TEST_CONFIG,
          TEST_WORKFLOW,
          controller.signal,
          async () => {
            entered.resolve(true);
            await release.promise;
          },
        )
        .catch((error: unknown) => error);
      await entered.promise;
      expect(ws.sent).toEqual(before);
      if (change === "cancel") controller.abort(new Error("cancelled"));
      if (change === "disconnect") router.handleClose(ws);
      if (change === "reject")
        release.reject(new Error("commit response lost"));
      else release.resolve(true);
      expect(await sent).toMatchObject({ frameSent: false });
      expect(ws.sent).toEqual(before);
      expect(router.getRoutableAddresses()).toEqual([]);
    });
  }

  for (const operation of ["deploy", "restore"] as const) {
    test(`does not send ${operation} frames after cancellation during identity validation`, async () => {
      const controller = new AbortController();
      const cancelled = new Error("Initialization cancelled");
      let cancelDuringValidation = false;
      const router = createAllocatedRouter({
        validateSidecarIdentity: async () => {
          if (cancelDuringValidation) controller.abort(cancelled);
          return true;
        },
      });
      const ws = await connectAllocated(router);
      const previousFrames = [...ws.sent];
      cancelDuringValidation = true;

      const sending =
        operation === "deploy"
          ? router.sendAgentDeployToAllocation(
              TEST_TARGET,
              TEST_IDENTITY.workflowRunAddress,
              TEST_CONFIG,
              TEST_WORKFLOW,
              controller.signal,
            )
          : router.sendWorkflowRunPackToAllocation(
              TEST_TARGET,
              TEST_IDENTITY.workflowRunAddress,
              new Uint8Array([1, 2, 3]),
              "refs/heads/events",
              "a".repeat(40),
              controller.signal,
            );
      const error = await sending.catch((cause: unknown) => cause);

      if (operation === "deploy") {
        expect(error).toMatchObject({ frameSent: false, cause: cancelled });
      } else {
        expect(error).toBe(cancelled);
      }
      expect(ws.sent).toEqual(previousFrames);
      expect(router.getRoutableAddresses()).toEqual([]);
    });
  }
});

describe("SidecarRouter dispatch cancellation", () => {
  for (const kind of ["mail", "signal"] as const) {
    test(`does not send ${kind} after cancellation during identity validation`, async () => {
      const controller = new AbortController();
      const cancelled = new Error("Delivery lease expired");
      let cancelDuringValidation = false;
      const router = createAllocatedRouter({
        validateSidecarIdentity: async () => {
          if (cancelDuringValidation) controller.abort(cancelled);
          return true;
        },
      });
      const address = TEST_IDENTITY.workflowRunAddress;
      const ws = await connectAllocated(router, [address]);
      const before = [...ws.sent];
      cancelDuringValidation = true;
      try {
        const sending =
          kind === "mail"
            ? router.sendWorkflowRunDispatchToAllocation(
                TEST_TARGET,
                address,
                TEST_IDENTITY.anchorRunId,
                [],
                "bWFpbA==",
                "sender@tenant.example",
                "message-1",
                controller.signal,
              )
            : router.sendSignalDeliverToAllocation(
                TEST_TARGET,
                {
                  agentAddress: address,
                  runId: TEST_IDENTITY.anchorRunId,
                  signalName: "continue",
                  signalId: "signal-1",
                  payload: {},
                },
                controller.signal,
              );
        expect(await sending.catch((error: unknown) => error)).toBe(cancelled);
        expect(ws.sent).toEqual(before);
      } finally {
        router.handleClose(ws);
      }
    });
  }

  test("does not send grants or mail when a cancelled sender-key lookup returns", async () => {
    const controller = new AbortController();
    const cancelled = new Error("Delivery lease expired");
    const entered = Promise.withResolvers<boolean>();
    const key = Promise.withResolvers<string>();
    const router = createAllocatedRouter({
      lookups: {
        resolveSenderKey: () => {
          entered.resolve(true);
          return key.promise;
        },
      },
    });
    const address = TEST_IDENTITY.workflowRunAddress;
    const ws = await connectAllocated(router, [address]);
    const before = [...ws.sent];
    const sending = router
      .sendWorkflowRunDispatchToAllocation(
        TEST_TARGET,
        address,
        TEST_IDENTITY.anchorRunId,
        [],
        "bWFpbA==",
        "sender@tenant.example",
        "message-1",
        controller.signal,
      )
      .catch((error: unknown) => error);
    try {
      await entered.promise;
      controller.abort(cancelled);
      key.resolve("a".repeat(64));
      expect(await sending).toBe(cancelled);
      expect(ws.sent).toEqual(before);
    } finally {
      key.resolve("a".repeat(64));
      await sending;
      router.handleClose(ws);
    }
  });
});

describe("SidecarRouter allocation deploy transport", () => {
  test("times out an unacknowledged deploy and removes its route", async () => {
    const router = createAllocatedRouter({ requestTimeoutMs: 20 });
    await connectAllocated(router);

    const error = await router
      .sendAgentDeployToAllocation(
        TEST_TARGET,
        TEST_IDENTITY.workflowRunAddress,
        TEST_CONFIG,
        TEST_WORKFLOW,
      )
      .catch((cause: unknown) => cause);

    expect(isDeployFrameFailure(error)).toBe(true);
    if (!isDeployFrameFailure(error))
      throw new Error("Expected deploy failure");
    expect(error.frameSent).toBe(true);
    expect(error.message).toContain("timed out");
    expect(router.getRoutableAddresses()).toEqual([]);
  });

  test("marks a synchronous socket failure as not sent", async () => {
    const router = createAllocatedRouter();
    const ws = await connectAllocated(router);
    ws.send = () => {
      throw new Error("socket closed");
    };

    const error = await router
      .sendAgentDeployToAllocation(
        TEST_TARGET,
        TEST_IDENTITY.workflowRunAddress,
        TEST_CONFIG,
        TEST_WORKFLOW,
      )
      .catch((cause: unknown) => cause);

    expect(isDeployFrameFailure(error)).toBe(true);
    if (!isDeployFrameFailure(error))
      throw new Error("Expected deploy failure");
    expect(error.frameSent).toBe(false);
    expect(error.message).toContain("failed to send");
  });

  test("rejects and rolls back routing on agent.deploy.error", async () => {
    const router = createAllocatedRouter();
    const ws = await connectAllocated(router);
    const deploy = router.sendAgentDeployToAllocation(
      TEST_TARGET,
      TEST_IDENTITY.workflowRunAddress,
      TEST_CONFIG,
      TEST_WORKFLOW,
    );
    await tick();

    router.handleMessage(ws, deployReply(ws, { error: "worker failed" }));

    await expect(deploy).rejects.toThrow("worker failed");
    expect(router.getRoutableAddresses()).toEqual([]);
  });

  test("names the request and the incarnation on the deploy frame", async () => {
    const router = createAllocatedRouter();
    const ws = await connectAllocated(router);
    void router
      .sendAgentDeployToAllocation(
        TEST_TARGET,
        TEST_IDENTITY.workflowRunAddress,
        TEST_CONFIG,
        TEST_WORKFLOW,
      )
      .catch(() => undefined);
    await tick();

    const sent = lastRequest(ws, "agent.deploy");
    expect(sent.generation).toBe(TEST_TARGET.generation);
    expect(sent.requestId.length).toBeGreaterThan(0);
    router.handleClose(ws);
  });

  test.each(["requestId", "generation", "socket"] as const)(
    "only a correlated capacity rejection is definitive after a wrong %s reply",
    async (mismatch) => {
      const router = createAllocatedRouter();
      const ws = await connectAllocated(router);
      const deploy = router.sendAgentDeployToAllocation(
        TEST_TARGET,
        TEST_IDENTITY.workflowRunAddress,
        TEST_CONFIG,
        TEST_WORKFLOW,
      );
      let settled = false;
      const result = deploy.catch((error: unknown) => {
        settled = true;
        return error;
      });
      await tick();
      const request = lastRequest(ws, "agent.deploy");
      const reply = {
        type: "agent.deploy.error",
        agentAddress: TEST_IDENTITY.workflowRunAddress,
        generation: TEST_TARGET.generation,
        requestId: request.requestId,
        error: { code: "capacity_full", message: "No active slot" },
      };
      const wrongSocket = createMockWs();
      router.handleOpen(wrongSocket);
      try {
        router.handleMessage(
          mismatch === "socket" ? wrongSocket : ws,
          JSON.stringify({
            ...reply,
            ...(mismatch === "requestId"
              ? { requestId: "previous-request" }
              : {}),
            ...(mismatch === "generation"
              ? { generation: TEST_TARGET.generation + 1 }
              : {}),
          }),
        );
        await tick();
        expect(settled).toBe(false);
        router.handleMessage(ws, JSON.stringify(reply));
        const error = await result;
        expect(error).toBeInstanceOf(DeploymentRejectedError);
        expect(error).toMatchObject({ code: "capacity_full" });
        expect(isDeployFrameFailure(error)).toBe(false);
        expect(router.getRoutableAddresses()).toEqual([]);
      } finally {
        router.handleClose(wrongSocket);
        router.handleClose(ws);
      }
    },
  );

  for (const mismatch of ["requestId", "generation"] as const) {
    test(`ignores a deploy reply naming another ${mismatch}`, async () => {
      const router = createAllocatedRouter();
      const ws = await connectAllocated(router);
      const deploy = router.sendAgentDeployToAllocation(
        TEST_TARGET,
        TEST_IDENTITY.workflowRunAddress,
        TEST_CONFIG,
        TEST_WORKFLOW,
      );
      let settled = false;
      void deploy
        .finally(() => {
          settled = true;
        })
        .catch(() => undefined);
      await tick();

      // A reply to an earlier deploy the Hub gave up on answers no deploy in
      // flight, however it is ordered against the current one.
      const reply = JSON.parse(deployReply(ws, { publicKey: "c".repeat(64) }));
      router.handleMessage(
        ws,
        JSON.stringify({
          ...reply,
          ...(mismatch === "requestId"
            ? { requestId: "an-earlier-request" }
            : { generation: TEST_TARGET.generation + 1 }),
        }),
      );
      await tick();
      expect(settled).toBe(false);

      router.handleMessage(ws, deployReply(ws, { publicKey: "b".repeat(64) }));
      await expect(deploy).resolves.toEqual({ publicKey: "b".repeat(64) });
    });
  }

  test("disconnect rejects an in-flight deploy", async () => {
    const router = createAllocatedRouter();
    const ws = await connectAllocated(router);
    const deploy = router.sendAgentDeployToAllocation(
      TEST_TARGET,
      TEST_IDENTITY.workflowRunAddress,
      TEST_CONFIG,
      TEST_WORKFLOW,
    );
    await tick();

    router.handleClose(ws);

    await expect(deploy).rejects.toThrow("disconnected");
  });

  test("ignores a deploy acknowledgement from another allocation", async () => {
    const secondary: Extract<SidecarAuthIdentity, { kind: "allocated" }> = {
      ...TEST_IDENTITY,
      sidecarId: "sc-secondary",
      allocationId: "alloc-2",
      anchorRunId: "run-secondary",
      workflowRunAddress: "run-secondary@tenant.example",
    };
    const router = createSidecarRouter({
      withExecutableWorkflowRun: async (_target, send) => send(),
      ...sidecarAuth((sidecarId) => [
        sidecarId === secondary.sidecarId ? secondary : TEST_IDENTITY,
      ]),
      validateSidecarIdentity: async () => true,
      requestTimeoutMs: 500,
    });
    router.fenceAllocation(TEST_TARGET.allocationId, TEST_TARGET.generation);
    router.fenceAllocation(secondary.allocationId, secondary.generation);

    const primaryWs = createMockWs();
    router.handleOpen(primaryWs);
    router.handleMessage(
      primaryWs,
      helloFrame(TEST_IDENTITY.sidecarId, [], "primary"),
    );
    const secondaryWs = createMockWs();
    router.handleOpen(secondaryWs);
    router.handleMessage(
      secondaryWs,
      helloFrame(secondary.sidecarId, [], "secondary"),
    );
    await tick();

    const deploy = router.sendAgentDeployToAllocation(
      TEST_TARGET,
      TEST_IDENTITY.workflowRunAddress,
      TEST_CONFIG,
      TEST_WORKFLOW,
    );
    let settled = false;
    void deploy.finally(() => {
      settled = true;
    });
    await tick();
    router.handleMessage(
      secondaryWs,
      deployReply(primaryWs, { publicKey: "c".repeat(64) }),
    );
    await tick();
    expect(settled).toBe(false);

    router.handleMessage(
      primaryWs,
      deployReply(primaryWs, { publicKey: "b".repeat(64) }),
    );
    await expect(deploy).resolves.toEqual({ publicKey: "b".repeat(64) });
  });

  test("undeploy waits for its acknowledgement before removing routing", async () => {
    const router = createAllocatedRouter();
    const ws = await connectAllocated(router, [
      TEST_IDENTITY.workflowRunAddress,
    ]);

    const undeploy = router.sendAgentUndeploy(
      TEST_IDENTITY.workflowRunAddress,
      "session-ended",
    );
    expect(lastFrame(ws)).toMatchObject({
      type: "agent.undeploy",
      agentAddress: TEST_IDENTITY.workflowRunAddress,
      generation: TEST_TARGET.generation,
      reason: "session-ended",
    });
    expect(router.getRoutableAddresses()).toContain(
      TEST_IDENTITY.workflowRunAddress,
    );

    router.handleMessage(ws, undeployAck(ws));
    await undeploy;
    expect(router.getRoutableAddresses()).toEqual([]);
  });
});

describe("SidecarRouter allocation pack transport", () => {
  test("requires an outbound pack acknowledgement from its receiving socket", async () => {
    const router = createAllocatedRouter();
    const owner = await connectAllocated(router);
    const rogue = createMockWs();
    router.handleOpen(rogue);
    const sending = router.sendWorkflowRunPackToAllocation(
      TEST_TARGET,
      TEST_IDENTITY.workflowRunAddress,
      new Uint8Array([1, 2, 3]),
      "refs/heads/events",
      "a".repeat(40),
    );
    await tick();
    const done = lastFrame(owner);

    router.handleMessage(
      rogue,
      JSON.stringify({
        type: "repo.pack.ack",
        agentAddress: done["agentAddress"],
        repoId: done["repoId"],
        transferId: done["transferId"],
      }),
    );
    let settled = false;
    void sending.finally(() => {
      settled = true;
    });
    await tick();
    expect(settled).toBe(false);

    router.handleMessage(
      owner,
      JSON.stringify({
        type: "repo.pack.ack",
        agentAddress: done["agentAddress"],
        repoId: done["repoId"],
        transferId: done["transferId"],
      }),
    );
    await expect(sending).resolves.toBeUndefined();
  });

  test("accepts an authenticated workflow-run pack and acknowledges it", async () => {
    const received: unknown[] = [];
    const router = createAllocatedRouter({
      lookups: {
        async receiveWorkflowRunPack(
          repoId,
          pack,
          ref,
          commitSha,
          oldSha,
          source,
        ) {
          received.push({
            repoId,
            pack: [...pack],
            ref,
            commitSha,
            oldSha,
            source,
          });
          return { accepted: true };
        },
      },
    });
    const ws = await connectAllocated(router, [
      TEST_IDENTITY.workflowRunAddress,
    ]);
    const repoId: RepoId = workflowRunRepoIdForAddress(
      TEST_IDENTITY.workflowRunAddress,
    );
    const pack = new Uint8Array([4, 5, 6]);

    for (const chunk of chunkPack(pack)) {
      router.handleMessage(
        ws,
        JSON.stringify({
          type: "repo.pack.push",
          agentAddress: TEST_IDENTITY.workflowRunAddress,
          generation: TEST_TARGET.generation,
          repoId,
          transferId: "transfer-1",
          seq: chunk.seq,
          data: chunk.data,
        }),
      );
    }
    router.handleMessage(
      ws,
      packUpdateDoneFrame({
        agentAddress: TEST_IDENTITY.workflowRunAddress,
        generation: TEST_TARGET.generation,
        repoId,
        transferId: "transfer-1",
        ref: "refs/heads/events",
        commitSha: "d".repeat(40),
        oldSha: "c".repeat(40),
      }),
    );
    await tick();

    expect(received).toEqual([
      {
        repoId,
        pack: [4, 5, 6],
        ref: "refs/heads/events",
        commitSha: "d".repeat(40),
        oldSha: "c".repeat(40),
        source: {
          kind: "allocated",
          agentAddress: TEST_IDENTITY.workflowRunAddress,
          allocationId: TEST_TARGET.allocationId,
          anchorRunId: TEST_IDENTITY.anchorRunId,
          generation: TEST_TARGET.generation,
        },
      },
    ]);
    expect(lastFrame(ws)).toMatchObject({
      type: "repo.pack.ack",
      transferId: "transfer-1",
      repoId,
    });
  });

  test("answers a ping while a workflow-run pack receive is in progress", async () => {
    // A catch-up pack can take the Hub seconds to validate. The sidecar
    // drops a connection whose pings go unanswered for its pong timeout,
    // and then pushes the same pack again, so the pong must not wait for
    // the receive.
    const receiving = Promise.withResolvers<boolean>();
    const finish = Promise.withResolvers<boolean>();
    const router = createAllocatedRouter({
      lookups: {
        async receiveWorkflowRunPack() {
          receiving.resolve(true);
          await finish.promise;
          return { accepted: true };
        },
      },
    });
    const ws = await connectAllocated(router, [
      TEST_IDENTITY.workflowRunAddress,
    ]);
    const repoId: RepoId = workflowRunRepoIdForAddress(
      TEST_IDENTITY.workflowRunAddress,
    );
    for (const chunk of chunkPack(new Uint8Array([8]))) {
      router.handleMessage(
        ws,
        JSON.stringify({
          type: "repo.pack.push",
          agentAddress: TEST_IDENTITY.workflowRunAddress,
          generation: TEST_TARGET.generation,
          repoId,
          transferId: "transfer-slow",
          seq: chunk.seq,
          data: chunk.data,
        }),
      );
    }
    router.handleMessage(
      ws,
      packUpdateDoneFrame({
        agentAddress: TEST_IDENTITY.workflowRunAddress,
        generation: TEST_TARGET.generation,
        repoId,
        transferId: "transfer-slow",
        ref: "refs/heads/events",
        commitSha: "e".repeat(40),
      }),
    );

    try {
      await receiving.promise;
      router.handleMessage(ws, JSON.stringify({ type: "ping" }));
      expect(parsedFrames(ws)).toContainEqual({ type: "pong" });
      expect(parsedFrames(ws)).not.toContainEqual(
        expect.objectContaining({ type: "repo.pack.ack" }),
      );
    } finally {
      finish.resolve(true);
    }
    await tick();
    expect(lastFrame(ws)).toMatchObject({
      type: "repo.pack.ack",
      transferId: "transfer-slow",
    });
  });

  test("forwards a workflow-run pack rejection to the sidecar", async () => {
    const router = createAllocatedRouter({
      lookups: {
        async receiveWorkflowRunPack() {
          return { accepted: false, reason: "path_violation" };
        },
      },
    });
    const ws = await connectAllocated(router, [
      TEST_IDENTITY.workflowRunAddress,
    ]);
    const repoId: RepoId = workflowRunRepoIdForAddress(
      TEST_IDENTITY.workflowRunAddress,
    );
    const pack = new Uint8Array([7]);
    for (const chunk of chunkPack(pack)) {
      router.handleMessage(
        ws,
        JSON.stringify({
          type: "repo.pack.push",
          agentAddress: TEST_IDENTITY.workflowRunAddress,
          generation: TEST_TARGET.generation,
          repoId,
          transferId: "transfer-reject",
          seq: chunk.seq,
          data: chunk.data,
        }),
      );
    }
    router.handleMessage(
      ws,
      packUpdateDoneFrame({
        agentAddress: TEST_IDENTITY.workflowRunAddress,
        generation: TEST_TARGET.generation,
        repoId,
        transferId: "transfer-reject",
        ref: "refs/heads/events",
        commitSha: "e".repeat(40),
      }),
    );
    await tick();

    expect(lastFrame(ws)).toMatchObject({
      type: "repo.pack.reject",
      transferId: "transfer-reject",
      reason: "path_violation",
    });
  });

  test.each([
    ["the ref's tip", "incorrect_old_value", { refTip: "b".repeat(40) }],
    ["a null ref tip", "reference_does_not_exist", { refTip: null }],
    ["no ref tip", "conflict", {}],
  ] as const)(
    "forwards a workflow-run pack rejection with %s",
    async (_label, reason, tip) => {
      const router = createAllocatedRouter({
        lookups: {
          async receiveWorkflowRunPack() {
            return { accepted: false, reason, ...tip };
          },
        },
      });
      const ws = await connectAllocated(router, [
        TEST_IDENTITY.workflowRunAddress,
      ]);
      const repoId: RepoId = workflowRunRepoIdForAddress(
        TEST_IDENTITY.workflowRunAddress,
      );
      for (const chunk of chunkPack(new Uint8Array([7]))) {
        router.handleMessage(
          ws,
          JSON.stringify({
            type: "repo.pack.push",
            agentAddress: TEST_IDENTITY.workflowRunAddress,
            generation: TEST_TARGET.generation,
            repoId,
            transferId: "transfer-ref-tip",
            seq: chunk.seq,
            data: chunk.data,
          }),
        );
      }
      router.handleMessage(
        ws,
        packUpdateDoneFrame({
          agentAddress: TEST_IDENTITY.workflowRunAddress,
          generation: TEST_TARGET.generation,
          repoId,
          transferId: "transfer-ref-tip",
          ref: "refs/heads/events",
          commitSha: "e".repeat(40),
        }),
      );
      await tick();

      expect(lastFrame(ws)).toEqual({
        type: "repo.pack.reject",
        agentAddress: TEST_IDENTITY.workflowRunAddress,
        repoId,
        transferId: "transfer-ref-tip",
        reason,
        ...tip,
      });
    },
  );

  test("rejects a workflow-run pack whose receive fails", async () => {
    const router = createAllocatedRouter({
      lookups: {
        async receiveWorkflowRunPack() {
          throw new Error("database unavailable");
        },
      },
    });
    const ws = await connectAllocated(router, [
      TEST_IDENTITY.workflowRunAddress,
    ]);
    const repoId: RepoId = workflowRunRepoIdForAddress(
      TEST_IDENTITY.workflowRunAddress,
    );
    for (const chunk of chunkPack(new Uint8Array([7]))) {
      router.handleMessage(
        ws,
        JSON.stringify({
          type: "repo.pack.push",
          agentAddress: TEST_IDENTITY.workflowRunAddress,
          generation: TEST_TARGET.generation,
          repoId,
          transferId: "transfer-failed",
          seq: chunk.seq,
          data: chunk.data,
        }),
      );
    }
    router.handleMessage(
      ws,
      packUpdateDoneFrame({
        agentAddress: TEST_IDENTITY.workflowRunAddress,
        generation: TEST_TARGET.generation,
        repoId,
        transferId: "transfer-failed",
        ref: "refs/heads/events",
        commitSha: "e".repeat(40),
      }),
    );
    await tick();

    expect(lastFrame(ws)).toMatchObject({
      type: "repo.pack.reject",
      transferId: "transfer-failed",
      reason: "unavailable",
    });
    expect(ws.closed).toBe(false);
  });

  test("rejects a workflow-run pack whose done frame is malformed", async () => {
    let received = false;
    const router = createAllocatedRouter({
      lookups: {
        async receiveWorkflowRunPack() {
          received = true;
          return { accepted: true };
        },
      },
    });
    const ws = await connectAllocated(router, [
      TEST_IDENTITY.workflowRunAddress,
    ]);
    const repoId: RepoId = workflowRunRepoIdForAddress(
      TEST_IDENTITY.workflowRunAddress,
    );
    router.handleMessage(
      ws,
      JSON.stringify({
        type: "repo.pack.done",
        agentAddress: TEST_IDENTITY.workflowRunAddress,
        generation: TEST_TARGET.generation,
        repoId,
        transferId: "transfer-malformed",
        ref: "refs/heads/events",
        commitSha: 42,
      }),
    );
    await tick();

    expect(received).toBe(false);
    expect(lastFrame(ws)).toMatchObject({
      type: "repo.pack.reject",
      transferId: "transfer-malformed",
      reason: "corrupt",
    });
    expect(ws.closed).toBe(false);
  });

  test("rejects a workflow-run pack whose done frame names no old tip", async () => {
    let received = false;
    const router = createAllocatedRouter({
      lookups: {
        async receiveWorkflowRunPack() {
          received = true;
          return { accepted: true };
        },
      },
    });
    const ws = await connectAllocated(router, [
      TEST_IDENTITY.workflowRunAddress,
    ]);
    const repoId: RepoId = workflowRunRepoIdForAddress(
      TEST_IDENTITY.workflowRunAddress,
    );
    for (const chunk of chunkPack(new Uint8Array([7]))) {
      router.handleMessage(
        ws,
        JSON.stringify({
          type: "repo.pack.push",
          agentAddress: TEST_IDENTITY.workflowRunAddress,
          generation: TEST_TARGET.generation,
          repoId,
          transferId: "transfer-no-old-tip",
          seq: chunk.seq,
          data: chunk.data,
        }),
      );
    }
    router.handleMessage(
      ws,
      JSON.stringify({
        type: "repo.pack.done",
        agentAddress: TEST_IDENTITY.workflowRunAddress,
        generation: TEST_TARGET.generation,
        repoId,
        transferId: "transfer-no-old-tip",
        ref: "refs/heads/events",
        commitSha: "e".repeat(40),
      }),
    );
    await tick();

    expect(received).toBe(false);
    expect(lastFrame(ws)).toMatchObject({
      type: "repo.pack.reject",
      transferId: "transfer-no-old-tip",
      reason: "corrupt",
    });
    expect(ws.closed).toBe(false);
  });

  test("answers a malformed done behind its transfer's chunks, so the deployment's next push still lands", async () => {
    const held = Promise.withResolvers<{ accepted: true }>();
    let receives = 0;
    const router = createAllocatedRouter({
      lookups: {
        async receiveWorkflowRunPack() {
          receives += 1;
          // The first ingest is slow, so the frames behind it queue on the
          // connection.
          if (receives === 1) return held.promise;
          return { accepted: true };
        },
      },
    });
    const address = TEST_IDENTITY.workflowRunAddress;
    const ws = await connectAllocated(router, [address]);
    const repoId: RepoId = workflowRunRepoIdForAddress(address);
    const push = (transferId: string, byte: number) => {
      router.handleMessage(
        ws,
        JSON.stringify({
          type: "repo.pack.push",
          agentAddress: address,
          generation: TEST_TARGET.generation,
          repoId,
          transferId,
          seq: 0,
          data: Buffer.from([byte]).toString("base64"),
        }),
      );
    };
    const done = (transferId: string, commitSha: unknown) => {
      router.handleMessage(
        ws,
        JSON.stringify({
          type: "repo.pack.done",
          agentAddress: address,
          generation: TEST_TARGET.generation,
          repoId,
          transferId,
          ref: "refs/heads/events",
          commitSha,
          oldSha: null,
        }),
      );
    };
    const answers = (transferId: string) =>
      parsedFrames(ws).filter(
        (frame) =>
          typeof frame === "object" &&
          frame !== null &&
          "transferId" in frame &&
          frame.transferId === transferId,
      );

    push("transfer-a", 1);
    done("transfer-a", "a".repeat(40));
    await tick();
    push("transfer-b", 2);
    done("transfer-b", 42);
    await tick();
    held.resolve({ accepted: true });
    await tick();
    await tick();
    push("transfer-c", 3);
    done("transfer-c", "c".repeat(40));
    await tick();
    await tick();

    expect(answers("transfer-b")).toEqual([
      expect.objectContaining({ type: "repo.pack.reject", reason: "corrupt" }),
    ]);
    expect(answers("transfer-c")).toEqual([
      expect.objectContaining({ type: "repo.pack.ack" }),
    ]);
    expect(receives).toBe(2);
  });

  test("rejects a workflow-run pack from a generation the connection does not route", async () => {
    let received = false;
    const router = createAllocatedRouter({
      lookups: {
        async receiveWorkflowRunPack() {
          received = true;
          return { accepted: true };
        },
      },
    });
    const ws = await connectAllocated(router, [
      TEST_IDENTITY.workflowRunAddress,
    ]);
    const repoId: RepoId = workflowRunRepoIdForAddress(
      TEST_IDENTITY.workflowRunAddress,
    );
    for (const chunk of chunkPack(new Uint8Array([9]))) {
      router.handleMessage(
        ws,
        JSON.stringify({
          type: "repo.pack.push",
          agentAddress: TEST_IDENTITY.workflowRunAddress,
          generation: TEST_TARGET.generation - 1,
          repoId,
          transferId: "transfer-stale",
          seq: chunk.seq,
          data: chunk.data,
        }),
      );
    }
    router.handleMessage(
      ws,
      packUpdateDoneFrame({
        agentAddress: TEST_IDENTITY.workflowRunAddress,
        generation: TEST_TARGET.generation - 1,
        repoId,
        transferId: "transfer-stale",
        ref: "refs/heads/events",
        commitSha: "f".repeat(40),
      }),
    );
    await tick();

    expect(received).toBe(false);
    expect(lastFrame(ws)).toMatchObject({
      type: "repo.pack.reject",
      transferId: "transfer-stale",
      reason: "path_violation",
    });
  });

  test("rejects a workflow-run pack outside the allocation repository", async () => {
    let received = false;
    const router = createAllocatedRouter({
      lookups: {
        async receiveWorkflowRunPack() {
          received = true;
          return { accepted: true };
        },
      },
    });
    const ws = await connectAllocated(router, [
      TEST_IDENTITY.workflowRunAddress,
    ]);
    const repoId: RepoId = { kind: "workflow-run", id: "another-workflow" };
    const pack = new Uint8Array([8]);
    for (const chunk of chunkPack(pack)) {
      router.handleMessage(
        ws,
        JSON.stringify({
          type: "repo.pack.push",
          agentAddress: TEST_IDENTITY.workflowRunAddress,
          generation: TEST_TARGET.generation,
          repoId,
          transferId: "transfer-rogue",
          seq: chunk.seq,
          data: chunk.data,
        }),
      );
    }
    router.handleMessage(
      ws,
      packUpdateDoneFrame({
        agentAddress: TEST_IDENTITY.workflowRunAddress,
        generation: TEST_TARGET.generation,
        repoId,
        transferId: "transfer-rogue",
        ref: "refs/heads/events",
        commitSha: "f".repeat(40),
      }),
    );
    await tick();

    expect(received).toBe(false);
    expect(lastFrame(ws)).toMatchObject({
      type: "repo.pack.reject",
      transferId: "transfer-rogue",
      reason: "path_violation",
    });
  });
});

describe("SidecarRouter readiness validation failures", () => {
  test("does not mistake a failed identity lookup for an inactive supervisor", async () => {
    const validationError = new Error("statement timeout");
    let failValidation = false;
    const router = createAllocatedRouter({
      validateSidecarIdentity: async () => {
        if (failValidation) throw validationError;
        return true;
      },
    });
    const socket = await connectAllocated(router, [
      TEST_IDENTITY.workflowRunAddress,
    ]);
    try {
      failValidation = true;
      const error = await router
        .isAllocatedWorkflowActive(TEST_TARGET)
        .catch((cause: unknown) => cause);
      expect(error).toBeInstanceOf(SidecarIdentityValidationError);
      expect(error).toMatchObject({ cause: validationError });
      expect(socket.closed).toBe(false);

      failValidation = false;
      expect(await router.isAllocatedWorkflowActive(TEST_TARGET)).toBe(true);
      router.handleClose(socket);
      // A sidecar that is only cut off may still hold the deployment.
      await expect(
        router.isAllocatedWorkflowActive(TEST_TARGET),
      ).rejects.toThrow("not connected");
    } finally {
      router.handleClose(socket);
    }
  });

  test("reports an identity validation failure distinctly from an absent worker", async () => {
    const validationError = new Error("statement timeout");
    let failValidation = false;
    const router = createAllocatedRouter({
      validateSidecarIdentity: async () => {
        if (failValidation) throw validationError;
        return true;
      },
    });
    await connectAllocated(router);
    failValidation = true;

    const error = await router
      .isAllocatedSidecarReady(TEST_TARGET)
      .catch((cause: unknown) => cause);

    expect(error).toBeInstanceOf(SidecarIdentityValidationError);
    expect(error).toMatchObject({ cause: validationError });
    failValidation = false;
    await expect(router.isAllocatedSidecarReady(TEST_TARGET)).resolves.toBe(
      true,
    );
  });

  test("rejects a connection wait without remaining time on validation failure", async () => {
    let failValidation = false;
    const router = createAllocatedRouter({
      validateSidecarIdentity: async () => {
        if (failValidation) throw new Error("statement timeout");
        return true;
      },
    });
    await connectAllocated(router);
    failValidation = true;

    const error = await router
      .waitForAllocatedSidecar(TEST_TARGET, 0)
      .catch((cause: unknown) => cause);

    expect(error).toBeInstanceOf(SidecarIdentityValidationError);
  });

  test("waits out a validation failure and reports it instead of a worker timeout", async () => {
    let failValidation = false;
    const router = createAllocatedRouter({
      validateSidecarIdentity: async () => {
        if (failValidation) throw new Error("statement timeout");
        return true;
      },
    });
    await connectAllocated(router);
    failValidation = true;

    const error = await router
      .waitForAllocatedSidecar(TEST_TARGET, 20)
      .catch((cause: unknown) => cause);

    expect(error).toBeInstanceOf(SidecarIdentityValidationError);
    expect(error).toMatchObject({
      message: expect.not.stringContaining("Timed out waiting"),
    });
  });

  test("still reports a worker timeout when the worker is absent", async () => {
    const router = createAllocatedRouter();

    const error = await router
      .waitForAllocatedSidecar(TEST_TARGET, 10)
      .catch((cause: unknown) => cause);

    expect(error).toBeInstanceOf(Error);
    expect(error).not.toBeInstanceOf(SidecarIdentityValidationError);
    expect(error).toMatchObject({
      message: expect.stringContaining("Timed out waiting"),
    });
  });

  test("resolves a waiting connection once validation recovers", async () => {
    const outcomes: ("ok" | "fail")[] = ["ok", "fail", "ok", "ok"];
    const router = createAllocatedRouter({
      validateSidecarIdentity: async () => {
        if ((outcomes.shift() ?? "ok") === "fail") {
          throw new Error("statement timeout");
        }
        return true;
      },
    });
    const waiting = router.waitForAllocatedSidecar(TEST_TARGET, 500).then(
      () => "resolved",
      (cause: unknown) => cause,
    );
    await tick();
    await connectAllocated(router);
    await tick();
    await connectAllocated(router, []);

    await expect(waiting).resolves.toBe("resolved");
  });
});
