import { describe, expect, test } from "bun:test";
import type { WorkflowRunRefTips } from "@intx/types/sidecar";
import { createWorkflowRunLinkRouting } from "./workflow-run-link-routing";

function recordingRouting() {
  const calls: string[] = [];
  const routing = createWorkflowRunLinkRouting({
    pushes: {
      adoptHubRefTips: (address) => calls.push(`adopt ${address}`),
      notifyAddressRoutable: (address) => calls.push(`routable ${address}`),
      markAddressUnroutable: (address) => calls.push(`unroutable ${address}`),
    },
    deployRouter: () => ({
      reEmitParkedCorrelations: (address) =>
        calls.push(`correlations ${address}`),
      reportStoppedDeployments: () => calls.push("stopped reports"),
    }),
  });
  return { calls, routing };
}

const tips: WorkflowRunRefTips = { "refs/heads/main": "a".repeat(40) };

describe("createWorkflowRunLinkRouting", () => {
  // A push that went first would start from a cursor the reconnect forgot,
  // and carry the whole history; a stop report would push nothing.
  test("a welcome adopts every tip before it routes an address or reports a stop", () => {
    const { calls, routing } = recordingRouting();

    routing.addressesRoutable(
      ["live-a", "live-b"],
      new Map([
        ["live-a", tips],
        ["stopped", tips],
        ["live-b", tips],
      ]),
    );

    expect(calls).toEqual([
      "adopt live-a",
      "adopt stopped",
      "adopt live-b",
      "routable live-a",
      "correlations live-a",
      "routable live-b",
      "correlations live-b",
      "stopped reports",
    ]);
  });

  test("a deployment restored before the link starts is held until a welcome routes it", () => {
    const { calls, routing } = recordingRouting();

    routing.deploymentRegistered("restored");
    routing.linkStarting();
    routing.deploymentRegistered("deployed");

    expect(calls).toEqual(["unroutable restored"]);
  });

  test("a connection that opens or closes holds every address it names", () => {
    const { calls, routing } = recordingRouting();

    routing.addressesUnroutable(["a", "b"]);

    expect(calls).toEqual(["unroutable a", "unroutable b"]);
  });
});
