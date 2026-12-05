import { describe, test, expect } from "bun:test";

import { deriveWorkflowRunId } from "@intx/types";

import { deriveRunAddress } from "./addresses";

describe("run address derivation", () => {
  test("deriveRunAddress joins the run id and the domain", () => {
    expect(
      deriveRunAddress({
        runId: "run_abc",
        domain: "workflow.interchange",
      }),
    ).toBe("run_abc@workflow.interchange");
  });
});

describe("deriveRunAddress / deriveWorkflowRunId round-trip", () => {
  const domain = "workflow.interchange";

  test("deriveWorkflowRunId recovers the runId from deriveRunAddress", () => {
    expect(
      deriveWorkflowRunId(deriveRunAddress({ runId: "run_abc", domain })),
    ).toBe("run_abc");
  });

  test("throws on an address whose local part is not a run id", () => {
    expect(() => deriveWorkflowRunId("usr_abc@workflow.interchange")).toThrow(
      "Invalid run address",
    );
  });
});
