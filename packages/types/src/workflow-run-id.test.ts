import { describe, test, expect } from "bun:test";

import { formatRunAddress } from "./agent-address";
import {
  deriveWorkflowRunId,
  workflowRunRepoIdForAddress,
} from "./workflow-run-id";

describe("deriveWorkflowRunId", () => {
  test("returns the local part before the @", () => {
    expect(deriveWorkflowRunId("run_abc123@tenant.example")).toBe("run_abc123");
  });

  test("throws when there is no @", () => {
    expect(() => deriveWorkflowRunId("run_abc123")).toThrow(
      'Invalid run address: "run_abc123"',
    );
  });

  test("throws when the domain is empty", () => {
    expect(() => deriveWorkflowRunId("run_abc123@")).toThrow(
      'Invalid run address: "run_abc123@"',
    );
  });

  test("throws when the local part lacks the run_ prefix", () => {
    expect(() => deriveWorkflowRunId("usr_abc123@tenant.example")).toThrow(
      'Invalid run address: "usr_abc123@tenant.example"',
    );
  });

  test("splits on the first @ when the address carries several", () => {
    expect(deriveWorkflowRunId("run_abc123@foo@tenant.example")).toBe(
      "run_abc123",
    );
  });

  test("throws when the local part is empty", () => {
    expect(() => deriveWorkflowRunId("@tenant.example")).toThrow(
      'Invalid run address: "@tenant.example"',
    );
  });

  test("throws on empty string", () => {
    expect(() => deriveWorkflowRunId("")).toThrow('Invalid run address: ""');
  });

  test("includes the invalid address in the error message", () => {
    expect(() => deriveWorkflowRunId("not-an-address")).toThrow(
      'Invalid run address: "not-an-address"',
    );
  });
});

describe("workflowRunRepoIdForAddress", () => {
  test("sanitizes the deployment address into a SAFE_REPO_ID slug", () => {
    const repoId = workflowRunRepoIdForAddress("run_abc@acme.localhost");
    expect(repoId).toEqual({
      kind: "workflow-run",
      id: "run_abc-acme-localhost",
    });
    expect(repoId.id).toMatch(/^[a-zA-Z0-9_-]+$/);
  });

  test("substitutes every @ and . that SAFE_REPO_ID rejects", () => {
    expect(workflowRunRepoIdForAddress("run_x@a.b.c").id).toBe("run_x-a-b-c");
    // Already-safe slugs are passed through unchanged so a repo id that
    // never crossed an address boundary is stable.
    expect(workflowRunRepoIdForAddress("run_safe-slug_1").id).toBe(
      "run_safe-slug_1",
    );
  });
});

describe("formatRunAddress / deriveWorkflowRunId round-trip", () => {
  const domain = "workflow.interchange";

  test("deriveWorkflowRunId recovers the runId from formatRunAddress", () => {
    expect(deriveWorkflowRunId(formatRunAddress("run_abc", domain))).toBe(
      "run_abc",
    );
  });
});
