import { describe, test, expect } from "bun:test";

import { WORKFLOW_EVENT_KINDS } from "./index";

describe("WORKFLOW_EVENT_KINDS", () => {
  test("lists each kind once", () => {
    expect(new Set(WORKFLOW_EVENT_KINDS).size).toBe(
      WORKFLOW_EVENT_KINDS.length,
    );
  });
});
