import { describe, test, expect } from "bun:test";

import {
  CANCEL_ORIGINS,
  isCancelOrigin,
  WORKFLOW_EVENT_KINDS,
  workflowEventKindOf,
} from "./index";

describe("WORKFLOW_EVENT_KINDS", () => {
  test("lists each kind once", () => {
    expect(new Set(WORKFLOW_EVENT_KINDS).size).toBe(
      WORKFLOW_EVENT_KINDS.length,
    );
  });
});

describe("workflowEventKindOf", () => {
  test("returns a known kind", () => {
    expect(workflowEventKindOf("SignalAwaited")).toBe("SignalAwaited");
  });

  test("returns undefined for any other string", () => {
    for (const value of ["", "signalAwaited", "toString"]) {
      expect(workflowEventKindOf(value)).toBeUndefined();
    }
  });
});

describe("isCancelOrigin", () => {
  test("accepts each cancel origin", () => {
    for (const origin of CANCEL_ORIGINS) {
      expect(isCancelOrigin(origin)).toBe(true);
    }
  });

  test("rejects any other string", () => {
    for (const value of ["", "operator", "Self", "toString"]) {
      expect(isCancelOrigin(value)).toBe(false);
    }
  });
});
