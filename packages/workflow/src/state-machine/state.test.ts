import { describe, test, expect } from "bun:test";

import {
  applyEvent,
  classifyTerminalEvent,
  decideTerminalRunFlip,
  emptyState,
  isTerminalRunEvent,
  TERMINAL_RUN_EVENT_PHASE,
  type RunPhase,
  type TerminalRunEventKind,
  type TerminalRunPhase,
  type WorkflowEvent,
} from "./index";

const RUN = "run-1";
const T = "2026-06-09T00:00:00.000Z";

const START: WorkflowEvent = {
  kind: "RunStarted",
  seq: 1,
  at: T,
  runId: RUN,
  definitionHash: "h",
  trigger: { type: "manual", payload: null },
};

// The events after `RunStarted` that settle a run through each terminal
// event. A run reaches `RunCancelled` only from `cancelling`.
const SETTLE: Record<TerminalRunEventKind, WorkflowEvent[]> = {
  RunCompleted: [{ kind: "RunCompleted", seq: 2, at: T }],
  RunFailed: [{ kind: "RunFailed", seq: 2, at: T, error: { message: "boom" } }],
  RunCancelled: [
    {
      kind: "CancelRequested",
      seq: 2,
      at: T,
      reason: "stop",
      origin: "self",
    },
    { kind: "RunCancelled", seq: 3, at: T },
  ],
};

describe("decideTerminalRunFlip", () => {
  test("maps each terminal phase to its status", () => {
    expect(decideTerminalRunFlip("completed")).toBe("completed");
    expect(decideTerminalRunFlip("failed")).toBe("failed");
    expect(decideTerminalRunFlip("cancelled")).toBe("cancelled");
  });

  test("throws on a non-terminal phase", () => {
    const nonTerminal: RunPhase[] = ["pending", "running", "cancelling"];
    for (const phase of nonTerminal) {
      expect(() => decideTerminalRunFlip(phase)).toThrow(
        `decideTerminalRunFlip: non-terminal run phase ${phase}`,
      );
    }
  });
});

describe("TERMINAL_RUN_EVENT_PHASE", () => {
  test.each(Object.entries(SETTLE).map(([kind, events]) => ({ kind, events })))(
    "$kind settles the run into its mapped phase",
    ({ events }) => {
      let state = applyEvent(emptyState(RUN), START);
      for (const event of events) {
        state = applyEvent(state, event);
      }
      const terminal = events.at(-1);
      if (terminal === undefined || !isTerminalRunEvent(terminal)) {
        throw new Error("the settle path ends with no terminal event");
      }
      expect(state.phase).toBe(TERMINAL_RUN_EVENT_PHASE[terminal.kind]);
    },
  );

  test("maps a terminal event to every terminal phase", () => {
    const phases: TerminalRunPhase[] = ["completed", "failed", "cancelled"];
    expect(new Set(Object.values(TERMINAL_RUN_EVENT_PHASE))).toEqual(
      new Set(phases),
    );
  });
});

describe("isTerminalRunEvent", () => {
  test("rejects a non-terminal event", () => {
    expect(isTerminalRunEvent(START)).toBe(false);
  });
});

describe("classifyTerminalEvent", () => {
  test("returns the phase of each terminal event type", () => {
    expect(classifyTerminalEvent("RunCompleted")).toEqual({
      terminal: true,
      status: "completed",
    });
    expect(classifyTerminalEvent("RunFailed")).toEqual({
      terminal: true,
      status: "failed",
    });
    expect(classifyTerminalEvent("RunCancelled")).toEqual({
      terminal: true,
      status: "cancelled",
    });
  });

  test.each(["RunStarted", "NotAnEvent", "toString"])(
    "%p is not terminal",
    (eventType) => {
      expect(classifyTerminalEvent(eventType)).toEqual({ terminal: false });
    },
  );
});
