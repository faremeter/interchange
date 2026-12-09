import { describe, expect, test } from "bun:test";

import {
  formatDispatchLegLine,
  formatDispatchRoundtripLine,
  parseDispatchTimingLine,
} from "./dispatch-timing-lines";
import type { DispatchLegMark, DispatchRoundtripMark } from "./types";

// The writer keeps three decimals, so these timestamps survive the round
// trip unchanged.
const roundtrip: DispatchRoundtripMark = {
  messageId: "<m1@example.test>",
  marker: "reply-produced",
  atMs: 1234.5,
};

const legStart: DispatchLegMark = {
  messageId: "<m1@example.test>",
  leg: "dequeue",
  phase: "start",
  atMs: 10.125,
};

const legEnd: DispatchLegMark = {
  messageId: "<m1@example.test>",
  leg: "markconsumed",
  phase: "end",
  atMs: 12.25,
  counters: {
    runsFanOut: 3,
    consumedFanOut: 40,
    looseObjects: 0,
    gitBytes: 98765,
  },
};

describe("dispatch-timing lines", () => {
  test("format the documented shapes", () => {
    expect(formatDispatchRoundtripLine(roundtrip)).toBe(
      "<m1@example.test> reply-produced 1234.500",
    );
    expect(formatDispatchLegLine(legStart)).toBe(
      "<m1@example.test> leg dequeue start 10.125",
    );
    expect(formatDispatchLegLine(legEnd)).toBe(
      "<m1@example.test> leg markconsumed end 12.250 3 40 0 98765",
    );
  });

  test("parse back the marks they were formatted from", () => {
    expect(
      parseDispatchTimingLine(formatDispatchRoundtripLine(roundtrip)),
    ).toEqual({ kind: "roundtrip", mark: roundtrip });
    expect(parseDispatchTimingLine(formatDispatchLegLine(legStart))).toEqual({
      kind: "leg",
      mark: legStart,
    });
    expect(parseDispatchTimingLine(formatDispatchLegLine(legEnd))).toEqual({
      kind: "leg",
      mark: legEnd,
    });
  });

  test("parse an end leg line that sampled no counters", () => {
    expect(
      parseDispatchTimingLine("<m1@example.test> leg wal end 7.000"),
    ).toEqual({
      kind: "leg",
      mark: {
        messageId: "<m1@example.test>",
        leg: "wal",
        phase: "end",
        atMs: 7,
      },
    });
  });

  test("yield null for a blank line", () => {
    expect(parseDispatchTimingLine("")).toBeNull();
    expect(parseDispatchTimingLine("  ")).toBeNull();
  });

  test.each([
    ["a lone field", "<m1>", "too few fields"],
    [
      "a roundtrip line with an extra field",
      "<m1> dispatch-start 1 2",
      "wrong field count",
    ],
    ["an unknown marker", "<m1> reply-sent 1.000", "unknown marker"],
    [
      "a non-numeric timestamp",
      "<m1> dispatch-start soon",
      "non-numeric timestamp",
    ],
    [
      "a leg line with a partial counter set",
      "<m1> leg wal end 1.000 1 2",
      "wrong field count",
    ],
    ["an unknown leg", "<m1> leg commit end 1.000", "unknown leg"],
    ["an unknown phase", "<m1> leg wal middle 1.000", "unknown phase"],
    [
      "counters on a start phase",
      "<m1> leg wal start 1.000 1 2 3 4",
      "counters on a start phase",
    ],
    ["a fractional counter", "<m1> leg wal end 1.000 1 2.5 3 4", "bad counter"],
    ["an empty counter", "<m1> leg wal end 1.000 1  3 4", "bad counter"],
    ["a hex counter", "<m1> leg wal end 1.000 1 0x10 3 4", "bad counter"],
    [
      "an empty timestamp",
      "<m1> leg wal end  1 2 3 4",
      "non-numeric timestamp",
    ],
    [
      "a timestamp with a unit",
      "<m1> dispatch-start 1.5ms",
      "non-numeric timestamp",
    ],
  ])("throw on %s", (_label, line, reason) => {
    expect(() => parseDispatchTimingLine(line)).toThrow(reason);
  });
});
