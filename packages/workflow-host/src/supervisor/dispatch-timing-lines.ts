// The text form of the supervisor's dispatch-timing marks, for a host that
// writes them to a measurement file and a benchmark that reads the file
// back. Two line shapes share one file. Both lead with the per-message id
// (the mail's Message-ID), the key the per-message fits group on:
//   roundtrip:  `<messageId> <marker> <atMs>`
//   leg:        `<messageId> leg <leg> <phase> <atMs> [runsFanOut consumedFanOut looseObjects gitBytes]`
// The four counters follow only an `end` phase that sampled them. The leg
// shape carries the literal `leg` token as its second field, so a reader
// splits on spaces and branches on that field.

import type {
  DispatchLegMark,
  DispatchRoundtripMark,
  DispatchStructuralCounters,
  DispatchSubstrateLeg,
} from "./types";

const ROUNDTRIP_MARKERS: readonly DispatchRoundtripMark["marker"][] = [
  "dispatch-start",
  "reply-produced",
];

// The parser accepts only the number shapes the writer emits: a decimal
// timestamp from `toFixed` and a run of digits for each counter.
const TIMESTAMP = /^\d+(\.\d+)?$/;
const COUNTER = /^\d+$/;

const SUBSTRATE_LEGS: readonly DispatchSubstrateLeg[] = [
  "enqueue",
  "dequeue",
  "runevent",
  "markconsumed",
  "wal",
];

export type DispatchTimingLine =
  | { kind: "roundtrip"; mark: DispatchRoundtripMark }
  | { kind: "leg"; mark: DispatchLegMark };

/** One roundtrip line, without its newline. */
export function formatDispatchRoundtripLine(
  mark: DispatchRoundtripMark,
): string {
  return `${mark.messageId} ${mark.marker} ${mark.atMs.toFixed(3)}`;
}

/** One leg line, without its newline. */
export function formatDispatchLegLine(mark: DispatchLegMark): string {
  const counters =
    mark.counters === undefined
      ? ""
      : ` ${String(mark.counters.runsFanOut)} ${String(mark.counters.consumedFanOut)} ${String(mark.counters.looseObjects)} ${String(mark.counters.gitBytes)}`;
  return `${mark.messageId} leg ${mark.leg} ${mark.phase} ${mark.atMs.toFixed(3)}${counters}`;
}

/**
 * Parse one line of a dispatch-timing file. A blank line yields `null`; a
 * line in neither shape throws, so a writer that drifts from the format
 * fails the reader instead of dropping samples.
 */
export function parseDispatchTimingLine(
  line: string,
): DispatchTimingLine | null {
  const trimmed = line.trim();
  if (trimmed === "") return null;
  const malformed = (what: string) =>
    new Error(`${what} in dispatch-timing line: ${JSON.stringify(line)}`);
  const parts = trimmed.split(" ");
  const [messageId, second] = parts;
  if (messageId === undefined || second === undefined) {
    throw malformed("too few fields");
  }

  if (second !== "leg") {
    if (parts.length !== 3) throw malformed("wrong field count");
    const marker = ROUNDTRIP_MARKERS.find((m) => m === second);
    if (marker === undefined) throw malformed("unknown marker");
    return {
      kind: "roundtrip",
      mark: { messageId, marker, atMs: parseAtMs(parts[2], malformed) },
    };
  }

  if (parts.length !== 5 && parts.length !== 9) {
    throw malformed("wrong field count");
  }
  const leg = SUBSTRATE_LEGS.find((l) => l === parts[2]);
  if (leg === undefined) throw malformed("unknown leg");
  const phase = parts[3];
  if (phase !== "start" && phase !== "end") throw malformed("unknown phase");
  const atMs = parseAtMs(parts[4], malformed);
  if (parts.length === 5) {
    return { kind: "leg", mark: { messageId, leg, phase, atMs } };
  }
  if (phase !== "end") throw malformed("counters on a start phase");
  const counter = (raw: string | undefined): number => {
    if (raw === undefined || !COUNTER.test(raw)) {
      throw malformed("bad counter");
    }
    return Number(raw);
  };
  const counters: DispatchStructuralCounters = {
    runsFanOut: counter(parts[5]),
    consumedFanOut: counter(parts[6]),
    looseObjects: counter(parts[7]),
    gitBytes: counter(parts[8]),
  };
  return { kind: "leg", mark: { messageId, leg, phase, atMs, counters } };
}

function parseAtMs(
  raw: string | undefined,
  malformed: (what: string) => Error,
): number {
  if (raw === undefined || !TIMESTAMP.test(raw)) {
    throw malformed("non-numeric timestamp");
  }
  return Number(raw);
}
