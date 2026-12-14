import { describe, expect, test } from "bun:test";

import type { ConversationTurn, TokenUsage } from "@intx/types/conversation";

import {
  isSameStepStateInvocation,
  reconstructStepState,
  serializeStepStateEntry,
  stepStateEntryPath,
  type StepStateMetadata,
  type StepStateReader,
} from "./step-state";

const USAGE: TokenUsage = {
  input: 1,
  output: 2,
  cacheRead: 0,
  cacheWrite: 0,
  thinking: 0,
};

const INVOCATION = { runId: "run_body", stepId: "work", attempt: 2 };

const METADATA: StepStateMetadata = {
  pendingOperations: [],
  tokenUsage: USAGE,
  connectorState: null,
  parkedReplyTargets: {},
  invocation: INVOCATION,
};

const turn = (text: string): ConversationTurn => ({
  role: "user",
  content: [{ type: "text", text }],
  timestamp: 1,
});

const TARGETS = {
  c1: {
    parts: {
      to: "carol@example.com",
      cc: [],
      inReplyTo: "<c@example.com>",
    },
  },
  c2: { parts: null },
};

// The state directory is the reader's root, so the paths the step-state
// helpers build from an empty state directory are the reader's paths.
function createMemoryReader(files: Record<string, string>): StepStateReader {
  return {
    readFile(relPath) {
      return Promise.resolve(files[relPath] ?? null);
    },
    listDir(relPath) {
      const prefix = `${relPath}/`;
      const names = new Set<string>();
      for (const filePath of Object.keys(files)) {
        if (!filePath.startsWith(prefix)) continue;
        const name = filePath.slice(prefix.length).split("/")[0];
        if (name !== undefined) names.add(name);
      }
      return Promise.resolve(names.size === 0 ? null : [...names]);
    },
  };
}

async function reconstruct(files: Record<string, string>) {
  const state = await reconstructStepState(createMemoryReader(files), "test");
  if (state === null) throw new Error("expected a reconstruction");
  return state;
}

describe("step state reconstruction", () => {
  test("concatenates every entry's turns in number order across buckets", async () => {
    // Insertion order is the reader's listing order, so the later entries
    // and the later bucket are listed first.
    const state = await reconstruct({
      [stepStateEntryPath("", 128)]: serializeStepStateEntry(
        [turn("128")],
        METADATA,
      ),
      [stepStateEntryPath("", 127)]: serializeStepStateEntry(
        [turn("127")],
        METADATA,
      ),
      [stepStateEntryPath("", 10)]: serializeStepStateEntry(
        [turn("10a"), turn("10b")],
        METADATA,
      ),
      [stepStateEntryPath("", 2)]: serializeStepStateEntry([], METADATA),
      [stepStateEntryPath("", 1)]: serializeStepStateEntry(
        [turn("1")],
        METADATA,
      ),
    });

    expect(state.turns).toEqual([
      turn("1"),
      turn("10a"),
      turn("10b"),
      turn("127"),
      turn("128"),
    ]);
  });

  test("takes the metadata of the last entry", async () => {
    const thread = {
      threadRoot: "<root@client.test>",
      lastMessageId: "<reply@workflow.test>",
      replyTo: "user@client.test",
      cc: [],
    };
    const last: StepStateMetadata = {
      pendingOperations: [
        {
          correlationId: "corr-1",
          kind: "approval",
          registeredAt: 0,
          gateId: "gate-1",
        },
      ],
      tokenUsage: { ...USAGE, input: 9 },
      connectorState: thread,
      parkedReplyTargets: TARGETS,
      invocation: { ...INVOCATION, attempt: 3 },
      parkedTurnStart: 1,
    };
    const state = await reconstruct({
      [stepStateEntryPath("", 200)]: serializeStepStateEntry([], last),
      [stepStateEntryPath("", 3)]: serializeStepStateEntry(
        [turn("first")],
        METADATA,
      ),
    });

    expect(state).toEqual({
      turns: [turn("first")],
      pendingOperations: last.pendingOperations,
      tokenUsage: last.tokenUsage,
      connectorState: thread,
      parkedReplyTargets: TARGETS,
      baseNumber: 200,
      invocation: last.invocation,
      parkedTurnStart: 1,
    });
  });

  test("returns null for a state with no entry", async () => {
    expect(
      await reconstructStepState(createMemoryReader({}), "test"),
    ).toBeNull();
  });

  test("stops at the last base and leaves out the unsettled entries after it", async () => {
    const cycle = { decisions: [], inferences: [], transforms: [] };
    const later = { ...METADATA, tokenUsage: { ...USAGE, input: 9 } };
    const state = await reconstruct({
      [stepStateEntryPath("", 0)]: serializeStepStateEntry(
        [turn("loop")],
        METADATA,
        cycle,
      ),
      [stepStateEntryPath("", 1)]: serializeStepStateEntry(
        [turn("settled")],
        METADATA,
      ),
      [stepStateEntryPath("", 2)]: serializeStepStateEntry(
        [turn("unsettled")],
        later,
        cycle,
      ),
    });

    expect(state.turns).toEqual([turn("loop"), turn("settled")]);
    expect(state.tokenUsage).toEqual(USAGE);
    expect(state.baseNumber).toBe(1);
  });

  test("returns null for a state with no base", async () => {
    const reader = createMemoryReader({
      [stepStateEntryPath("", 0)]: serializeStepStateEntry(
        [turn("unsettled")],
        METADATA,
        { decisions: [], inferences: [], transforms: [] },
      ),
    });
    expect(await reconstructStepState(reader, "test")).toBeNull();
  });

  test("refuses a misnamed entry", async () => {
    const reader = createMemoryReader({
      "entries/0/0.json": serializeStepStateEntry([], METADATA),
      "entries/0/first.json": serializeStepStateEntry([], METADATA),
    });

    await expect(reconstructStepState(reader, "test")).rejects.toThrow(
      /entries\/0\/first\.json does not match <n>\.json/,
    );
  });

  test("refuses an entry that is not valid JSON", async () => {
    const reader = createMemoryReader({
      [stepStateEntryPath("", 0)]: "{not json",
    });

    await expect(reconstructStepState(reader, "test")).rejects.toThrow(
      /is not valid JSON/,
    );
  });

  test("refuses an entry without an invocation stamp", async () => {
    const reader = createMemoryReader({
      [stepStateEntryPath("", 0)]: JSON.stringify({
        turns: [],
        metadata: {
          pendingOperations: [],
          tokenUsage: USAGE,
          connectorState: null,
          parkedReplyTargets: {},
        },
      }),
    });

    await expect(reconstructStepState(reader, "test")).rejects.toThrow(
      /failed validation/,
    );
  });
});

describe("step state parked reply targets", () => {
  test("an entry carries its parked reply targets", async () => {
    const state = await reconstruct({
      [stepStateEntryPath("", 0)]: serializeStepStateEntry([], {
        ...METADATA,
        parkedReplyTargets: TARGETS,
      }),
    });

    expect(state.parkedReplyTargets).toEqual(TARGETS);
  });

  test("a later entry's empty targets replace an earlier entry's", async () => {
    const state = await reconstruct({
      [stepStateEntryPath("", 0)]: serializeStepStateEntry([], {
        ...METADATA,
        parkedReplyTargets: TARGETS,
      }),
      [stepStateEntryPath("", 1)]: serializeStepStateEntry([], METADATA),
    });

    expect(state.parkedReplyTargets).toEqual({});
  });
});

describe("step state invocation stamp", () => {
  test("an entry carries its invocation stamp", async () => {
    const state = await reconstruct({
      [stepStateEntryPath("", 0)]: serializeStepStateEntry([], METADATA),
    });

    expect(state.invocation).toEqual(INVOCATION);
  });

  test("an entry carries the start of a parked turn", async () => {
    const parked = await reconstruct({
      [stepStateEntryPath("", 0)]: serializeStepStateEntry([], {
        ...METADATA,
        parkedTurnStart: 3,
      }),
    });
    expect(parked.parkedTurnStart).toBe(3);

    const unparked = await reconstruct({
      [stepStateEntryPath("", 0)]: serializeStepStateEntry([], METADATA),
    });
    expect("parkedTurnStart" in unparked).toBe(false);
  });

  test("two stamps name the same invocation only when every field matches", () => {
    expect(isSameStepStateInvocation(INVOCATION, { ...INVOCATION })).toBe(true);
    expect(
      isSameStepStateInvocation(INVOCATION, { ...INVOCATION, runId: "other" }),
    ).toBe(false);
    expect(
      isSameStepStateInvocation(INVOCATION, { ...INVOCATION, stepId: "m[1]" }),
    ).toBe(false);
    expect(
      isSameStepStateInvocation(INVOCATION, { ...INVOCATION, attempt: 1 }),
    ).toBe(false);
  });
});
