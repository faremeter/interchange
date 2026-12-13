import { expect, test } from "bun:test";

import type { WorkflowEvent } from "../state-machine/index";
import { createInMemoryRepoStore } from "./repo-store";

const AT = "2026-01-01T00:00:00.000Z";

function log(runId: string): WorkflowEvent[] {
  return [
    {
      kind: "RunStarted",
      seq: 1,
      at: AT,
      runId,
      definitionHash: "definition",
      trigger: { type: "manual", payload: null },
    },
    {
      kind: "StepStarted",
      seq: 2,
      at: AT,
      stepId: "a",
      attempt: 1,
      input: { ref: "inline:null" },
    },
    {
      kind: "StepStarted",
      seq: 3,
      at: AT,
      stepId: "b",
      attempt: 1,
      input: { ref: "inline:null" },
    },
  ];
}

test("a read after a seq equals the whole read without the events at or below it", async () => {
  const store = createInMemoryRepoStore();
  const runId = "run-after";
  await store.appendBatch(runId, log(runId));
  const whole = await store.read(runId);
  for (const event of whole) {
    expect(await store.read(runId, event.seq)).toEqual(
      whole.filter((later) => later.seq > event.seq),
    );
  }
});

test("a read after a seq the log does not hold rejects", async () => {
  const store = createInMemoryRepoStore();
  const runId = "run-unheld";
  await store.appendBatch(runId, log(runId));
  await expect(store.read(runId, 4)).rejects.toThrow(
    "repo_store_read_after_unknown_seq",
  );
  await expect(store.read("run-empty", 1)).rejects.toThrow(
    "repo_store_read_after_unknown_seq",
  );
});

test("a step-state change rejects and appends nothing", async () => {
  const store = createInMemoryRepoStore();
  const runId = "run-step-state";
  let computed = false;
  await expect(
    store.appendBatchWithStepState(runId, log(runId), {
      changedPathPrefixes: [`runs/${runId}/steps/a/state/`],
      compute: () => {
        computed = true;
        return Promise.resolve({ puts: {}, deletes: [] });
      },
    }),
  ).rejects.toThrow("holds no step state");
  expect(computed).toBe(false);
  expect(await store.read(runId)).toEqual([]);
});
