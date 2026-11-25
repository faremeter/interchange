import { createInMemoryRepoStore } from "../runlocal/repo-store";
import type { RepoStore } from "./env";

/** A store that records the event kinds of each commit to `runId`'s log. */
export function batchRecordingStore(runId: string): {
  repoStore: RepoStore;
  batches: string[][];
} {
  const inner = createInMemoryRepoStore();
  const batches: string[][] = [];
  return {
    batches,
    repoStore: {
      ...inner,
      async append(id, event) {
        if (id === runId) batches.push([event.kind]);
        await inner.append(id, event);
      },
      async appendBatch(id, events) {
        if (id === runId) batches.push(events.map((event) => event.kind));
        await inner.appendBatch(id, events);
      },
    },
  };
}
