import { describe, expect, test } from "bun:test";

import type { CommittedReads } from "./repo-store";
import {
  listAcceptedWorkflowDispatches,
  listReceivedWorkflowSignals,
  readConsumedWorkflowDispatches,
} from "./workflow-dispatch-settlement";

function committedReads(files: ReadonlyMap<string, string>): CommittedReads {
  return {
    async listDir(path) {
      if (path === "addresses/workflow%40tenant/consumed") {
        return [...files.keys()].map((name, index) => ({
          name,
          oid: `blob-${String(index)}`,
          type: "blob" as const,
        }));
      }
      return [];
    },
    async readBlobByOid(oid) {
      const index = Number(oid.slice("blob-".length));
      const value = [...files.values()][index];
      if (value === undefined) throw new Error(`unknown oid ${oid}`);
      return new TextEncoder().encode(value);
    },
    async treeOid() {
      return null;
    },
  };
}

describe("readConsumedWorkflowDispatches", () => {
  const named = (...identities: string[]) => new Set(identities);

  test("projects retained claim-check entries into settlement keys", async () => {
    const reads = committedReads(
      new Map([
        [
          "message-1.json",
          JSON.stringify({
            messageId: "message-1",
            address: "workflow@tenant",
            receivedAt: 1,
            runId: "run-1",
            consumedAt: 2,
          }),
        ],
      ]),
    );

    await expect(
      readConsumedWorkflowDispatches(
        reads,
        "workflow@tenant",
        named("message-1"),
      ),
    ).resolves.toEqual([
      { messageId: "message-1", address: "workflow@tenant" },
    ]);
  });

  test("projects an explicit supervisor rejection instead of settling it", async () => {
    const reads = committedReads(
      new Map([
        [
          "message-1.json",
          JSON.stringify({
            messageId: "message-1",
            address: "workflow@tenant",
            receivedAt: 1,
            runId: "run-1",
            consumedAt: 2,
            rejection: {
              code: "workflow_run_terminal",
              message: "run is terminal",
            },
          }),
        ],
      ]),
    );

    await expect(
      readConsumedWorkflowDispatches(
        reads,
        "workflow@tenant",
        named("message-1"),
      ),
    ).resolves.toEqual([
      {
        messageId: "message-1",
        address: "workflow@tenant",
        rejection: {
          code: "workflow_run_terminal",
          message: "run is terminal",
        },
      },
    ]);
  });

  test("rejects malformed consumed envelopes instead of settling a guess", async () => {
    const reads = committedReads(
      new Map([["message-1.json", JSON.stringify({ messageId: "message-1" })]]),
    );

    await expect(
      readConsumedWorkflowDispatches(
        reads,
        "workflow@tenant",
        named("message-1"),
      ),
    ).rejects.toThrow("claim_check_consumed_invalid");
  });

  test("reads only the blobs of the entries it names", async () => {
    const files = new Map([
      ["message-1.json", "not read"],
      [
        "message-2.json",
        JSON.stringify({
          messageId: "message-2",
          address: "workflow@tenant",
          receivedAt: 1,
          runId: "run-1",
          consumedAt: 2,
        }),
      ],
    ]);
    const reads = committedReads(files);
    const read: string[] = [];
    const readBlobByOid = reads.readBlobByOid;

    await expect(
      readConsumedWorkflowDispatches(
        {
          ...reads,
          readBlobByOid: async (oid) => {
            read.push(oid);
            return readBlobByOid(oid);
          },
        },
        "workflow@tenant",
        named("message-2", "message-3"),
      ),
    ).resolves.toEqual([
      { messageId: "message-2", address: "workflow@tenant" },
    ]);
    expect(read).toEqual(["blob-1"]);
  });
});

describe("listReceivedWorkflowSignals", () => {
  test("reads only the selected live run", async () => {
    const blobs = new Map([
      [
        "signal",
        JSON.stringify({
          type: "SignalReceived",
          signalId: "signal-1",
          signalName: "continue",
        }),
      ],
      ["started", JSON.stringify({ type: "RunStarted" })],
    ]);
    const visited: string[] = [];
    const reads: CommittedReads = {
      async treeOid() {
        return null;
      },
      async listDir(path) {
        visited.push(path);
        if (path === "runs" || path.includes("unrelated-child")) {
          throw new Error(`unexpected run enumeration: ${path}`);
        }
        if (path === "runs/workflow@tenant") {
          return [{ name: "events", oid: "events", type: "tree" }];
        }
        if (path === "runs/workflow@tenant/events") {
          return [
            { name: "1.json", oid: "started", type: "blob" },
            { name: "2.json", oid: "signal", type: "blob" },
          ];
        }
        return [];
      },
      async readBlobByOid(oid) {
        const value = blobs.get(oid);
        if (value === undefined) throw new Error(`unknown oid ${oid}`);
        return new TextEncoder().encode(value);
      },
    };

    await expect(
      listReceivedWorkflowSignals(reads, "workflow@tenant"),
    ).resolves.toEqual([{ runId: "workflow@tenant", signalId: "signal-1" }]);
    expect(visited).toEqual([
      "runs/workflow@tenant",
      "runs/workflow@tenant/events",
    ]);
  });

  test("reads signals from the selected sealed run", async () => {
    const combined = [
      JSON.stringify({ type: "RunStarted" }),
      JSON.stringify({
        type: "SignalReceived",
        signalId: "signal-sealed",
        signalName: "continue",
      }),
    ].join("\n");
    const reads: CommittedReads = {
      async treeOid() {
        return null;
      },
      async listDir(path) {
        if (path === "runs/workflow@tenant") {
          return [{ name: "events.jsonl", oid: "sealed-events", type: "blob" }];
        }
        throw new Error(`unexpected directory read: ${path}`);
      },
      async readBlobByOid(oid) {
        if (oid !== "sealed-events") throw new Error(`unknown oid ${oid}`);
        return new TextEncoder().encode(combined);
      },
    };

    await expect(
      listReceivedWorkflowSignals(reads, "workflow@tenant"),
    ).resolves.toEqual([
      { runId: "workflow@tenant", signalId: "signal-sealed" },
    ]);
  });

  test("returns no signals for a missing selected run", async () => {
    const reads: CommittedReads = {
      async treeOid() {
        return null;
      },
      async listDir() {
        return [];
      },
      async readBlobByOid(oid) {
        throw new Error(`unexpected blob read: ${oid}`);
      },
    };

    await expect(
      listReceivedWorkflowSignals(reads, "missing@tenant"),
    ).resolves.toEqual([]);
  });

  test("rejects a malformed signal in the selected run", async () => {
    const reads: CommittedReads = {
      async treeOid() {
        return null;
      },
      async listDir(path) {
        if (path === "runs/workflow@tenant") {
          return [{ name: "events", oid: "events", type: "tree" }];
        }
        if (path === "runs/workflow@tenant/events") {
          return [{ name: "1.json", oid: "malformed", type: "blob" }];
        }
        return [];
      },
      async readBlobByOid(oid) {
        if (oid !== "malformed") throw new Error(`unknown oid ${oid}`);
        return new TextEncoder().encode(
          JSON.stringify({ type: "SignalReceived" }),
        );
      },
    };

    await expect(
      listReceivedWorkflowSignals(reads, "workflow@tenant"),
    ).rejects.toThrow("workflow_dispatch_signal_invalid");
  });

  test("rejects a file in the selected run's events that is not an event", async () => {
    const reads: CommittedReads = {
      async treeOid() {
        return null;
      },
      async listDir(path) {
        if (path === "runs/workflow@tenant") {
          return [{ name: "events", oid: "events", type: "tree" }];
        }
        if (path === "runs/workflow@tenant/events") {
          return [
            { name: "1.json", oid: "started", type: "blob" },
            { name: "notes.txt", oid: "notes", type: "blob" },
          ];
        }
        return [];
      },
      async readBlobByOid(oid) {
        throw new Error(`unexpected read of ${oid}`);
      },
    };

    await expect(
      listReceivedWorkflowSignals(reads, "workflow@tenant"),
    ).rejects.toThrow(
      "event_filename_invalid: runs/workflow@tenant/events/notes.txt",
    );
  });
});

describe("listAcceptedWorkflowDispatches", () => {
  test("projects the firing mail and later signals in one run-scoped pass", async () => {
    const blobs = new Map([
      [
        "started",
        JSON.stringify({
          type: "RunStarted",
          consumedMessageId: "mail-1",
        }),
      ],
      [
        "signal",
        JSON.stringify({
          type: "SignalReceived",
          signalId: "signal-1",
          signalName: "continue",
        }),
      ],
    ]);
    const reads: CommittedReads = {
      async treeOid() {
        return null;
      },
      async listDir(path) {
        if (path === "runs/workflow@tenant") {
          return [{ name: "events", oid: "events", type: "tree" }];
        }
        if (path === "runs/workflow@tenant/events") {
          return [
            { name: "0.json", oid: "started", type: "blob" },
            { name: "1.json", oid: "signal", type: "blob" },
          ];
        }
        return [];
      },
      async readBlobByOid(oid) {
        const value = blobs.get(oid);
        if (value === undefined) throw new Error(`unknown oid ${oid}`);
        return new TextEncoder().encode(value);
      },
    };

    await expect(
      listAcceptedWorkflowDispatches(reads, "workflow@tenant"),
    ).resolves.toEqual([
      {
        runId: "workflow@tenant",
        kind: "mail",
        id: "mail-1",
        legacy: true,
      },
      {
        runId: "workflow@tenant",
        kind: "signal",
        id: "signal-1",
        legacy: false,
      },
    ]);
  });

  test("stops the newest-first scan once every unsettled id is found", async () => {
    const visitedOids: string[] = [];
    const reads: CommittedReads = {
      async treeOid() {
        return null;
      },
      async listDir(path) {
        if (path === "runs/workflow@tenant") {
          return [{ name: "events", oid: "events", type: "tree" }];
        }
        if (path === "runs/workflow@tenant/events") {
          return [
            { name: "0.json", oid: "old-start", type: "blob" },
            { name: "10.json", oid: "latest-signal", type: "blob" },
            { name: "2.json", oid: "middle", type: "blob" },
          ];
        }
        return [];
      },
      async readBlobByOid(oid) {
        visitedOids.push(oid);
        if (oid !== "latest-signal") {
          throw new Error(`unexpected old event read: ${oid}`);
        }
        return new TextEncoder().encode(
          JSON.stringify({
            type: "SignalReceived",
            signalId: "signal-10",
            signalName: "continue",
          }),
        );
      },
    };

    await expect(
      listAcceptedWorkflowDispatches(
        reads,
        "workflow@tenant",
        new Set(["signal-10"]),
      ),
    ).resolves.toEqual([
      {
        runId: "workflow@tenant",
        kind: "signal",
        id: "signal-10",
        legacy: false,
      },
    ]);
    expect(visitedOids).toEqual(["latest-signal"]);
  });
});
