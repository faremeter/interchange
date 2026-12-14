import git from "isomorphic-git";
import { CycleRecord } from "@intx/types/cycle-record";
import { emptyCycleRecord } from "@intx/types/testing";
import type { ConversationTurn } from "@intx/types/conversation";
import { createBrowserIsogitStorage } from "@intx/storage-isogit/browser";

const turns: ConversationTurn[] = [
  {
    role: "user",
    content: [{ type: "text", text: "stored for this browser session" }],
    timestamp: 1,
  },
];

const cycle: CycleRecord = {
  ...emptyCycleRecord(),
  decisions: [
    {
      callId: "browser-call-1",
      outcome: "allow",
      approved: false,
      authorization: {
        resource: "tool:browser-smoke",
        action: "invoke",
        effect: "allow",
        resolvedBy: null,
        matchingGrants: [],
      },
    },
  ],
};

type WriteResult = {
  sourceCommitSha: string;
  deployCommitSha: string;
};

type ReadResult = {
  firstTurnText: string | null;
  cycleCallIds: string[];
  sourceCommitHashes: string[];
  targetCommitSha: string;
};

type StorageIsogitSmoke = {
  writeAndFlush(databaseName: string): Promise<WriteResult>;
  readInSession(databaseName: string): Promise<ReadResult>;
  repositoryExists(databaseName: string, dir: string): Promise<boolean>;
};

let activeStorage: ReturnType<typeof createBrowserIsogitStorage> | undefined;
let activeFilesystemName: string | undefined;

declare global {
  var storageIsogitSmoke: StorageIsogitSmoke;
}

async function writeAndFlush(databaseName: string): Promise<WriteResult> {
  const storage = createBrowserIsogitStorage(databaseName);
  activeStorage = storage;
  activeFilesystemName = databaseName;
  const source = await storage.createIsogitStore("source");

  await source.writeTurns(turns);
  const committed = await source.commit({
    message: "browser checkpoint",
    cycle,
  });

  const { pack, commitSha } = await storage.createDeployPack(
    "/source",
    "refs/heads/main",
  );
  await storage.initAgentRepo("/target");
  const staged = await storage.stagePack(
    "/target",
    pack,
    "browser-smoke-transfer",
  );
  await staged.publish(() => false);
  await git.writeRef({
    fs: storage.normalizedRuntime.fs.git,
    dir: "/target",
    ref: "refs/heads/deploy",
    value: commitSha,
  });

  await storage.runtime.flush();

  return {
    sourceCommitSha: committed.hash,
    deployCommitSha: commitSha,
  };
}

async function readInSession(databaseName: string): Promise<ReadResult> {
  if (activeStorage === undefined || activeFilesystemName !== databaseName) {
    throw new Error(`No active browser filesystem named ${databaseName}`);
  }
  const storage = activeStorage;
  const source = await storage.createIsogitStore("/source");
  const snapshot = await source.load();
  const firstBlock = snapshot.turns[0]?.content[0];
  const [head] = await storage.logHistory("/source", 1);
  if (head === undefined)
    throw new Error("The source repository has no commit");
  const { blob } = await git.readBlob({
    fs: storage.normalizedRuntime.fs.git,
    dir: "/source",
    oid: head.hash,
    filepath: "cycle.json",
  });
  const committedCycle = CycleRecord.assert(
    JSON.parse(new TextDecoder().decode(blob)),
  );
  const sourceLog = await storage.logHistory("/source");
  const targetPack = await storage.createDeployPack(
    "/target",
    "refs/heads/deploy",
  );

  return {
    firstTurnText: firstBlock?.type === "text" ? firstBlock.text : null,
    cycleCallIds: committedCycle.decisions.map((decision) => decision.callId),
    sourceCommitHashes: sourceLog.map((entry) => entry.hash),
    targetCommitSha: targetPack.commitSha,
  };
}

async function repositoryExists(
  databaseName: string,
  dir: string,
): Promise<boolean> {
  const { fs } = createBrowserIsogitStorage(databaseName);
  try {
    const stat = await fs.promises.stat(`${dir}/.git`);
    return stat.isDirectory();
  } catch (cause) {
    if (
      typeof cause === "object" &&
      cause !== null &&
      Reflect.get(cause, "code") === "ENOENT"
    ) {
      return false;
    }
    throw cause;
  }
}

globalThis.storageIsogitSmoke = {
  writeAndFlush,
  readInSession,
  repositoryExists,
};
