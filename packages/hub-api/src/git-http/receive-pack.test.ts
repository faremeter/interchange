import { describe, test, expect, afterAll } from "bun:test";
import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import zlib from "node:zlib";
import git from "isomorphic-git";
import { generateKeyPair } from "@intx/crypto";
import {
  createRepoStore,
  IncorrectOldValueError,
  InvalidNewValueError,
  type KindHandler,
  type Principal,
  type RepoId,
  type RepoStore,
} from "@intx/hub-sessions";

import { handleReceivePack } from "./receive-pack";
import { createRepoDirectoryReads } from "@intx/hub-sessions/substrate";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

const REPO_ID: RepoId = { kind: "skill", id: "test" };
const ZERO_OID = "0".repeat(40);

function hex4(n: number): string {
  return n.toString(16).padStart(4, "0");
}

function pkt(payload: string): Uint8Array {
  const enc = new TextEncoder().encode(payload);
  const header = new TextEncoder().encode(hex4(enc.length + 4));
  const out = new Uint8Array(header.length + enc.length);
  out.set(header, 0);
  out.set(enc, header.length);
  return out;
}

const FLUSH = new TextEncoder().encode("0000");

function concat(...parts: Uint8Array[]): Uint8Array {
  const total = parts.reduce((n, p) => n + p.length, 0);
  const out = new Uint8Array(total);
  let off = 0;
  for (const p of parts) {
    out.set(p, off);
    off += p.length;
  }
  return out;
}

function buildBody(
  commands: { oldSha: string; newSha: string; ref: string }[],
  pack: Uint8Array,
  capabilities?: string,
): Uint8Array {
  if (commands.length === 0) {
    throw new Error("buildBody: need at least one command");
  }
  const parts: Uint8Array[] = [];
  for (let i = 0; i < commands.length; i++) {
    const cmd = commands[i];
    if (cmd === undefined) {
      throw new Error("unreachable");
    }
    let line = `${cmd.oldSha} ${cmd.newSha} ${cmd.ref}`;
    if (i === 0 && capabilities !== undefined) {
      line += `\0${capabilities}`;
    }
    line += "\n";
    parts.push(pkt(line));
  }
  parts.push(FLUSH);
  parts.push(pack);
  return concat(...parts);
}

function buildRequest(body: Uint8Array): Request {
  return new Request("http://hub.test/repo/git-receive-pack", {
    method: "POST",
    headers: { "content-type": "application/x-git-receive-pack-request" },
    body,
  });
}

async function readBody(response: Response): Promise<string> {
  const buf = new Uint8Array(await response.arrayBuffer());
  return new TextDecoder().decode(buf);
}

const PRINCIPAL: Principal = { kind: "user" };

type ReceivePackCall = {
  ref: string;
  newSha: string;
  expectedOldSha: string | null;
  packLength: number;
};

type ReceivePackStub = (call: ReceivePackCall) => Promise<void> | void;

function createStubStore(stub: ReceivePackStub): {
  store: RepoStore;
  calls: ReceivePackCall[];
} {
  const calls: ReceivePackCall[] = [];
  const store: RepoStore = {
    initRepo: async () => {
      throw new Error("initRepo: not used in this test");
    },
    writeTree: async () => {
      throw new Error("writeTree: not used in this test");
    },
    writeTreePreservingPrefix: async () => {
      throw new Error("writeTreePreservingPrefix: not used in this test");
    },
    writeTreeDelta: async () => {
      throw new Error("writeTreeDelta: not used in this test");
    },
    createPack: async () => {
      throw new Error("createPack: not used in this test");
    },
    commitPackedTip: () => {
      throw new Error("commitPackedTip: not used in this test");
    },
    forgetPackedTip: () => {
      throw new Error("forgetPackedTip: not used in this test");
    },
    packedTip: () => {
      throw new Error("packedTip: not used in this test");
    },
    resolveRef: async () => {
      throw new Error("resolveRef: not used in this test");
    },
    listRefs: async () => {
      throw new Error("listRefs: not used in this test");
    },
    resolveHead: async () => {
      throw new Error("resolveHead: not used in this test");
    },
    directoryReads: createRepoDirectoryReads(createNodeStorageRuntime()),
    getRepoDir: () => {
      throw new Error("getRepoDir: not used in this test");
    },
    openCommittedReads: async () => {
      throw new Error("openCommittedReads: not used in this test");
    },
    openCommittedReadsAtCommit: async () => {
      throw new Error("openCommittedReadsAtCommit: not used in this test");
    },
    receivePack: async (
      _principal: Principal,
      _repoId: RepoId,
      ref: string,
      pack: Uint8Array,
      commitSha: string,
      expectedOldSha: string | null,
    ) => {
      const call: ReceivePackCall = {
        ref,
        newSha: commitSha,
        expectedOldSha,
        packLength: pack.length,
      };
      calls.push(call);
      await stub(call);
      return [];
    },
    subscribe: () => {
      throw new Error("subscribe: not used in this test");
    },
  };
  return { store, calls };
}

// A pack header naming no object, which these stub stores never read.
const PACK_BYTES = new Uint8Array([
  0x50, 0x41, 0x43, 0x4b, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00,
]);

describe("handleReceivePack response framing", () => {
  test("Content-Type is application/x-git-receive-pack-result", async () => {
    const { store } = createStubStore(() => undefined);
    const body = buildBody(
      [
        {
          oldSha: ZERO_OID,
          newSha: "a".repeat(40),
          ref: "refs/heads/main",
        },
      ],
      PACK_BYTES,
      "report-status side-band-64k",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    expect(response.headers.get("content-type")).toBe(
      "application/x-git-receive-pack-result",
    );
  });
});

// As in git, a command id must be a full object id. The store reads an id
// as a path on disk, so a path must not reach it.
describe("handleReceivePack command ids", () => {
  test.each([
    ["new", ZERO_OID, "../../../../etc/hosts"],
    ["old", "../../../../etc/hosts", "1".repeat(40)],
    ["short new", ZERO_OID, "1".repeat(39)],
  ])(
    "a %s id that is not an object id is a malformed command",
    async (_, oldSha, newSha) => {
      const { store, calls } = createStubStore(() => undefined);
      const body = buildBody(
        [{ oldSha, newSha, ref: "refs/heads/main" }],
        PACK_BYTES,
        "report-status",
      );
      await expect(
        handleReceivePack(store, PRINCIPAL, REPO_ID, buildRequest(body)),
      ).rejects.toThrow("malformed receive-pack command");
      expect(calls).toEqual([]);
    },
  );
});

describe("handleReceivePack single-ref happy path", () => {
  test("emits unpack ok and ok <ref>", async () => {
    const { store, calls } = createStubStore(() => undefined);
    const newSha = "1".repeat(40);
    const body = buildBody(
      [{ oldSha: ZERO_OID, newSha, ref: "refs/heads/main" }],
      PACK_BYTES,
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    const text = await readBody(response);
    const expected =
      pktText("unpack ok\n") + pktText("ok refs/heads/main\n") + "0000";
    expect(text).toBe(expected);
    expect(calls).toEqual([
      {
        ref: "refs/heads/main",
        newSha,
        expectedOldSha: null,
        packLength: PACK_BYTES.length,
      },
    ]);
  });

  test("non-zero oldSha is forwarded as expectedOldSha", async () => {
    const { store, calls } = createStubStore(() => undefined);
    const oldSha = "a".repeat(40);
    const newSha = "b".repeat(40);
    const body = buildBody(
      [{ oldSha, newSha, ref: "refs/heads/main" }],
      PACK_BYTES,
      "report-status",
    );
    await handleReceivePack(store, PRINCIPAL, REPO_ID, buildRequest(body));
    expect(calls[0]?.expectedOldSha).toBe(oldSha);
  });
});

describe("handleReceivePack multi-ref sequence", () => {
  test("reports per-ref status in the order received", async () => {
    const { store } = createStubStore(() => undefined);
    const newShaA = "a".repeat(40);
    const newShaB = "b".repeat(40);
    const body = buildBody(
      [
        { oldSha: ZERO_OID, newSha: newShaA, ref: "refs/heads/main" },
        { oldSha: ZERO_OID, newSha: newShaB, ref: "refs/heads/dev" },
      ],
      PACK_BYTES,
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    const text = await readBody(response);
    const expected =
      pktText("unpack ok\n") +
      pktText("ok refs/heads/main\n") +
      pktText("ok refs/heads/dev\n") +
      "0000";
    expect(text).toBe(expected);
  });

  test("partial success produces mixed ok/ng status", async () => {
    const { store } = createStubStore((call) => {
      if (call.ref === "refs/heads/dev") {
        throw new Error("path_violation: dev tree not allowed");
      }
    });
    const newShaA = "a".repeat(40);
    const newShaB = "b".repeat(40);
    const body = buildBody(
      [
        { oldSha: ZERO_OID, newSha: newShaA, ref: "refs/heads/main" },
        { oldSha: ZERO_OID, newSha: newShaB, ref: "refs/heads/dev" },
      ],
      PACK_BYTES,
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    const text = await readBody(response);
    const expected =
      pktText("unpack ok\n") +
      pktText("ok refs/heads/main\n") +
      pktText("ng refs/heads/dev path-violation: dev tree not allowed\n") +
      "0000";
    expect(text).toBe(expected);
  });
});

describe("handleReceivePack substrate error translations", () => {
  test.each([
    {
      reason: "reference already exists",
      oldSha: ZERO_OID,
      expected: null,
      observed: "c".repeat(40),
    },
    {
      reason: "reference does not exist",
      oldSha: "a".repeat(40),
      expected: "a".repeat(40),
      observed: null,
    },
    {
      reason: "incorrect old value provided",
      oldSha: "a".repeat(40),
      expected: "a".repeat(40),
      observed: "c".repeat(40),
    },
  ])(
    "a failed compare-and-set translates to ng <ref> $reason",
    async ({ reason, oldSha, expected, observed }) => {
      const { store } = createStubStore(() => {
        throw new IncorrectOldValueError("refs/heads/main", expected, observed);
      });
      const body = buildBody(
        [{ oldSha, newSha: "b".repeat(40), ref: "refs/heads/main" }],
        PACK_BYTES,
        "report-status",
      );
      const response = await handleReceivePack(
        store,
        PRINCIPAL,
        REPO_ID,
        buildRequest(body),
      );
      const text = await readBody(response);
      expect(text).toBe(
        pktText("unpack ok\n") +
          pktText(`ng refs/heads/main ${reason}\n`) +
          "0000",
      );
    },
  );

  test("a new tip that is not a commit translates to ng <ref> invalid new value provided", async () => {
    const { store } = createStubStore(() => {
      throw new InvalidNewValueError("refs/heads/main", "b".repeat(40));
    });
    const body = buildBody(
      [{ oldSha: ZERO_OID, newSha: "b".repeat(40), ref: "refs/heads/main" }],
      PACK_BYTES,
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    expect(await readBody(response)).toBe(
      pktText("unpack ok\n") +
        pktText("ng refs/heads/main invalid new value provided\n") +
        "0000",
    );
  });

  test("path_violation translates byte-correct with reason", async () => {
    const { store } = createStubStore(() => {
      throw new Error("path_violation: foo not under skill/");
    });
    const body = buildBody(
      [
        {
          oldSha: ZERO_OID,
          newSha: "a".repeat(40),
          ref: "refs/heads/main",
        },
      ],
      PACK_BYTES,
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    const text = await readBody(response);
    const expected =
      pktText("unpack ok\n") +
      pktText("ng refs/heads/main path-violation: foo not under skill/\n") +
      "0000";
    expect(text).toBe(expected);
  });

  test("authorize_denied translates byte-correct to forbidden", async () => {
    const { store } = createStubStore(() => {
      throw new Error("authorize_denied: refPattern mismatch");
    });
    const body = buildBody(
      [
        {
          oldSha: ZERO_OID,
          newSha: "a".repeat(40),
          ref: "refs/heads/main",
        },
      ],
      PACK_BYTES,
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    const text = await readBody(response);
    const expected =
      pktText("unpack ok\n") +
      pktText("ng refs/heads/main forbidden\n") +
      "0000";
    expect(text).toBe(expected);
  });

  test("missing_objects translates to ng <ref> missing necessary objects", async () => {
    const { store } = createStubStore(() => {
      throw new Error("missing_objects: commit names a blob the store lacks");
    });
    const body = buildBody(
      [
        {
          oldSha: ZERO_OID,
          newSha: "a".repeat(40),
          ref: "refs/heads/main",
        },
      ],
      PACK_BYTES,
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    const text = await readBody(response);
    const expected =
      pktText("unpack ok\n") +
      pktText("ng refs/heads/main missing necessary objects\n") +
      "0000";
    expect(text).toBe(expected);
  });
});

describe("handleReceivePack ref name check", () => {
  test.each([
    ["a path that leaves the repository", "refs/heads/../../../../etc/hosts"],
    ["a component that ends in `.lock`", "refs/heads/main.lock"],
    ["a name outside refs/", "HEAD"],
    ["a one-level name under refs/", "refs/main"],
  ])("refuses %s as funny refname and touches no store", async (_case, ref) => {
    const { store, calls } = createStubStore(() => undefined);
    const body = buildBody(
      [
        { oldSha: ZERO_OID, newSha: "a".repeat(40), ref },
        { oldSha: "b".repeat(40), newSha: ZERO_OID, ref },
      ],
      PACK_BYTES,
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    const text = await readBody(response);
    expect(text).toBe(
      pktText("unpack ok\n") +
        pktText(`ng ${ref} funny refname\n`) +
        pktText(`ng ${ref} funny refname\n`) +
        "0000",
    );
    expect(calls).toHaveLength(0);
  });

  test("applies the valid refs of a push that also names a funny ref", async () => {
    const { store, calls } = createStubStore(() => undefined);
    const body = buildBody(
      [
        { oldSha: ZERO_OID, newSha: "a".repeat(40), ref: "refs/heads/a..b" },
        { oldSha: ZERO_OID, newSha: "a".repeat(40), ref: "refs/heads/main" },
      ],
      PACK_BYTES,
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    const text = await readBody(response);
    expect(text).toBe(
      pktText("unpack ok\n") +
        pktText("ng refs/heads/a..b funny refname\n") +
        pktText("ok refs/heads/main\n") +
        "0000",
    );
    expect(calls.map((call) => call.ref)).toEqual(["refs/heads/main"]);
  });
});

describe("handleReceivePack capability parsing", () => {
  test("strips NUL-separated capabilities from the first command line", async () => {
    const { store, calls } = createStubStore(() => undefined);
    const newSha = "a".repeat(40);
    const body = buildBody(
      [{ oldSha: ZERO_OID, newSha, ref: "refs/heads/main" }],
      PACK_BYTES,
      "report-status side-band-64k agent=git/2.40.0",
    );
    await handleReceivePack(store, PRINCIPAL, REPO_ID, buildRequest(body));
    expect(calls[0]?.ref).toBe("refs/heads/main");
  });
});

function pktText(payload: string): string {
  const enc = new TextEncoder().encode(payload);
  return hex4(enc.length + 4) + payload;
}

const tempDirs: string[] = [];

afterAll(async () => {
  await Promise.all(
    tempDirs.map((d) => fs.promises.rm(d, { recursive: true, force: true })),
  );
});

// A store whose `refs/heads/main` holds one commit, with a pack of that
// commit, to push it again under another name.
async function createStoreWithMain() {
  const dataDir = await fs.promises.mkdtemp(
    path.join(os.tmpdir(), "receive-pack-"),
  );
  tempDirs.push(dataDir);
  const handler: KindHandler = {
    kind: "skill",
    directoryPrefix: "skills-under-test",
    validatePush: () => ({ ok: true }),
    onRefUpdated: () => undefined,
  };
  const store = createRepoStore({
    runtime: createNodeStorageRuntime(),
    dataDir,
    signingKey: await generateKeyPair(),
    handlers: { skill: handler },
    authorize: () => ({ allowed: true }),
  });
  await store.initRepo(REPO_ID);
  const { commitSha } = await store.writeTree(
    { kind: "hub" },
    REPO_ID,
    "refs/heads/main",
    { files: { "a.txt": "a" }, message: "first" },
  );
  const { pack } = await store.createPack(
    { kind: "hub" },
    REPO_ID,
    "refs/heads/main",
  );
  return { store, commitSha, pack };
}

// git's receive-pack with `receive.denyDeletes` refuses to delete a
// branch. A request that only deletes sends no pack.
describe("handleReceivePack deletes", () => {
  test("a delete-only request with no pack is refused as deletion prohibited", async () => {
    const { store, commitSha } = await createStoreWithMain();
    const body = buildBody(
      [{ oldSha: commitSha, newSha: ZERO_OID, ref: "refs/heads/main" }],
      new Uint8Array(0),
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    expect(await readBody(response)).toBe(
      pktText("unpack ok\n") +
        pktText("ng refs/heads/main deletion prohibited\n") +
        "0000",
    );
    expect(await store.resolveRef(PRINCIPAL, REPO_ID, "refs/heads/main")).toBe(
      commitSha,
    );
  });

  test("a delete beside an update is refused, and the update applies", async () => {
    const { store, commitSha, pack } = await createStoreWithMain();
    const body = buildBody(
      [
        { oldSha: ZERO_OID, newSha: commitSha, ref: "refs/heads/dev" },
        { oldSha: commitSha, newSha: ZERO_OID, ref: "refs/heads/main" },
      ],
      pack,
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    expect(await readBody(response)).toBe(
      pktText("unpack ok\n") +
        pktText("ok refs/heads/dev\n") +
        pktText("ng refs/heads/main deletion prohibited\n") +
        "0000",
    );
    expect(await store.resolveRef(PRINCIPAL, REPO_ID, "refs/heads/main")).toBe(
      commitSha,
    );
  });

  // git takes a command whose old and new ids are both zero as a delete
  // that names no old tip, which no denyDeletes refuses. It answers one
  // for a ref that does not exist as done.
  test("a delete naming no old tip of a ref that does not exist is ok", async () => {
    const { store } = await createStoreWithMain();
    const body = buildBody(
      [{ oldSha: ZERO_OID, newSha: ZERO_OID, ref: "refs/heads/nope" }],
      new Uint8Array(0),
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    expect(await readBody(response)).toBe(
      pktText("unpack ok\n") + pktText("ok refs/heads/nope\n") + "0000",
    );
    expect(
      await store.resolveRef(PRINCIPAL, REPO_ID, "refs/heads/nope"),
    ).toBeNull();
  });

  // git deletes the ref here; the Hub deletes no ref.
  test("a delete naming no old tip of a ref that exists is refused as deletion prohibited", async () => {
    const { store, commitSha } = await createStoreWithMain();
    const body = buildBody(
      [{ oldSha: ZERO_OID, newSha: ZERO_OID, ref: "refs/heads/main" }],
      new Uint8Array(0),
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    expect(await readBody(response)).toBe(
      pktText("unpack ok\n") +
        pktText("ng refs/heads/main deletion prohibited\n") +
        "0000",
    );
    expect(await store.resolveRef(PRINCIPAL, REPO_ID, "refs/heads/main")).toBe(
      commitSha,
    );
  });

  // The Hub deletes no ref, so a delete outside refs/heads/, which git
  // would apply, is refused too.
  test("a delete of a tag is refused as deletion prohibited", async () => {
    const { store, calls } = createStubStore(() => undefined);
    const body = buildBody(
      [{ oldSha: "a".repeat(40), newSha: ZERO_OID, ref: "refs/tags/v1" }],
      new Uint8Array(0),
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    expect(await readBody(response)).toBe(
      pktText("unpack ok\n") +
        pktText("ng refs/tags/v1 deletion prohibited\n") +
        "0000",
    );
    expect(calls).toEqual([]);
  });
});

// The store reads the ref of a delete that names no old tip. The name
// check runs first, so the answer cannot tell whether a path outside the
// repository's refs exists on the Hub host.
describe("handleReceivePack ref name check before a delete reads the ref", () => {
  test.each([
    "HEAD",
    "main",
    "refs/heads/../../config",
    "refs/heads/../HEAD",
    "refs/heads/../../../../../../../../../../../../../etc/hosts",
    "refs/heads/../../../../../../../../../../../../../etc/no-such-file",
  ])("a delete naming no old tip of %s is a funny refname", async (ref) => {
    const { store } = await createStoreWithMain();
    const body = buildBody(
      [{ oldSha: ZERO_OID, newSha: ZERO_OID, ref }],
      new Uint8Array(0),
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    expect(await readBody(response)).toBe(
      pktText("unpack ok\n") + pktText(`ng ${ref} funny refname\n`) + "0000",
    );
  });

  test("a push that names a path outside the repository writes nothing there", async () => {
    const { store, commitSha, pack } = await createStoreWithMain();
    const outside = await fs.promises.mkdtemp(
      path.join(os.tmpdir(), "receive-pack-outside-"),
    );
    tempDirs.push(outside);
    const probe = path.join(outside, "probe");
    const ref = `refs/heads/${"../".repeat(32)}${probe.slice(1)}`;
    const body = buildBody(
      [{ oldSha: ZERO_OID, newSha: commitSha, ref }],
      pack,
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    expect(await readBody(response)).toBe(
      pktText("unpack ok\n") + pktText(`ng ${ref} funny refname\n`) + "0000",
    );
    expect(fs.existsSync(probe)).toBe(false);
  });
});

// git refuses to point a branch at an object that is not a commit, and
// does not peel an annotated tag: `git push hub v1:refs/heads/x` with an
// annotated tag `v1` gets `invalid new value provided`.
describe("handleReceivePack new tips that are not commits", () => {
  test.each(["blob", "tree", "tag"] as const)(
    "a %s pushed to a new branch is an invalid new value",
    async (kind) => {
      const { store, commitSha } = await createStoreWithMain();
      const dir = store.getRepoDir(REPO_ID);
      const blob = await git.writeBlob({
        fs,
        dir,
        blob: new TextEncoder().encode("not a commit"),
      });
      const tree = await git.writeTree({
        fs,
        dir,
        tree: [{ mode: "100644", path: "a.txt", oid: blob, type: "blob" }],
      });
      const tag = await git.writeTag({
        fs,
        dir,
        tag: {
          object: commitSha,
          type: "commit",
          tag: "v1",
          tagger: {
            name: "tagger",
            email: "tagger@example.com",
            timestamp: 0,
            timezoneOffset: 0,
          },
          message: "v1",
        },
      });
      const oid = { blob, tree, tag }[kind];
      const { packfile } = await git.packObjects({
        fs,
        dir,
        oids: kind === "tree" ? [tree, blob] : [oid],
      });
      if (packfile === undefined) throw new Error("packObjects");
      const body = buildBody(
        [{ oldSha: ZERO_OID, newSha: oid, ref: "refs/heads/x" }],
        packfile,
        "report-status",
      );

      const response = await handleReceivePack(
        store,
        PRINCIPAL,
        REPO_ID,
        buildRequest(body),
      );

      expect(await readBody(response)).toBe(
        pktText("unpack ok\n") +
          pktText("ng refs/heads/x invalid new value provided\n") +
          "0000",
      );
      expect(
        await store.resolveRef(PRINCIPAL, REPO_ID, "refs/heads/x"),
      ).toBeNull();
    },
  );
});

// git's receive-pack reports a pack it cannot read as `unpack <error>`,
// and every command, a delete included, as `unpacker error`.
describe("handleReceivePack unreadable packs", () => {
  test.each([
    {
      name: "a body that is not a pack",
      pack: new TextEncoder().encode("not a pack at all"),
      status: "protocol error (pack signature mismatch detected)",
    },
    {
      name: "a body shorter than a pack header",
      pack: new TextEncoder().encode("PACK"),
      status: "eof before pack header was fully read",
    },
    {
      name: "a pack of an unsupported version",
      pack: new Uint8Array([
        0x50, 0x41, 0x43, 0x4b, 0x00, 0x00, 0x00, 0x09, 0x00, 0x00, 0x00, 0x01,
      ]),
      status: "protocol error (pack version unsupported)",
    },
    {
      name: "a pack of fewer than 100 objects whose data does not inflate",
      pack: packWithBadData(1),
      status: "unpack-objects abnormal exit",
    },
    {
      name: "a pack of 100 objects whose data does not inflate",
      pack: packWithBadData(100),
      status: "index-pack abnormal exit",
    },
  ])("$name is answered as unpack $status", async ({ pack, status }) => {
    const { store, commitSha } = await createStoreWithMain();
    const body = buildBody(
      [
        { oldSha: commitSha, newSha: "b".repeat(40), ref: "refs/heads/main" },
        { oldSha: commitSha, newSha: ZERO_OID, ref: "refs/heads/main" },
      ],
      pack,
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    expect(await readBody(response)).toBe(
      pktText(`unpack ${status}\n`) +
        pktText("ng refs/heads/main unpacker error\n") +
        pktText("ng refs/heads/main unpacker error\n") +
        "0000",
    );
    expect(await store.resolveRef(PRINCIPAL, REPO_ID, "refs/heads/main")).toBe(
      commitSha,
    );
  });
});

// git verifies the whole pack, where isomorphic-git indexes each of these
// or what it reads of it.
describe("handleReceivePack damaged packs", () => {
  test.each([
    {
      name: "a pack whose trailer does not match",
      damage: (pack: Uint8Array) => {
        const damaged = pack.slice();
        const last = damaged.length - 1;
        damaged[last] = (damaged[last] ?? 0) ^ 0xff;
        return damaged;
      },
    },
    {
      name: "a pack cut short by 30 bytes",
      damage: (pack: Uint8Array) => pack.slice(0, pack.length - 30),
    },
    {
      name: "a header naming one object, with no data and no trailer",
      damage: (pack: Uint8Array) => pack.slice(0, 12),
    },
    {
      name: "a thin pack whose delta base the store does not hold",
      damage: () => thinPackOnMissingBase(),
    },
  ])("$name is answered as git's unpacker error", async ({ damage }) => {
    const { store, commitSha, pack } = await createStoreWithMain();
    const body = buildBody(
      [{ oldSha: ZERO_OID, newSha: commitSha, ref: "refs/heads/dev" }],
      damage(pack),
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    expect(await readBody(response)).toBe(
      pktText("unpack unpack-objects abnormal exit\n") +
        pktText("ng refs/heads/dev unpacker error\n") +
        "0000",
    );
    expect(
      await store.resolveRef(PRINCIPAL, REPO_ID, "refs/heads/dev"),
    ).toBeNull();
  });

  // The store refuses a push to a Hub-owned ref before it reads the pack,
  // where git, which has no such refusal, unpacks first.
  test("a pack that is not a pack, for a ref the principal may not push, is an unpacker error", async () => {
    const { store, commitSha } = await createStoreWithMain();
    const body = buildBody(
      [{ oldSha: ZERO_OID, newSha: commitSha, ref: "refs/interchange/x" }],
      new TextEncoder().encode("not a pack at all"),
      "report-status",
    );
    const response = await handleReceivePack(
      store,
      PRINCIPAL,
      REPO_ID,
      buildRequest(body),
    );
    expect(await readBody(response)).toBe(
      pktText("unpack protocol error (pack signature mismatch detected)\n") +
        pktText("ng refs/interchange/x unpacker error\n") +
        "0000",
    );
  });
});

// git unpacks the pack whenever a command is not a delete, so even a
// command that changes nothing fails on a pack it cannot read.
describe("handleReceivePack no-op commands", () => {
  test("a no-op command on a checked ref with a pack whose data does not inflate is an unpacker error", async () => {
    const { store, commitSha, pack } = await createStoreWithMain();
    const push = async (oldSha: string, body: Uint8Array) =>
      readBody(
        await handleReceivePack(
          store,
          PRINCIPAL,
          REPO_ID,
          buildRequest(
            buildBody(
              [{ oldSha, newSha: commitSha, ref: "refs/heads/dev" }],
              body,
              "report-status",
            ),
          ),
        ),
      );
    expect(await push(ZERO_OID, pack)).toBe(
      pktText("unpack ok\n") + pktText("ok refs/heads/dev\n") + "0000",
    );

    expect(await push(commitSha, packWithBadData(1))).toBe(
      pktText("unpack unpack-objects abnormal exit\n") +
        pktText("ng refs/heads/dev unpacker error\n") +
        "0000",
    );
    expect(await store.resolveRef(PRINCIPAL, REPO_ID, "refs/heads/dev")).toBe(
      commitSha,
    );
  });
});

// A pack header naming `count` objects, followed by a blob whose data is
// not zlib.
function packWithBadData(count: number): Uint8Array {
  const header = [0x50, 0x41, 0x43, 0x4b, 0x00, 0x00, 0x00, 0x02];
  const entries = [
    count >>> 24,
    (count >>> 16) & 0xff,
    (count >>> 8) & 0xff,
    count & 0xff,
  ];
  return new Uint8Array([
    ...header,
    ...entries,
    0x35,
    ...new Array<number>(30).fill(0),
  ]);
}

// A pack of one delta on a base object no store holds.
function thinPackOnMissingBase(): Uint8Array {
  // Source size 5, target size 3, then an insert of "abc".
  const delta = new Uint8Array([0x05, 0x03, 0x03, 0x61, 0x62, 0x63]);
  const body = new Uint8Array([
    ...new TextEncoder().encode("PACK"),
    0x00,
    0x00,
    0x00,
    0x02,
    0x00,
    0x00,
    0x00,
    0x01,
    // A ref delta (type 7) of `delta.length` bytes, then its base's id.
    0x70 | delta.length,
    ...new Array<number>(20).fill(0xee),
    ...zlib.deflateSync(delta),
  ]);
  return new Uint8Array([...body, ...createHash("sha1").update(body).digest()]);
}
