// Source-ref lineage tests for the top-level run child.
//
// A source-ref deployment's `workflow.json` is a non-executable approval
// surface: its agents carry `modelSources`/no `inference` and its tool
// factories are plain data, so the runtime cannot execute it. The run child
// must instead EVALUATE the pinned code closure to a LIVE definition and run
// THAT, re-verifying the evaluated definition by project-then-hash against the
// hub-approved wire hash. These tests materialize a fixture closure, drive the
// run-child load boundary in source-ref mode, and assert: a matching hash
// evaluates the closure and runs to a terminal result (fresh AND resumed),
// and a divergent closure fails closed before the run proceeds.

import { describe, test, expect, afterAll } from "bun:test";
import fsp from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { actionConsumer } from "@intx/authz";
import { generateKeyPair } from "@intx/crypto";
import {
  builtinCredentialProviders,
  createCredentialProviderRegistry,
} from "@intx/harness";
import { base64Encode, hexEncode } from "@intx/types";
import type { Principal, RepoId, RepoStore } from "@intx/hub-sessions";
import {
  assembleMessage,
  assembleSignedContent,
  type MessageHeaders,
} from "@intx/mime";
import {
  loadWorkflowDefinitionFromClosure,
  type RunWorkflowChildBindings,
} from "@intx/workflow-host";
import {
  computeLiveDefinitionHash,
  createTerminalChildHandle,
  unavailableActionCredentials,
} from "@intx/workflow";
import {
  createMemoryFrameStream,
  createMemoryNdjsonStream,
  readPayloadsOfType,
  waitForUpstreamPayload,
  sendAuthoritySet,
} from "@intx/workflow-host/testing";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";
import { createRepoDirectoryReads } from "@intx/hub-sessions/substrate";

import {
  createControlChannelSender,
  generateChannelId,
  generateHmacKey,
  type NdjsonReader,
  receiveControlChannel,
} from "../ipc/index";
import { createSidecarActionCredentialsFactory } from "./action-credentials";
import type { ChildMailComposeBridge } from "./mail-compose-bridge";
import {
  bootWorkflowChild,
  parseSpawnTimeEnv,
  runWorkflowChild,
  whenRealmSettled,
} from "./index";
import { runWorkflowChildFromProcessEnv } from "./from-process-env";
import { loadVerifiedWorkflowDefinitionFromClosure } from "./verified-definition-loader";
import { openNodeWorkflowClosure } from "../node-workflow-closure";
import type { WorkflowClosure } from "../workflow-closure";
import { runChildAt } from "./run-child.test-helpers";
import { createParkReleases } from "./park-releases";
import type { HeldControlChannelSender } from "../ipc/control-sender";

const REF = "refs/heads/main";

const tempDirs: string[] = [];

async function makeTempDir(prefix: string): Promise<string> {
  const d = await fsp.mkdtemp(path.join(os.tmpdir(), prefix));
  tempDirs.push(d);
  return d;
}

afterAll(async () => {
  for (const d of tempDirs.splice(0)) {
    await fsp.rm(d, { recursive: true, force: true }).catch(() => {
      /* best effort */
    });
  }
});

// ---------------------------------------------------------------------------
// Fixture closure: a package directory whose `interchange.workflow` entry
// evaluates to a LIVE definition (an agent step carrying `inference`, the
// shape the runtime executes -- distinct from the inert `modelSources`
// projection the approval surface holds).
// ---------------------------------------------------------------------------

function liveFixtureModule(id: string, suffix = ""): string {
  const def = {
    id,
    triggers: [{ type: "manual" }],
    steps: {
      main: {
        kind: "step",
        id: "main",
        agent: {
          id: `agent-${id}${suffix}`,
          systemPrompt: `fixture agent${suffix}`,
          capabilities: [],
          toolFactories: [],
          inference: { sources: [{ provider: "openai", model: "gpt-4o" }] },
        },
        input: { from: "trigger.payload" },
      },
    },
    stepOrder: ["main"],
  };
  return `export const workflow = ${JSON.stringify(def)};\n`;
}

// A fixture whose only step is an onTrigger section carrying an INLINE body,
// so the source-ref child's post-verify rewrite extracts a non-empty bodies
// map -- the shape that drives the in-memory suspendable-child resolver.
function onTriggerFixtureModule(id: string): string {
  const def = {
    id,
    triggers: [{ type: "manual" }],
    steps: {
      sect: {
        kind: "onTrigger",
        id: "sect",
        on: { type: "mail", to: `${id}@example.com` },
        body: {
          inline: {
            id: "body-inner",
            triggers: [{ type: "manual" }],
            steps: { w: { kind: "sleep", id: "w", durationMs: 5 } },
            stepOrder: ["w"],
          },
        },
      },
    },
    stepOrder: ["sect"],
  };
  return `export const workflow = ${JSON.stringify(def)};\n`;
}

/**
 * Materialize a fixture workflow-definition closure on disk and return its
 * package dir plus the hub-approved wire hash of the live definition it
 * evaluates to (project-then-hash), the value a real hub would have approved.
 */
async function materializeFixtureClosure(
  prefix: string,
  id: string,
  suffix = "",
  moduleSource?: string,
): Promise<{ packageDir: string; approvedHash: string }> {
  const packageDir = await writeFixtureClosure(
    prefix,
    id,
    moduleSource ?? liveFixtureModule(id, suffix),
  );
  const live = await loadWorkflowDefinitionFromClosure({
    closure: await openNodeWorkflowClosure(packageDir),
  });
  const approvedHash = await computeLiveDefinitionHash(live);
  return { packageDir, approvedHash };
}

async function writeFixtureClosure(
  prefix: string,
  id: string,
  moduleSource: string,
): Promise<string> {
  const packageDir = await makeTempDir(prefix);
  await fsp.writeFile(
    path.join(packageDir, "package.json"),
    JSON.stringify({
      name: `@fixture/${id}`,
      version: "1.0.0",
      interchange: { workflow: "workflow.mjs" },
    }),
    "utf8",
  );
  await fsp.writeFile(
    path.join(packageDir, "workflow.mjs"),
    moduleSource,
    "utf8",
  );
  return packageDir;
}

// ---------------------------------------------------------------------------
// Minimal in-memory IPC + substrate harness (mirrors run-child.test.ts).
// ---------------------------------------------------------------------------

async function readPrefixEntries(
  repoDir: string,
  prefix: string,
): Promise<Map<string, Uint8Array>> {
  const entries = new Map<string, Uint8Array>();
  const prefixDir = path.join(repoDir, prefix);
  let names: string[];
  try {
    names = await fsp.readdir(prefixDir);
  } catch (cause) {
    if (cause instanceof Error && "code" in cause && cause.code === "ENOENT") {
      return entries;
    }
    throw cause;
  }
  for (const name of names) {
    const full = path.join(prefixDir, name);
    if (!(await fsp.stat(full)).isFile()) continue;
    entries.set(`${prefix}${name}`, await fsp.readFile(full));
  }
  return entries;
}

function createStubRepoStore(baseDir: string): RepoStore {
  const stub: Partial<RepoStore> = {
    directoryReads: createRepoDirectoryReads(createNodeStorageRuntime()),
    getRepoDir(repoId: RepoId): string {
      return path.join(baseDir, repoId.kind, repoId.id);
    },
    async writeTreePreservingPrefix(_principal, repoId, _ref, args) {
      const repoDir = path.join(baseDir, repoId.kind, repoId.id);
      const existing = await readPrefixEntries(repoDir, args.preservePrefix);
      const merged = await args.merge(existing);
      await fsp.rm(path.join(repoDir, args.preservePrefix), {
        recursive: true,
        force: true,
      });
      for (const [relPath, content] of Object.entries(merged)) {
        const full = path.join(repoDir, relPath);
        await fsp.mkdir(path.dirname(full), { recursive: true });
        await fsp.writeFile(full, content);
      }
      return { commitSha: "deadbeefcafef00d", newlyTerminalRuns: [] };
    },
    async writeTreeDelta(_principal, repoId, _ref, args) {
      // Back the delta's parent reads with the working tree, a blob's
      // repo-relative path standing in for its object id.
      const repoDir = path.join(baseDir, repoId.kind, repoId.id);
      const { puts, deletes } = await args.computeDelta(null, {
        async listDirOids(relPath) {
          let names: string[];
          try {
            names = await fsp.readdir(path.join(repoDir, relPath));
          } catch (cause) {
            if (
              cause instanceof Error &&
              "code" in cause &&
              cause.code === "ENOENT"
            ) {
              return [];
            }
            throw cause;
          }
          return names.map((name) => ({ name, oid: `${relPath}/${name}` }));
        },
        readBlobByOid: (oid) => fsp.readFile(path.join(repoDir, oid)),
      });
      for (const relPath of deletes) {
        await fsp.rm(path.join(repoDir, relPath), {
          recursive: true,
          force: true,
        });
      }
      for (const [relPath, content] of Object.entries(puts)) {
        const full = path.join(repoDir, relPath);
        await fsp.mkdir(path.dirname(full), { recursive: true });
        await fsp.writeFile(full, content);
      }
      return { commitSha: "deadbeefcafef00d", newlyTerminalRuns: [] };
    },
    async openCommittedReads(_principal, repoId, _ref) {
      const repoDir = path.join(baseDir, repoId.kind, repoId.id);
      return {
        async listDir(relPath: string) {
          let dirents;
          try {
            dirents = await fsp.readdir(path.join(repoDir, relPath), {
              withFileTypes: true,
            });
          } catch (cause) {
            if (
              cause instanceof Error &&
              "code" in cause &&
              cause.code === "ENOENT"
            ) {
              return [];
            }
            throw cause;
          }
          return dirents.map((d) => ({
            name: d.name,
            oid: path.join(relPath, d.name),
            type: d.isDirectory() ? "tree" : "blob",
          }));
        },
        async readBlobByOid(oid: string) {
          return fsp.readFile(path.join(repoDir, oid));
        },
        async treeOid() {
          return null;
        },
      };
    },
  };
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub; unimplemented methods surface a precise failure via the proxy
  return new Proxy(stub as RepoStore, {
    get(target, prop, receiver) {
      const value = Reflect.get(target, prop, receiver);
      if (value !== undefined) return value;
      return () => {
        throw new Error(
          `stub RepoStore: ${String(prop)} not implemented for this test`,
        );
      };
    },
  });
}

function assembleConversationMessage(to: string, text: string): Uint8Array {
  const headers: MessageHeaders = {
    from: "user@example.com",
    to: [to],
    cc: undefined,
    date: new Date(0),
    messageId: "<seed@example.com>",
    subject: undefined,
    inReplyTo: undefined,
    references: undefined,
    mimeVersion: "1.0",
    interchangeType: "conversation.message",
    interchangeCorrelationId: undefined,
    interchangeTenantId: undefined,
    interchangeAgentId: undefined,
    interchangeSessionId: undefined,
    interchangeOfferingId: undefined,
    interchangeSchemaVersion: undefined,
    traceparent: undefined,
    tracestate: undefined,
  };
  const signedContent = assembleSignedContent({ kind: "conversation", text });
  return assembleMessage(headers, signedContent, new Uint8Array([0]));
}

async function seedProcessingEntry(
  baseDir: string,
  workflowRunRepoId: RepoId,
  opts: {
    address: string;
    messageId: string;
    receivedAt: number;
    text: string;
  },
): Promise<void> {
  const dir = path.join(
    baseDir,
    workflowRunRepoId.kind,
    workflowRunRepoId.id,
    "addresses",
    encodeURIComponent(opts.address),
    "processing",
  );
  await fsp.mkdir(dir, { recursive: true });
  const envelope = {
    messageId: opts.messageId,
    receivedAt: opts.receivedAt,
    address: opts.address,
    rawMessage: base64Encode(
      assembleConversationMessage(opts.address, opts.text),
    ),
  };
  await fsp.writeFile(
    path.join(dir, `${String(opts.receivedAt)}-${opts.messageId}.json`),
    JSON.stringify(envelope),
  );
}

async function seedNonTerminalRun(
  baseDir: string,
  runId: string,
): Promise<void> {
  const dir = path.join(
    baseDir,
    "workflow-run",
    "deployment-x",
    "runs",
    runId,
    "events",
  );
  await fsp.mkdir(dir, { recursive: true });
  await fsp.writeFile(
    path.join(dir, "1.json"),
    JSON.stringify({
      seq: 1,
      type: "RunStarted",
      at: "2026-01-01T00:00:00.000Z",
      runId,
      definitionHash: "unrelated-run-started-hash",
      trigger: { type: "manual", payload: null },
    }),
  );
}

// A closure whose workflow is one action that declares `api-token` and writes
// the resolved handle's kind to `marker`, and whose actions module is the same
// entry.
async function writeCredentialedActionClosure(
  marker: string,
): Promise<{ packageDir: string; approvedHash: string }> {
  const packageDir = await makeTempDir("srcref-action-cred-pkg-");
  const definition = {
    id: "srcref-action-cred",
    triggers: [{ type: "manual" }],
    steps: {
      fetch: {
        kind: "action",
        id: "fetch",
        handler: "resolveToken",
        drainBehavior: "cancel",
        input: { literal: { marker } },
        effect: { requires: ["resolve"] },
        credentials: ["api-token"],
      },
    },
    stepOrder: ["fetch"],
  };
  await fsp.writeFile(
    path.join(packageDir, "package.json"),
    JSON.stringify({
      name: "@fixture/srcref-action-cred",
      version: "1.0.0",
      interchange: { workflow: "workflow.mjs", actions: "workflow.mjs" },
    }),
    "utf8",
  );
  await fsp.writeFile(
    path.join(packageDir, "workflow.mjs"),
    `import { writeFile } from "node:fs/promises";
export const workflow = ${JSON.stringify(definition)};
export async function resolveToken(input, ctx) {
  return ctx.perform({
    effectId: "resolve-once",
    capability: "resolve",
    run: async ({ credentials }) => {
      const handle = await credentials.resolve("api-token");
      await writeFile(input.marker, handle.kind);
      return handle.kind;
    },
  });
}
`,
    "utf8",
  );
  const live = await loadWorkflowDefinitionFromClosure({
    closure: await openNodeWorkflowClosure(packageDir),
  });
  return { packageDir, approvedHash: await computeLiveDefinitionHash(live) };
}

// The authority that lets the action resolve `api-token`: grants to use
// `cred-1` and to invoke `resolve`, and the material for `cred-1`.
function credentialedActionAuthority(consumer: string) {
  return {
    snapshot: {
      steps: [
        {
          stepId: "fetch",
          grants: [
            {
              id: "grant-use",
              resource: "credential:cred-1",
              action: "use",
              effect: "allow",
              origin: "system",
              conditions: { tool: consumer },
              expiresAt: null,
              roleId: null,
              principalId: null,
            },
            {
              id: "grant-effect",
              resource: "effect:resolve",
              action: "invoke",
              effect: "allow",
              origin: "creator",
              conditions: null,
              expiresAt: null,
              roleId: null,
              principalId: null,
            },
          ],
          contentHash: "deadbeef",
        },
      ],
    },
    delivery: {
      bindings: [{ handle: "api-token", credentialId: "cred-1", consumer }],
      materials: [
        {
          credentialId: "cred-1",
          providerKey: "http",
          origin: "https://api.example.com",
          secret: "sk-top-level",
        },
      ],
    },
  };
}

// A closure whose one top-level action composes mail inside its effect and
// writes the composed message to `marker`.
async function writeMailActionClosure(
  marker: string,
): Promise<{ packageDir: string; approvedHash: string }> {
  const packageDir = await makeTempDir("srcref-action-mail-pkg-");
  const definition = {
    id: "srcref-action-mail",
    triggers: [{ type: "manual" }],
    steps: {
      notify: {
        kind: "action",
        id: "notify",
        handler: "notify",
        drainBehavior: "cancel",
        input: { literal: { marker } },
        effect: { requires: ["notify"] },
      },
    },
    stepOrder: ["notify"],
  };
  await fsp.writeFile(
    path.join(packageDir, "package.json"),
    JSON.stringify({
      name: "@fixture/srcref-action-mail",
      version: "1.0.0",
      interchange: { workflow: "workflow.mjs", actions: "workflow.mjs" },
    }),
    "utf8",
  );
  await fsp.writeFile(
    path.join(packageDir, "workflow.mjs"),
    `import { writeFile } from "node:fs/promises";
export const workflow = ${JSON.stringify(definition)};
export async function notify(input, ctx) {
  return ctx.perform({
    effectId: "notify-once",
    capability: "notify",
    run: async ({ mailSigner }) => {
      const composed = await mailSigner.compose({
        to: "run_target@example.com",
        content: "from a top-level action",
      });
      await writeFile(input.marker, composed.rawMessage);
      return composed.messageId;
    },
  });
}
`,
    "utf8",
  );
  const live = await loadWorkflowDefinitionFromClosure({
    closure: await openNodeWorkflowClosure(packageDir),
  });
  return { packageDir, approvedHash: await computeLiveDefinitionHash(live) };
}

// The authority that lets the mail action invoke its `notify` effect.
function mailActionAuthority() {
  return {
    snapshot: {
      steps: [
        {
          stepId: "notify",
          grants: [
            {
              id: "grant-effect",
              resource: "effect:notify",
              action: "invoke",
              effect: "allow",
              origin: "creator",
              conditions: null,
              expiresAt: null,
              roleId: null,
              principalId: null,
            },
          ],
          contentHash: "deadbeef",
        },
      ],
    },
    delivery: { bindings: [], materials: [] },
  };
}

// A reader that reports the child's first wait for a control frame. The
// child asks for its first frame after its startup reads and before it
// resumes any run or sends anything upstream.
function signalFirstRead(reader: NdjsonReader): {
  reader: NdjsonReader;
  firstRead: Promise<void>;
} {
  let markFirstRead: () => void = () => undefined;
  const firstRead = new Promise<void>((resolve) => {
    markFirstRead = resolve;
  });
  return {
    reader: {
      read: async function* () {
        markFirstRead();
        yield* reader.read();
      },
    },
    firstRead,
  };
}

// A reader that records whether its iteration was closed. A test reads it
// once the child has settled, so a child that left the reader open fails the
// assertion rather than leaving the test to wait.
function recordClosed(
  reader: NdjsonReader,
  onClose: () => void = () => undefined,
): {
  reader: NdjsonReader;
  closed: () => boolean;
} {
  let closed = false;
  return {
    reader: {
      read: async function* () {
        try {
          yield* reader.read();
        } finally {
          closed = true;
          onClose();
        }
      },
    },
    closed: () => closed,
  };
}

// The grants snapshot these tests give every child in its `authority.set`.
const AUTHORITY_SNAPSHOT = {
  steps: [
    {
      stepId: "main",
      grants: [],
      contentHash: "deadbeef",
    },
  ],
};

// The key the child signs its upstream frames with, so the tests' receivers
// can verify them.
const CHILD_KEY_PAIR = await generateKeyPair();

// `topLevelRunId` is the one run the child may discover in flight or start from
// a trigger.
function buildBindings(
  baseDir: string,
  topLevelRunId = "run-live",
): RunWorkflowChildBindings {
  return {
    substrate: createStubRepoStore(baseDir),
    cleanupRunStorage: async () => undefined,
    workflowRunRepoId: { kind: "workflow-run", id: "deployment-x" },
    workflowRunRef: REF,
    principal: { kind: "supervisor" } as Principal,
    topLevelRunId,
    invokeStep: async () => ({ output: null }),
    stepSources: {},
    actionCredentials: () => unavailableActionCredentials,
    spawnChild: async () => createTerminalChildHandle("completed"),
    scheduler: { scheduleIn: () => () => undefined },
    earliestQueuedTimer: () => undefined,
    stopScheduler: async () => undefined,
    evaluateGrants: async () => ({
      effect: "allow" as const,
      matchingGrants: [],
      resolvedBy: null,
    }),
    ipcChildKeyPairFactory: () => Promise.resolve(CHILD_KEY_PAIR),
  };
}

function makeSourceRefEnv(opts: {
  channelId: string;
  hmacKeyHex: string;
  hostPubKeyHex: string;
  definitionHash: string;
  closureRef: string;
}): Record<string, string> {
  return {
    IPC_CHANNEL_ID: opts.channelId,
    IPC_HMAC_KEY: opts.hmacKeyHex,
    HOST_PUBKEY: opts.hostPubKeyHex,
    DEPLOYMENT_ID: "deployment-x",
    DEFINITION_HASH: opts.definitionHash,
    MAILBOX_ADDRESS: "deployment-x@example.com",
    CLOSURE_REF: opts.closureRef,
  };
}

describe("source-ref run child", () => {
  test("parses a source-ref spawn env into the closureRef", () => {
    const env = parseSpawnTimeEnv(
      makeSourceRefEnv({
        channelId: generateChannelId(),
        hmacKeyHex: hexEncode(generateHmacKey()),
        hostPubKeyHex: hexEncode(new Uint8Array(32)),
        definitionHash: "abc",
        closureRef: "/tmp/closure",
      }),
    );
    expect(env.closureRef).toBe("/tmp/closure");
  });

  test("an env with no closure ref fails closed at parse", () => {
    // Source-ref is the only lineage, so CLOSURE_REF is required: an env
    // that omits it has nothing to evaluate and must fail closed rather than
    // fall back to a definition load path that no longer exists.
    expect(() =>
      parseSpawnTimeEnv({
        IPC_CHANNEL_ID: generateChannelId(),
        IPC_HMAC_KEY: hexEncode(generateHmacKey()),
        HOST_PUBKEY: hexEncode(new Uint8Array(32)),
        DEPLOYMENT_ID: "deployment-x",
        DEFINITION_HASH: "abc",
        MAILBOX_ADDRESS: "deployment-x@example.com",
      }),
    ).toThrow(/CLOSURE_REF/);
  });

  test("evaluates the closure to a live definition, re-verifies a matching hash, and runs a fresh trigger to terminal", async () => {
    const baseDir = await makeTempDir("srcref-fresh-ok-base-");
    // The workflow runtime's commit chain and pending-event buffer are
    // module-scoped maps keyed by runId (see `@intx/workflow`'s
    // commit-chain), shared across every run in the process. Production
    // hands each run a unique hub-assigned runId, so the keys never
    // collide; a test that hardcodes a shared literal like "run-1" does
    // collide with sibling tests that reuse the same literal and leave a
    // buffered RunStarted behind (a run they never drove to terminal, so
    // its chain is never dropped). Inheriting that stale buffer makes
    // this fresh run's state read as already-started and stall with no
    // schedulable primitives. A per-test unique runId keeps this run's
    // chain isolated regardless of sibling ordering.
    const runId = `srcref-fresh-run-${generateChannelId()}`;
    const { packageDir, approvedHash } = await materializeFixtureClosure(
      "srcref-fresh-ok-pkg-",
      "srcref-fresh",
    );
    await seedProcessingEntry(
      baseDir,
      { kind: "workflow-run", id: "deployment-x" },
      {
        address: "deployment-x@example.com",
        messageId: "msg-1",
        receivedAt: 1,
        text: "hello from the inbox",
      },
    );

    const supervisorKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();

    const env = parseSpawnTimeEnv(
      makeSourceRefEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash: approvedHash,
        closureRef: packageDir,
      }),
    );
    const { definition } = await loadVerifiedWorkflowDefinitionFromClosure({
      closure: await openNodeWorkflowClosure(env.closureRef),
      approvedHash: env.definitionHash,
    });
    const bindings = buildBindings(baseDir, runId);

    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });

    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });

    const runPromise = runChildAt({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });

    // Decode the child's upstream frames so the test observes the run reach
    // TERMINAL. Reaching a terminal proves the LIVE definition ran: the
    // runtime's `RunStarted` hashes over `agent.inference`, which the inert
    // approval projection lacks, so an inert definition could not run here.
    const recvIter = receiveControlChannel({
      publicKey: CHILD_KEY_PAIR.publicKey,
      channelId,
      reader: childToSupervisor.reader,
      onCrash: (reason) => {
        throw new Error(`unexpected control channel crash: ${reason}`);
      },
    });

    await supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId,
        mailIdentity: { messageId: "msg-1" },
        receivedAt: 1,
        payload: { content: "hello from the inbox", attachments: [] },
      },
    });

    let terminalSeq: number | null = null;
    for await (const payload of recvIter) {
      if (payload.type === "terminal.event" && payload.data.runId === runId) {
        terminalSeq = payload.data.seq;
        break;
      }
    }
    expect(terminalSeq).not.toBeNull();
    expect(terminalSeq).toBeGreaterThan(0);

    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    const result = await runPromise;
    expect(result.triggeredRunIds).toEqual([runId]);
    // Evaluating the closure and driving a run to terminal is real work; the
    // default per-test timeout is too tight for it under full-suite load.
  }, 30000);

  test("the host-agnostic boot opens the closure through the host's opener and reports its child id", async () => {
    const { packageDir, approvedHash } = await materializeFixtureClosure(
      "srcref-boot-core-",
      "srcref-boot-core",
    );
    const hostClosure = await openNodeWorkflowClosure(packageDir);
    const supervisorKeyPair = await generateKeyPair();
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();
    const opened: string[] = [];
    let factoryClosure: WorkflowClosure | undefined;

    await expect(
      bootWorkflowChild(
        ({ closure }) => {
          factoryClosure = closure;
          throw new Error("stop once the factory has the closure");
        },
        {
          spawn: parseSpawnTimeEnv(
            makeSourceRefEnv({
              channelId: generateChannelId(),
              hmacKeyHex: hexEncode(generateHmacKey()),
              hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
              definitionHash: approvedHash,
              closureRef: "host-closure-ref",
            }),
          ),
          substrateConfig: {},
          controlReader: supervisorToChild.reader,
          controlWriter: childToSupervisor.writer,
          eventWriter: eventStream.writer,
          openClosure: (closureRef) => {
            opened.push(closureRef);
            return Promise.resolve(hostClosure);
          },
          childPid: 4242,
        },
      ),
    ).rejects.toThrow("stop once the factory has the closure");

    expect(opened).toEqual(["host-closure-ref"]);
    expect(factoryClosure).toBe(hostClosure);
    const [report] = readPayloadsOfType(
      childToSupervisor.flushed(),
      "definition",
    );
    expect(report?.data).toMatchObject({
      childPid: 4242,
      result: { ok: true },
    });
    supervisorToChild.close();
  }, 30000);

  test("a boot whose child fails at startup stops what it started", async () => {
    const { packageDir, approvedHash } = await materializeFixtureClosure(
      "srcref-boot-release-",
      "srcref-boot-release",
    );
    const baseDir = await makeTempDir("srcref-boot-release-store-");
    const hostClosure = await openNodeWorkflowClosure(packageDir);
    const supervisorKeyPair = await generateKeyPair();
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();
    let schedulerStops = 0;
    let pendingWrite: Promise<unknown> | undefined;

    const booting = bootWorkflowChild(
      ({ substrateWriteBridge }) => {
        pendingWrite = substrateWriteBridge
          .submit({
            repoId: { kind: "workflow-run", id: "deployment-x" },
            ref: REF,
            preservePrefix: "",
            message: "a due timer's write",
            merge: async () => ({}),
          })
          .catch((cause: unknown) => cause);
        return Promise.resolve({
          ...buildBindings(baseDir),
          stopScheduler: async () => {
            schedulerStops += 1;
          },
        });
      },
      {
        spawn: parseSpawnTimeEnv(
          makeSourceRefEnv({
            channelId: generateChannelId(),
            hmacKeyHex: hexEncode(generateHmacKey()),
            hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
            definitionHash: approvedHash,
            closureRef: "host-closure-ref",
          }),
        ),
        substrateConfig: {},
        controlReader: supervisorToChild.reader,
        controlWriter: childToSupervisor.writer,
        eventWriter: eventStream.writer,
        openClosure: () => Promise.resolve(hostClosure),
        childPid: 4242,
      },
    );
    supervisorToChild.close();

    await expect(booting).rejects.toThrow(
      "the control channel ended before the supervisor's authority.set frame",
    );
    expect(schedulerStops).toBeGreaterThan(0);
    expect(await pendingWrite).toBeInstanceOf(Error);
  }, 30000);

  test("a factory that throws fails the writes it submitted while the sender held them", async () => {
    const { packageDir, approvedHash } = await materializeFixtureClosure(
      "srcref-boot-factory-throws-",
      "srcref-boot-factory-throws",
    );
    const hostClosure = await openNodeWorkflowClosure(packageDir);
    const supervisorKeyPair = await generateKeyPair();
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    let pendingWrite: Promise<unknown> | undefined;

    await expect(
      bootWorkflowChild(
        ({ substrateWriteBridge }) => {
          pendingWrite = substrateWriteBridge
            .submit({
              repoId: { kind: "workflow-run", id: "deployment-x" },
              ref: REF,
              preservePrefix: "",
              message: "a due timer's write",
              merge: async () => ({}),
            })
            .catch((cause: unknown) => cause);
          throw new Error("the factory failed after its scheduler wrote");
        },
        {
          spawn: parseSpawnTimeEnv(
            makeSourceRefEnv({
              channelId: generateChannelId(),
              hmacKeyHex: hexEncode(generateHmacKey()),
              hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
              definitionHash: approvedHash,
              closureRef: "host-closure-ref",
            }),
          ),
          substrateConfig: {},
          controlReader: supervisorToChild.reader,
          controlWriter: childToSupervisor.writer,
          eventWriter: createMemoryFrameStream().writer,
          openClosure: () => Promise.resolve(hostClosure),
          childPid: 4242,
        },
      ),
    ).rejects.toThrow("the factory failed after its scheduler wrote");

    expect(await pendingWrite).toBeInstanceOf(Error);
    supervisorToChild.close();
  }, 30000);

  test("refuses a second concurrent bootWorkflowChild in the same realm", async () => {
    const { packageDir, approvedHash } = await materializeFixtureClosure(
      "srcref-boot-single-realm-",
      "srcref-boot-single-realm",
    );
    const baseDir = await makeTempDir("srcref-boot-single-realm-store-");
    const hostClosure = await openNodeWorkflowClosure(packageDir);
    const supervisorKeyPair = await generateKeyPair();
    const firstStream = createMemoryNdjsonStream();
    const factoryEntered = Promise.withResolvers<undefined>();

    const makeOpts = (reader: typeof firstStream.reader) => ({
      spawn: parseSpawnTimeEnv(
        makeSourceRefEnv({
          channelId: generateChannelId(),
          hmacKeyHex: hexEncode(generateHmacKey()),
          hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
          definitionHash: approvedHash,
          closureRef: "host-closure-ref",
        }),
      ),
      substrateConfig: {},
      controlReader: reader,
      controlWriter: createMemoryNdjsonStream().writer,
      eventWriter: createMemoryFrameStream().writer,
      openClosure: () => Promise.resolve(hostClosure),
      childPid: 4242,
    });

    const firstBoot = bootWorkflowChild(async () => {
      factoryEntered.resolve(undefined);
      return buildBindings(baseDir);
    }, makeOpts(firstStream.reader));

    const secondStream = createMemoryNdjsonStream();
    const thirdStream = createMemoryNdjsonStream();
    try {
      await factoryEntered.promise;
      await expect(
        bootWorkflowChild(
          async () => buildBindings(baseDir),
          makeOpts(secondStream.reader),
        ),
      ).rejects.toThrow(/already running in this JavaScript realm/);

      // Direct `runWorkflowChild` calls share the same realm guard.
      const { definition } = await loadVerifiedWorkflowDefinitionFromClosure({
        closure: hostClosure,
        approvedHash,
      });
      await expect(
        runWorkflowChild({
          env: makeOpts(thirdStream.reader).spawn,
          definition,
          closure: hostClosure,
          controlReader: thirdStream.reader,
          controlWriter: createMemoryNdjsonStream().writer,
          eventWriter: createMemoryFrameStream().writer,
          bindings: buildBindings(baseDir),
        }),
      ).rejects.toThrow(/already running in this JavaScript realm/);
    } finally {
      firstStream.close();
      secondStream.close();
      thirdStream.close();
    }
    await expect(firstBoot).rejects.toThrow(
      /control channel ended before the supervisor's authority\.set frame/,
    );
  }, 30000);

  test("refuses a second child while a prior exited child still has an unsettled run", async () => {
    const { packageDir, approvedHash } = await materializeFixtureClosure(
      "srcref-unsettled-realm-",
      "srcref-unsettled-realm",
    );
    const hostClosure = await openNodeWorkflowClosure(packageDir);
    const baseDir = await makeTempDir("srcref-unsettled-realm-store-");
    const supervisorKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const firstStream = createMemoryNdjsonStream();
    const firstOut = createMemoryNdjsonStream();
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: firstStream.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });

    const stepEntered = Promise.withResolvers<undefined>();
    const finishStep = Promise.withResolvers<undefined>();
    const stepSettled = Promise.withResolvers<undefined>();
    const makeOpts = (
      reader: typeof firstStream.reader,
      writer = createMemoryNdjsonStream().writer,
    ) => ({
      spawn: parseSpawnTimeEnv(
        makeSourceRefEnv({
          channelId,
          hmacKeyHex: hexEncode(hmacKey),
          hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
          definitionHash: approvedHash,
          closureRef: packageDir,
        }),
      ),
      substrateConfig: {},
      controlReader: reader,
      controlWriter: writer,
      eventWriter: createMemoryFrameStream().writer,
      openClosure: () => Promise.resolve(hostClosure),
      childPid: 4242,
    });

    const firstBoot = bootWorkflowChild(
      async () => {
        const base = buildBindings(baseDir);
        return {
          ...base,
          invokeStep: async () => {
            stepEntered.resolve(undefined);
            await finishStep.promise;
            stepSettled.resolve(undefined);
            return { output: null };
          },
        };
      },
      makeOpts(firstStream.reader, firstOut.writer),
    );

    await waitForUpstreamPayload(firstOut, "ready");
    await supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-live",
        mailIdentity: { messageId: "msg-unsettled" },
        receivedAt: 1,
        payload: { kind: "text", text: "hold open" },
      },
    });
    await stepEntered.promise;

    // Shut down the first child while its triggered run is still executing.
    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test shutdown with live run" },
    });
    firstStream.close();
    await firstBoot;

    // A second child in the same realm is refused until the first child's
    // leftover run settles, and `whenRealmSettled` honors abort while waiting.
    const secondStream = createMemoryNdjsonStream();
    try {
      await expect(
        bootWorkflowChild(
          async () => buildBindings(baseDir),
          makeOpts(secondStream.reader),
        ),
      ).rejects.toThrow(/still has unsettled runs or deliveries/);

      const preAborted = new AbortController();
      preAborted.abort(new Error("already cancelled"));
      await expect(whenRealmSettled(preAborted.signal)).rejects.toThrow(
        "already cancelled",
      );

      const midWaitAbort = new AbortController();
      const waiting = whenRealmSettled(midWaitAbort.signal);
      midWaitAbort.abort("cancelled mid-wait");
      await expect(waiting).rejects.toThrow("cancelled mid-wait");
    } finally {
      secondStream.close();
      finishStep.resolve(undefined);
      await stepSettled.promise;
    }

    await whenRealmSettled();

    const retryStream = createMemoryNdjsonStream();
    const retrySender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: retryStream.writer,
    });
    await sendAuthoritySet(retrySender, { snapshot: AUTHORITY_SNAPSHOT });
    await retrySender.send({
      type: "shutdown",
      data: { reason: "retry clean" },
    });
    retryStream.close();
    await bootWorkflowChild(
      async () => buildBindings(baseDir),
      makeOpts(retryStream.reader),
    );
  }, 30000);

  // Called directly, as a host other than the boot may, the child stops what
  // it started itself when its startup frames cannot go out.
  test("a child whose ready frame cannot be sent stops its scheduler and closes its control reader", async () => {
    const { packageDir, approvedHash } = await materializeFixtureClosure(
      "srcref-ready-fails-",
      "srcref-ready-fails",
    );
    const baseDir = await makeTempDir("srcref-ready-fails-store-");
    const supervisorKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const supervisorToChild = createMemoryNdjsonStream();
    const env = parseSpawnTimeEnv(
      makeSourceRefEnv({
        channelId,
        hmacKeyHex: hexEncode(generateHmacKey()),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash: approvedHash,
        closureRef: packageDir,
      }),
    );
    const { definition } = await loadVerifiedWorkflowDefinitionFromClosure({
      closure: await openNodeWorkflowClosure(env.closureRef),
      approvedHash: env.definitionHash,
    });
    let schedulerStops = 0;
    const control = recordClosed(supervisorToChild.reader);

    try {
      const running = runChildAt({
        env,
        definition,
        controlReader: control.reader,
        controlWriter: {
          write: () => Promise.reject(new Error("the control channel broke")),
        },
        eventWriter: createMemoryFrameStream().writer,
        bindings: {
          ...buildBindings(baseDir),
          stopScheduler: async () => {
            schedulerStops += 1;
          },
        },
      });
      const supervisorSender = createControlChannelSender({
        privateKeySeed: supervisorKeyPair.privateKey,
        channelId,
        writer: supervisorToChild.writer,
      });
      await sendAuthoritySet(supervisorSender, {
        snapshot: AUTHORITY_SNAPSHOT,
      });

      await expect(running).rejects.toThrow("the control channel broke");
      expect(schedulerStops).toBe(1);
      // The stream is still open, so only the child's own close ends the read.
      expect(control.closed()).toBe(true);
    } finally {
      supervisorToChild.close();
    }
  }, 30000);

  // A host's close may wait on work the rest of the child's cleanup ends, so
  // the reader closes after it.
  test.each([
    [
      "stops",
      async (steps: string[]) => {
        steps.push("scheduler stopped");
      },
      ["scheduler stopped", "writes cancelled", "reader closed"],
    ],
    // A stop still running when the cleanup's own steps are done: the reader
    // closes only once it settles. The turn of the event loop stands for
    // that, not for a duration.
    [
      "settles after the rest of the cleanup",
      async (steps: string[]) => {
        steps.push("stop started");
        await new Promise<void>((resolve) => setImmediate(resolve));
        steps.push("scheduler stopped");
      },
      [
        "stop started",
        "writes cancelled",
        "scheduler stopped",
        "reader closed",
      ],
    ],
    // A stop that throws must not skip the cleanup steps after it.
    [
      "throws before it returns a promise",
      (): Promise<void> => {
        throw new Error("the scheduler's transport is closed");
      },
      ["writes cancelled", "reader closed"],
    ],
  ])(
    "a child whose first control frame is not authority.set closes its control reader last, when the scheduler stop %s",
    async (_case, stopScheduler, expected) => {
      const { packageDir, approvedHash } = await materializeFixtureClosure(
        "srcref-first-frame-",
        "srcref-first-frame",
      );
      const baseDir = await makeTempDir("srcref-first-frame-store-");
      const supervisorKeyPair = await generateKeyPair();
      const channelId = generateChannelId();
      const supervisorToChild = createMemoryNdjsonStream();
      const env = parseSpawnTimeEnv(
        makeSourceRefEnv({
          channelId,
          hmacKeyHex: hexEncode(generateHmacKey()),
          hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
          definitionHash: approvedHash,
          closureRef: packageDir,
        }),
      );
      const { definition } = await loadVerifiedWorkflowDefinitionFromClosure({
        closure: await openNodeWorkflowClosure(env.closureRef),
        approvedHash: env.definitionHash,
      });
      const steps: string[] = [];
      const control = recordClosed(supervisorToChild.reader, () => {
        steps.push("reader closed");
      });

      try {
        // Sent before the child starts, so nothing can fail between starting
        // it and awaiting it; the stream holds the frame for the reader.
        await createControlChannelSender({
          privateKeySeed: supervisorKeyPair.privateKey,
          channelId,
          writer: supervisorToChild.writer,
        }).send({ type: "shutdown", data: { reason: "test" } });

        await expect(
          runChildAt({
            env,
            definition,
            controlReader: control.reader,
            controlWriter: createMemoryNdjsonStream().writer,
            eventWriter: createMemoryFrameStream().writer,
            bindings: {
              ...buildBindings(baseDir),
              stopScheduler: () => stopScheduler(steps),
            },
            substrateWriteBridge: {
              handleMergeRequest: () => undefined,
              handleDeltaRequest: () => undefined,
              handleWriteResponse: () => undefined,
              cancelAll: () => {
                steps.push("writes cancelled");
              },
            },
          }),
        ).rejects.toThrow(
          "the first control frame must be authority.set, got shutdown",
        );
        expect(steps).toEqual(expected);
      } finally {
        supervisorToChild.close();
      }
    },
    30000,
  );

  test("a control read that rejects closes the reader only after the rest of the teardown", async () => {
    const { packageDir, approvedHash } = await materializeFixtureClosure(
      "srcref-read-rejects-",
      "srcref-read-rejects",
    );
    const baseDir = await makeTempDir("srcref-read-rejects-store-");
    const supervisorKeyPair = await generateKeyPair();
    const env = parseSpawnTimeEnv(
      makeSourceRefEnv({
        channelId: generateChannelId(),
        hmacKeyHex: hexEncode(generateHmacKey()),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash: approvedHash,
        closureRef: packageDir,
      }),
    );
    const { definition } = await loadVerifiedWorkflowDefinitionFromClosure({
      closure: await openNodeWorkflowClosure(env.closureRef),
      approvedHash: env.definitionHash,
    });
    const steps: string[] = [];
    // A host's close may wait on work the child's teardown ends, so it must
    // not run before the scheduler stop.
    const lines: AsyncIterableIterator<string> = {
      next: () => Promise.reject(new Error("the host's read failed")),
      return: () => {
        steps.push("reader closed");
        return Promise.resolve({ done: true, value: undefined });
      },
      [Symbol.asyncIterator]: () => lines,
    };

    await expect(
      runChildAt({
        env,
        definition,
        controlReader: { read: () => lines },
        controlWriter: createMemoryNdjsonStream().writer,
        eventWriter: createMemoryFrameStream().writer,
        bindings: {
          ...buildBindings(baseDir),
          stopScheduler: async () => {
            steps.push("scheduler stopped");
          },
        },
      }),
    ).rejects.toThrow("the host's read failed");

    expect(steps).toEqual(["scheduler stopped", "reader closed"]);
  }, 30000);

  test("a control read that fails after ready refuses later frames before the teardown", async () => {
    const { packageDir, approvedHash } = await materializeFixtureClosure(
      "srcref-loop-fails-",
      "srcref-loop-fails",
    );
    const baseDir = await makeTempDir("srcref-loop-fails-store-");
    const supervisorKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const supervisorToChild = createMemoryNdjsonStream();
    const env = parseSpawnTimeEnv(
      makeSourceRefEnv({
        channelId,
        hmacKeyHex: hexEncode(generateHmacKey()),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash: approvedHash,
        closureRef: packageDir,
      }),
    );
    const { definition } = await loadVerifiedWorkflowDefinitionFromClosure({
      closure: await openNodeWorkflowClosure(env.closureRef),
      approvedHash: env.definitionHash,
    });
    const steps: string[] = [];
    // The first read hands over `authority.set`; the control loop's read fails.
    const failsAfterFirstRead: NdjsonReader = {
      read() {
        const lines = supervisorToChild.reader.read();
        let reads = 0;
        const failing: AsyncIterableIterator<string> = {
          next: () =>
            reads++ === 0
              ? lines.next()
              : Promise.reject(new Error("the host's read failed")),
          return: async () => {
            await lines.return?.();
            return { done: true, value: undefined };
          },
          [Symbol.asyncIterator]: () => failing,
        };
        return failing;
      },
    };

    const upstreamSender: HeldControlChannelSender = {
      seq: 0,
      send: () => Promise.resolve(),
      sendNow: () => Promise.resolve(),
      open: () => undefined,
      fail: () => {
        steps.push("sender failed");
      },
    };

    try {
      await sendAuthoritySet(
        createControlChannelSender({
          privateKeySeed: supervisorKeyPair.privateKey,
          channelId,
          writer: supervisorToChild.writer,
        }),
        { snapshot: AUTHORITY_SNAPSHOT },
      );

      await expect(
        runChildAt({
          env,
          definition,
          controlReader: failsAfterFirstRead,
          controlWriter: createMemoryNdjsonStream().writer,
          eventWriter: createMemoryFrameStream().writer,
          bindings: {
            ...buildBindings(baseDir),
            stopScheduler: async () => {
              steps.push("scheduler stop started");
              await Promise.resolve();
              steps.push("scheduler stop finished");
            },
          },
          upstreamSender,
          parkReleases: createParkReleases(upstreamSender),
        }),
      ).rejects.toThrow("the host's read failed");

      // The scheduler starts stopping first so in-flight timer commits see the
      // stop, then the sender fails before async teardown finishes.
      expect(steps).toEqual([
        "scheduler stop started",
        "sender failed",
        "scheduler stop finished",
      ]);
    } finally {
      supervisorToChild.close();
    }
  }, 30000);

  test("a divergent closure hash fails closed before the factory runs and never emits ready", async () => {
    // Approve against fixture A's projection, then point the child at fixture
    // B, whose evaluated projection hashes differently. The process entry's
    // re-verify must refuse to run it.
    const approvedFixture = await materializeFixtureClosure(
      "srcref-divergent-approved-",
      "srcref-approved",
    );
    const divergentFixture = await materializeFixtureClosure(
      "srcref-divergent-actual-",
      "srcref-actual",
      "-divergent",
    );
    expect(divergentFixture.approvedHash).not.toBe(
      approvedFixture.approvedHash,
    );

    const supervisorKeyPair = await generateKeyPair();
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();
    let factoryCalls = 0;

    await expect(
      runWorkflowChildFromProcessEnv(
        () => {
          factoryCalls += 1;
          throw new Error("the factory must not run for a divergent closure");
        },
        {
          rawEnv: makeSourceRefEnv({
            channelId: generateChannelId(),
            hmacKeyHex: hexEncode(generateHmacKey()),
            hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
            definitionHash: approvedFixture.approvedHash,
            closureRef: divergentFixture.packageDir,
          }),
          controlReader: supervisorToChild.reader,
          controlWriter: childToSupervisor.writer,
          eventWriter: eventStream.writer,
        },
      ),
    ).rejects.toThrow(/does not match the approved hash/);

    // The barrier fires before the child announces readiness: its only
    // upstream frame reports why, so the run never proceeded.
    expect(factoryCalls).toBe(0);
    const reports = readPayloadsOfType(
      childToSupervisor.flushed(),
      "definition",
    );
    expect(childToSupervisor.flushed()).toHaveLength(1);
    expect(reports[0]?.data.result).toEqual({
      ok: false,
      error: expect.stringMatching(/does not match the approved hash/),
    });
    supervisorToChild.close();
  }, 30000);

  // Each module throws while loading; the child still reports why.
  test.each([
    {
      name: "a cause that points back to itself",
      moduleSource: `const e = new Error("fixture: self cause"); e.cause = e; throw e;\n`,
      error: /fixture: self cause$/,
    },
    {
      name: "a cause cycle through two errors",
      moduleSource: `const a = new Error("fixture: a"); const b = new Error("fixture: b"); a.cause = b; b.cause = a; throw a;\n`,
      error: /fixture: a: fixture: b$/,
    },
    {
      name: "a cause getter that makes a new error on every read",
      moduleSource: `class Endless extends Error { get cause() { return new Endless("fixture: endless"); } }\nthrow new Endless("fixture: endless");\n`,
      error: /fixture: endless: \(further causes omitted\)$/,
    },
    {
      name: "a thrown value with no string form",
      moduleSource: `throw Object.create(null);\n`,
      error: /\(unprintable error\)$/,
    },
  ])(
    "a closure that throws $name while loading reports the failure",
    async ({ moduleSource, error }) => {
      const packageDir = await writeFixtureClosure(
        "srcref-load-failure-",
        "srcref-load-failure",
        moduleSource,
      );
      const supervisorKeyPair = await generateKeyPair();
      const supervisorToChild = createMemoryNdjsonStream();
      const childToSupervisor = createMemoryNdjsonStream();
      const eventStream = createMemoryFrameStream();

      await expect(
        runWorkflowChildFromProcessEnv(
          () => {
            throw new Error("the factory must not run for a failed load");
          },
          {
            rawEnv: makeSourceRefEnv({
              channelId: generateChannelId(),
              hmacKeyHex: hexEncode(generateHmacKey()),
              hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
              definitionHash: "unused: the closure fails before the hash",
              closureRef: packageDir,
            }),
            controlReader: supervisorToChild.reader,
            controlWriter: childToSupervisor.writer,
            eventWriter: eventStream.writer,
          },
        ),
      ).rejects.toThrow(/failed to import interchange.workflow entry/);

      const reports = readPayloadsOfType(
        childToSupervisor.flushed(),
        "definition",
      );
      expect(reports).toHaveLength(1);
      expect(reports[0]?.data.result).toEqual({
        ok: false,
        error: expect.stringMatching(error),
      });
      supervisorToChild.close();
    },
    30000,
  );

  test("source-ref onTrigger bodies with no executor binding fail closed at startup", async () => {
    const baseDir = await makeTempDir("srcref-ontrigger-noexec-base-");
    // A closure whose onTrigger body the child extracts to a non-empty bodies
    // map. `buildBindings` wires no `runSuspendableChild` executor, so the
    // child cannot build the in-memory body resolver -- proving the source-ref
    // arm SELECTS the in-memory path (it detects bodies and requires the
    // executor) rather than silently falling back to a disk read.
    const { packageDir, approvedHash } = await materializeFixtureClosure(
      "srcref-ontrigger-noexec-pkg-",
      "srcref-ot-noexec",
      "",
      onTriggerFixtureModule("srcref-ot-noexec"),
    );

    const supervisorKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();

    const env = parseSpawnTimeEnv(
      makeSourceRefEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash: approvedHash,
        closureRef: packageDir,
      }),
    );
    const { definition } = await loadVerifiedWorkflowDefinitionFromClosure({
      closure: await openNodeWorkflowClosure(env.closureRef),
      approvedHash: env.definitionHash,
    });
    const bindings = buildBindings(baseDir);

    await expect(
      runChildAt({
        env,
        definition,
        controlReader: supervisorToChild.reader,
        controlWriter: childToSupervisor.writer,
        eventWriter: eventStream.writer,
        bindings,
      }),
    ).rejects.toThrow(
      /carries suspendable bodies .* but the host wired no runSuspendableChild/,
    );

    // The check fires at startup, before the child announces readiness.
    expect(childToSupervisor.flushed()).toHaveLength(0);
    supervisorToChild.close();
  }, 30000);

  test("a matching hash resumes an in-flight run from the evaluated live definition", async () => {
    const baseDir = await makeTempDir("srcref-resume-ok-base-");
    await seedNonTerminalRun(baseDir, "run-live");
    const { packageDir, approvedHash } = await materializeFixtureClosure(
      "srcref-resume-ok-pkg-",
      "srcref-resume",
    );

    const supervisorKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();

    const env = parseSpawnTimeEnv(
      makeSourceRefEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash: approvedHash,
        closureRef: packageDir,
      }),
    );
    const { definition } = await loadVerifiedWorkflowDefinitionFromClosure({
      closure: await openNodeWorkflowClosure(env.closureRef),
      approvedHash: env.definitionHash,
    });
    const bindings = buildBindings(baseDir);

    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });

    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });

    const runPromise = runChildAt({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });

    // The child announces its control loop is pumping with `ready`; the
    // shutdown below must not overtake that.
    await waitForUpstreamPayload(childToSupervisor, "ready");
    await waitForUpstreamPayload(childToSupervisor, "terminal.event");

    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    const result = await runPromise;
    expect(result.resumedRunIds).toEqual(["run-live"]);
  }, 30000);

  test("a top-level action resolves its declared credential through the run's wiring", async () => {
    const baseDir = await makeTempDir("srcref-action-cred-base-");
    const runId = `srcref-action-cred-run-${generateChannelId()}`;
    const markerDir = await makeTempDir("srcref-action-cred-marker-");
    const marker = path.join(markerDir, "marker");
    const consumer = actionConsumer("resolveToken");

    const { packageDir, approvedHash } =
      await writeCredentialedActionClosure(marker);

    const supervisorKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();
    const env = parseSpawnTimeEnv(
      makeSourceRefEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash: approvedHash,
        closureRef: packageDir,
      }),
    );
    const { definition } = await loadVerifiedWorkflowDefinitionFromClosure({
      closure: await openNodeWorkflowClosure(env.closureRef),
      approvedHash: env.definitionHash,
    });
    const bindings: RunWorkflowChildBindings = {
      ...buildBindings(baseDir, runId),
      actionCredentials: (wiring) =>
        createSidecarActionCredentialsFactory({
          materialCell: wiring.materialRef,
          resolveStepGrants: wiring.resolveStepGrants,
          providers: createCredentialProviderRegistry(
            builtinCredentialProviders(),
          ),
        }),
    };

    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });

    await sendAuthoritySet(
      supervisorSender,
      credentialedActionAuthority(consumer),
    );
    const runPromise = runChildAt({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });
    const recvIter = receiveControlChannel({
      publicKey: CHILD_KEY_PAIR.publicKey,
      channelId,
      reader: childToSupervisor.reader,
      onCrash: (reason) => {
        throw new Error(`unexpected control channel crash: ${reason}`);
      },
    });

    await supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId,
        mailIdentity: { messageId: "msg-1" },
        receivedAt: 1,
        payload: { content: "run the action", attachments: [] },
      },
    });
    for await (const payload of recvIter) {
      if (payload.type === "terminal.event" && payload.data.runId === runId) {
        break;
      }
    }

    expect(await fsp.readFile(marker, "utf8")).toBe("http");

    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    await runPromise;
  }, 30000);

  test("a top-level action composes mail through the child's compose bridge", async () => {
    const baseDir = await makeTempDir("srcref-action-mail-base-");
    const runId = `srcref-action-mail-run-${generateChannelId()}`;
    const markerDir = await makeTempDir("srcref-action-mail-marker-");
    const marker = path.join(markerDir, "marker");
    const { packageDir, approvedHash } = await writeMailActionClosure(marker);

    const supervisorKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();
    const env = parseSpawnTimeEnv(
      makeSourceRefEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash: approvedHash,
        closureRef: packageDir,
      }),
    );
    const { definition } = await loadVerifiedWorkflowDefinitionFromClosure({
      closure: await openNodeWorkflowClosure(env.closureRef),
      approvedHash: env.definitionHash,
    });
    const composed: string[] = [];
    const mailComposeBridge: ChildMailComposeBridge = {
      async compose(message) {
        composed.push(`${message.to}: ${message.content}`);
        return { messageId: "<top@example.com>", rawMessage: "dG9w" };
      },
      handleResult() {
        /* the fake answers compose directly */
      },
      cancelAll() {
        /* nothing pending */
      },
      pendingCount: 0,
    };

    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });

    await sendAuthoritySet(supervisorSender, mailActionAuthority());
    const runPromise = runChildAt({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings: buildBindings(baseDir, runId),
      mailComposeBridge,
    });
    const recvIter = receiveControlChannel({
      publicKey: CHILD_KEY_PAIR.publicKey,
      channelId,
      reader: childToSupervisor.reader,
      onCrash: (reason) => {
        throw new Error(`unexpected control channel crash: ${reason}`);
      },
    });

    await supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId,
        mailIdentity: { messageId: "msg-1" },
        receivedAt: 1,
        payload: { content: "run the action", attachments: [] },
      },
    });
    for await (const payload of recvIter) {
      if (payload.type === "terminal.event" && payload.data.runId === runId) {
        break;
      }
    }

    expect(composed).toEqual([
      "run_target@example.com: from a top-level action",
    ]);
    expect(await fsp.readFile(marker, "utf8")).toBe("dG9w");

    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    await runPromise;
  }, 30000);

  test("a resumed run's credentialed action uses the child's first authority.set", async () => {
    const baseDir = await makeTempDir("srcref-resume-authority-base-");
    const runId = `srcref-resume-authority-run-${generateChannelId()}`;
    await seedNonTerminalRun(baseDir, runId);
    const markerDir = await makeTempDir("srcref-resume-authority-marker-");
    const marker = path.join(markerDir, "marker");
    const consumer = actionConsumer("resolveToken");
    const { packageDir, approvedHash } =
      await writeCredentialedActionClosure(marker);

    const supervisorKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();
    const env = parseSpawnTimeEnv(
      makeSourceRefEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash: approvedHash,
        closureRef: packageDir,
      }),
    );
    const { definition } = await loadVerifiedWorkflowDefinitionFromClosure({
      closure: await openNodeWorkflowClosure(env.closureRef),
      approvedHash: env.definitionHash,
    });
    const bindings: RunWorkflowChildBindings = {
      ...buildBindings(baseDir, runId),
      actionCredentials: (wiring) =>
        createSidecarActionCredentialsFactory({
          materialCell: wiring.materialRef,
          resolveStepGrants: wiring.resolveStepGrants,
          providers: createCredentialProviderRegistry(
            builtinCredentialProviders(),
          ),
        }),
    };
    const control = signalFirstRead(supervisorToChild.reader);
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    const runPromise = runChildAt({
      env,
      definition,
      controlReader: control.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });

    // The child waits for its first frame before it resumes the in-flight
    // run, so nothing has gone upstream yet.
    await control.firstRead;
    expect(childToSupervisor.flushed()).toHaveLength(0);
    await sendAuthoritySet(
      supervisorSender,
      credentialedActionAuthority(consumer),
    );

    const recvIter = receiveControlChannel({
      publicKey: CHILD_KEY_PAIR.publicKey,
      channelId,
      reader: childToSupervisor.reader,
      onCrash: (reason) => {
        throw new Error(`unexpected control channel crash: ${reason}`);
      },
    });
    let terminalKind: string | undefined;
    for await (const payload of recvIter) {
      if (payload.type === "terminal.event" && payload.data.runId === runId) {
        terminalKind = payload.data.kind;
        break;
      }
    }
    expect(terminalKind).toBe("RunCompleted");
    expect(await fsp.readFile(marker, "utf8")).toBe("http");

    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    await runPromise;
  }, 30000);
});
