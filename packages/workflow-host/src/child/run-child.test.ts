import { afterAll, describe, test, expect } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { type } from "arktype";

import { generateKeyPair } from "@intx/crypto";
import { base64Encode, hexEncode, signalName } from "@intx/types";
import { computeWireDefinitionHash } from "@intx/types/wire-definition-hash";
import {
  computeLiveDefinitionHash,
  createInMemoryRepoStore,
  createTerminalChildHandle,
  unavailableActionCredentials,
} from "@intx/workflow";
import { beginDelivery, commitBuffered } from "@intx/workflow/runtime";
import { loadWorkflowDefinitionFromClosure } from "@intx/workflow-host";
import type { ApprovalSnapshot, KeyPair } from "@intx/types/runtime";
import type {
  AuthorizeFn,
  Principal,
  RepoId,
  RepoStore,
} from "@intx/hub-sessions";
import {
  createRepoStore,
  workflowRunKindHandler,
  WORKFLOW_RUN_GITIGNORE_PATH,
} from "@intx/hub-sessions";
import {
  assembleMessage,
  assembleSignedContent,
  type MessageHeaders,
} from "@intx/mime";

import { createWorkflowRunRepoStore } from "../adapters/repo-store";
import {
  createWorkflowStepInvoker,
  type StepEnvBase,
} from "../adapters/step-invoker";
import { createDefaultDirectorRegistry } from "@intx/agent";
import { noopAuditStore } from "@intx/agent/testing";
import type { Agent, SendResult } from "@intx/agent";
import type {
  BlobReader,
  ContextStore,
  InboundMessage,
  InferenceSource,
  Mail,
} from "@intx/types/runtime";

import {
  createMailboxWatchRegistry,
  parseSpawnTimeEnv,
  runWorkflowChild,
  runWorkflowChildFromProcessEnv,
  type ChildStepInvoker,
  type RunWorkflowChildBindings,
} from "./index";
import type { MailboxEvent } from "@intx/types/runtime";
import { createParkReleases } from "./park-releases";
import { emitParkNotify, emitTerminalEvent } from "./run-child";
import type {
  RunResult,
  StepInvokeRequest,
  WorkflowDefinition,
  WorkflowEvent,
  WorkflowPark,
} from "@intx/workflow";
import {
  createChangeNotifier,
  createMemoryFrameStream,
  createMemoryNdjsonStream,
  waitForUpstreamPayload,
  waitForUpstreamPayloads,
  type ChangeNotifier,
  sendAuthoritySet,
} from "@intx/workflow-host/testing";
import { holdControlChannelSender } from "../ipc/control-sender";
import {
  createControlChannelSender,
  generateChannelId,
  generateHmacKey,
  receiveControlChannel,
  receiveEventChannel,
  type ControlChannelSender,
  type ControlPayload,
} from "../ipc/index";

const tempDirs: string[] = [];

async function makeTempDir(prefix: string): Promise<string> {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

afterAll(async () => {
  for (const dir of tempDirs.splice(0)) {
    await fs.rm(dir, { recursive: true, force: true });
  }
});

const RunStartedOnDisk = type({
  type: "'RunStarted'",
  "consumedDeliveryKey?": "string",
  "consumedMessageId?": "string",
  "+": "ignore",
});

/** The `RunStarted` event the child committed for `runId`. */
async function readRunStarted(
  baseDir: string,
  runId: string,
): Promise<typeof RunStartedOnDisk.infer> {
  const dir = path.join(
    baseDir,
    "workflow-run",
    "deployment-x",
    "runs",
    runId,
    "events",
  );
  for (const name of await fs.readdir(dir)) {
    const raw: unknown = JSON.parse(
      await fs.readFile(path.join(dir, name), "utf8"),
    );
    const started = RunStartedOnDisk(raw);
    if (!(started instanceof type.errors)) return started;
  }
  throw new Error(`run ${runId} committed no RunStarted`);
}

// Build the minimal decoded `Mail` for a plain-text body: a single
// `text/plain` part whose decoded text is inlined (its `ref` is never read
// for text parts). This is the shape a `trigger.fire` / `signal.deliver`
// control-frame payload now carries.
function textMail(body: string): Mail {
  return {
    headers: {
      from: "user@integration",
      to: ["run@integration"],
      date: "",
      messageId: "<m@integration>",
    },
    rawHeaders: {},
    parts: [
      { contentType: "text/plain", ref: "mail-part:///r/m/0-text", text: body },
    ],
  };
}

// Read every file directly under a preserved prefix into the
// full-path-keyed map the merge callback expects.
async function readPrefixEntries(
  repoDir: string,
  prefix: string,
): Promise<Map<string, Uint8Array>> {
  const entries = new Map<string, Uint8Array>();
  const prefixDir = path.join(repoDir, prefix);
  let names: string[];
  try {
    names = await fs.readdir(prefixDir);
  } catch (cause) {
    // No prior entries under the prefix yet: the first append starts the
    // subtree.
    if (cause instanceof Error && "code" in cause && cause.code === "ENOENT") {
      return entries;
    }
    throw cause;
  }
  for (const name of names) {
    const full = path.join(prefixDir, name);
    if (!(await fs.stat(full)).isFile()) continue;
    entries.set(`${prefix}${name}`, await fs.readFile(full));
  }
  return entries;
}

function createStubRepoStore(baseDir: string): RepoStore {
  const stub: Partial<RepoStore> = {
    getRepoDir(repoId: RepoId): string {
      return path.join(baseDir, repoId.kind, repoId.id);
    },
    async writeTreePreservingPrefix(_principal, repoId, _ref, args) {
      // Persist the run event log the way the real substrate does so the
      // `createWorkflowRunRepoStore` adapter's disk read round-trips: run
      // the merge callback against the prior entries under the preserved
      // prefix, then replace that subtree with the merged result (files
      // outside the prefix are untouched). Discarding the write here would
      // make a completed run's `result.events` read back empty.
      const repoDir = path.join(baseDir, repoId.kind, repoId.id);
      const existing = await readPrefixEntries(repoDir, args.preservePrefix);
      const merged = await args.merge(existing);
      await fs.rm(path.join(repoDir, args.preservePrefix), {
        recursive: true,
        force: true,
      });
      for (const [relPath, content] of Object.entries(merged)) {
        const full = path.join(repoDir, relPath);
        await fs.mkdir(path.dirname(full), { recursive: true });
        await fs.writeFile(full, content);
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
            names = await fs.readdir(path.join(repoDir, relPath));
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
        readBlobByOid: (oid) => fs.readFile(path.join(repoDir, oid)),
      });
      for (const relPath of deletes) {
        await fs.rm(path.join(repoDir, relPath), {
          recursive: true,
          force: true,
        });
      }
      for (const [relPath, content] of Object.entries(puts)) {
        const full = path.join(repoDir, relPath);
        await fs.mkdir(path.dirname(full), { recursive: true });
        await fs.writeFile(full, content);
      }
      return { commitSha: "deadbeefcafef00d", newlyTerminalRuns: [] };
    },
    async openCommittedReads(_principal, repoId, _ref) {
      // The fake substrate persists commits to the working tree, so back
      // committed reads with those same files (oid = repo-relative path).
      // This test drives a single writer with no concurrent flush, so
      // there is no torn-read window to model -- the adapter's read just
      // needs a committed-tree view that round-trips what
      // writeTreePreservingPrefix persisted.
      const repoDir = path.join(baseDir, repoId.kind, repoId.id);
      return {
        async listDir(relPath: string) {
          let dirents;
          try {
            dirents = await fs.readdir(path.join(repoDir, relPath), {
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
          return fs.readFile(path.join(repoDir, oid));
        },
        async treeOid() {
          return null;
        },
      };
    },
  };
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub; missing methods surface as a precise failure via the proxy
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

/**
 * A minimal LIVE agent step: an agent carrying `inference` (the executable
 * shape the runtime runs and the projector canonicalizes to `modelSources`).
 * This is the shape `computeLiveDefinitionHash` projects and hashes; a bare
 * `{ kind: "step" }` carries no agent and does not project, so every step a
 * materialized closure holds is a full agent step.
 */
function agentStep(id: string): Record<string, unknown> {
  return {
    kind: "step",
    id,
    agent: {
      id: `agent-${id}`,
      systemPrompt: "fixture agent",
      capabilities: [],
      toolFactories: [],
      inference: { sources: [{ provider: "openai", model: "gpt-4o" }] },
    },
    input: { from: "trigger.payload" },
  };
}

/**
 * Materialize a source-ref workflow-definition closure on disk and return its
 * package dir plus the hub-approved wire hash the closure evaluates to
 * (project-then-hash via `computeLiveDefinitionHash`). Source-ref is the only
 * deploy lineage, so the child loads its definition by evaluating this closure
 * and re-verifying the recompute against `DEFINITION_HASH`; the caller threads
 * the returned dir into `CLOSURE_PACKAGE_DIR` and the hash into
 * `DEFINITION_HASH`.
 */
async function materializeClosure(
  prefix: string,
  definition: {
    id: string;
    triggers: unknown[];
    steps: Record<string, unknown>;
    stepOrder: string[];
  },
  loopsSource?: string,
): Promise<{
  packageDir: string;
  approvedHash: string;
  definition: WorkflowDefinition;
}> {
  const packageDir = await makeTempDir(prefix);
  await fs.writeFile(
    path.join(packageDir, "package.json"),
    JSON.stringify({
      name: "@fixture/run-child",
      version: "1.0.0",
      interchange: {
        workflow: "workflow.mjs",
        ...(loopsSource !== undefined ? { loops: "loops.mjs" } : {}),
      },
    }),
    "utf8",
  );
  await fs.writeFile(
    path.join(packageDir, "workflow.mjs"),
    `export const workflow = ${JSON.stringify(definition)};\n`,
    "utf8",
  );
  if (loopsSource !== undefined) {
    await fs.writeFile(path.join(packageDir, "loops.mjs"), loopsSource, "utf8");
  }
  const live = await loadWorkflowDefinitionFromClosure({ packageDir });
  const approvedHash = await computeLiveDefinitionHash(live);
  return { packageDir, approvedHash, definition: live };
}

/** The empty-steps definition the trigger/self-discovery tests deploy: a run
 * fires against it and reaches terminal with no steps to invoke. */
function emptyWorkflowDefinition(): {
  id: string;
  triggers: unknown[];
  steps: Record<string, unknown>;
  stepOrder: string[];
} {
  return { id: "test-workflow", triggers: [], steps: {}, stepOrder: [] };
}

async function seedRun(
  baseDir: string,
  workflowRunRepoId: RepoId,
  runId: string,
  events: { seq: number; type: string; [k: string]: unknown }[],
): Promise<void> {
  const dir = path.join(
    baseDir,
    workflowRunRepoId.kind,
    workflowRunRepoId.id,
    "runs",
    runId,
    "events",
  );
  await fs.mkdir(dir, { recursive: true });
  for (const event of events) {
    await fs.writeFile(
      path.join(dir, `${String(event.seq)}.json`),
      JSON.stringify(event),
    );
  }
}

/**
 * Seed a legacy claim-check processing entry into the workflow-run repo's
 * working tree so the child's `trigger.fire` handler can recover the
 * inbound message bytes by its identity. A legacy entry carries no
 * delivery key, so its identity is the bare messageId. Mirrors the
 * production substrate's working-tree materialization: the supervisor's
 * `dequeueToProcessing` commit lands the entry at
 * `addresses/<urlEncoded(address)>/processing/<receivedAt>-<identity>.json`,
 * which `readProcessingEntry` reads with a flat fs read.
 */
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
  await fs.mkdir(dir, { recursive: true });
  const rawMessage = assembleConversationMessage(opts.address, opts.text);
  const envelope = {
    messageId: opts.messageId,
    receivedAt: opts.receivedAt,
    address: opts.address,
    rawMessage: base64Encode(rawMessage),
  };
  await fs.writeFile(
    path.join(dir, `${String(opts.receivedAt)}-${opts.messageId}.json`),
    JSON.stringify(envelope),
  );
}

/**
 * Assemble a signed conversation MIME message carrying `text`, matching
 * the on-wire shape the hub's `routeMail` path delivers. The signature
 * bytes are a placeholder: the child's input extraction reads the
 * conversation text at part `1.1` and never verifies the signature.
 */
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

// The grants snapshot these tests give every child in its `authority.set`.
const AUTHORITY_SNAPSHOT = {
  steps: [
    {
      stepId: "step-1",
      grants: [],
      contentHash: "deadbeef",
    },
  ],
};

function buildBindings(opts: {
  baseDir: string;
  childKeyPair?: { privateKey: Uint8Array; publicKey: Uint8Array };
  /** The one run the child may discover in flight. */
  topLevelRunId?: string;
}): RunWorkflowChildBindings {
  const substrate = createStubRepoStore(opts.baseDir);
  const principal: Principal = { kind: "supervisor" };
  const childKeyPair = opts.childKeyPair;
  return {
    substrate,
    workflowRunRepoId: { kind: "workflow-run", id: "deployment-x" },
    workflowRunRef: "refs/heads/main",
    principal,
    topLevelRunId: opts.topLevelRunId ?? "run-1",
    invokeStep: async () => ({ output: null }),
    actionCredentials: () => unavailableActionCredentials,
    spawnChild: async () => createTerminalChildHandle("completed"),
    scheduler: {
      scheduleIn: () => () => undefined,
    },
    earliestQueuedTimer: () => undefined,
    stopScheduler: async () => undefined,
    evaluateGrants: async () => ({
      effect: "allow" as const,
      matchingGrants: [],
      resolvedBy: null,
    }),
    ...(childKeyPair !== undefined
      ? { ipcChildKeyPairFactory: () => Promise.resolve(childKeyPair) }
      : {}),
  };
}

function makeSpawnEnv(opts: {
  channelId: string;
  hmacKeyHex: string;
  hostPubKeyHex: string;
  definitionHash?: string;
  closurePackageDir?: string;
}): Record<string, string> {
  return {
    IPC_CHANNEL_ID: opts.channelId,
    IPC_HMAC_KEY: opts.hmacKeyHex,
    HOST_PUBKEY: opts.hostPubKeyHex,
    DEPLOYMENT_ID: "deployment-x",
    DEFINITION_HASH: opts.definitionHash ?? "definition-hash-abc",
    MAILBOX_ADDRESS: "deployment-x@example.com",
    // Source-ref is the only deploy lineage: the child evaluates the pinned
    // closure at this dir. The parse-only contract tests pass a placeholder
    // (they never load it); the run tests pass a materialized closure dir.
    CLOSURE_PACKAGE_DIR: opts.closurePackageDir ?? "/fake/closure/package",
  };
}

describe("parseSpawnTimeEnv", () => {
  test("validates the required spawn-time env keys", () => {
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const keypair = {
      privateKey: new Uint8Array(32),
      publicKey: new Uint8Array(32),
    };
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(keypair.publicKey),
      }),
    );
    expect(env.channelId).toBe(channelId);
    expect(env.hmacKey).toEqual(hmacKey);
    expect(env.hostPublicKey).toEqual(keypair.publicKey);
    expect(env.anchorRunId).toBe("deployment-x");
    expect(env.definitionHash).toBe("definition-hash-abc");
    expect(env.mailboxAddress).toBe("deployment-x@example.com");
  });

  test("rejects env missing a required key", () => {
    expect(() =>
      parseSpawnTimeEnv({
        IPC_CHANNEL_ID: generateChannelId(),
        IPC_HMAC_KEY: hexEncode(generateHmacKey()),
        HOST_PUBKEY: hexEncode(new Uint8Array(32)),
        DEPLOYMENT_ID: "d",
        DEFINITION_HASH: "h",
      }),
    ).toThrow(/MAILBOX_ADDRESS/);
  });

  test("rejects an off-size HMAC key", () => {
    expect(() =>
      parseSpawnTimeEnv(
        makeSpawnEnv({
          channelId: generateChannelId(),
          hmacKeyHex: "deadbeef",
          hostPubKeyHex: hexEncode(new Uint8Array(32)),
        }),
      ),
    ).toThrow(/HMAC_KEY|decode to/);
  });

  test("rejects an off-size HOST_PUBKEY", () => {
    expect(() =>
      parseSpawnTimeEnv(
        makeSpawnEnv({
          channelId: generateChannelId(),
          hmacKeyHex: hexEncode(generateHmacKey()),
          hostPubKeyHex: "deadbeef",
        }),
      ),
    ).toThrow(/HOST_PUBKEY|decode to/);
  });

  test("rejects an off-size channelId", () => {
    expect(() =>
      parseSpawnTimeEnv(
        makeSpawnEnv({
          channelId: "short",
          hmacKeyHex: hexEncode(generateHmacKey()),
          hostPubKeyHex: hexEncode(new Uint8Array(32)),
        }),
      ),
    ).toThrow(/IPC_CHANNEL_ID/);
  });
});

describe("runWorkflowChild", () => {
  test("emits ready, processes a trigger.fire frame, answers it once the run started, and shuts down", async () => {
    const baseDir = await makeTempDir("child-trigger-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());
    // Seed the claim-check processing entry the child reads to recover
    // the inbound message bytes for the `trigger.fire` below. The
    // supervisor's dispatch loop creates this entry via
    // `dequeueToProcessing` before forwarding the trigger.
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

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();

    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );

    const bindings = buildBindings({
      baseDir,
      childKeyPair,
    });

    // Drive the supervisor side: sign trigger.fire then shutdown.
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });

    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });

    // Wait for the child's own `ready` frame. The upstream sender's seq
    // starts at 1 so the supervisor's receiver iterator can decode it
    // without rejecting a seq gap.
    await waitForUpstreamPayload(childToSupervisor, "ready");

    await supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-1",
        mailIdentity: { messageId: "msg-1" },
        receivedAt: 1,
        requestId: "input-1",
        payload: textMail("hello from the inbox"),
      },
    });
    const taken = await waitForUpstreamPayload(
      childToSupervisor,
      "input.taken",
    );
    expect(taken.data).toEqual({ requestId: "input-1", committed: true });
    const events = await fs.readdir(
      path.join(
        baseDir,
        "workflow-run",
        "deployment-x",
        "runs",
        "run-1",
        "events",
      ),
    );
    expect(events.length).toBeGreaterThan(0);
    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();

    const result = await runPromise;
    expect(result.triggeredRunIds).toEqual(["run-1"]);
    expect(result.finalCredentialsSnapshot).not.toBeNull();
    expect(result.finalCredentialsSnapshot?.steps).toHaveLength(1);
  });

  test("a step in a top-level loop body gets its place", async () => {
    const baseDir = await makeTempDir("child-loop-place-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure(
      "child-loop-place-def-",
      {
        id: "loop-place",
        triggers: [],
        steps: {
          rework: {
            kind: "loop",
            id: "rework",
            body: {
              id: "loop-place-body",
              triggers: [],
              steps: { inLoop: agentStep("inLoop") },
              stepOrder: ["inLoop"],
            },
            while: "stop",
            carry: "keep",
            maxIterations: 1,
            onExhausted: "done",
            drainBehavior: "cancel",
          },
          done: {
            kind: "escalation",
            id: "done",
            to: "operator",
            after: ["rework"],
          },
        },
        stepOrder: ["rework", "done"],
      },
      [
        "export const stop = () => false;",
        "export const keep = (_output, input) => input;",
        "",
      ].join("\n"),
    );
    await seedProcessingEntry(
      baseDir,
      { kind: "workflow-run", id: "deployment-x" },
      {
        address: "deployment-x@example.com",
        messageId: "msg-loop",
        receivedAt: 1,
        text: "run the loop",
      },
    );
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    const { promise: invoked, resolve: onInvoke } =
      Promise.withResolvers<StepInvokeRequest>();
    const bindings: RunWorkflowChildBindings = {
      ...buildBindings({ baseDir, childKeyPair }),
      invokeStep: async (req) => {
        onInvoke(req);
        return { output: null };
      },
      // Required once a deployment carries a loop body. The loop host runs
      // the iteration itself, so no onTrigger body reaches this executor.
      runSuspendableChild: () =>
        Promise.reject(new Error("this deployment has no onTrigger body")),
    };
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });

    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: createMemoryFrameStream().writer,
      bindings,
    });
    await waitForUpstreamPayload(childToSupervisor, "ready");
    await supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-loop",
        mailIdentity: { messageId: "msg-loop" },
        receivedAt: 1,
        requestId: "input-loop",
        payload: textMail("run the loop"),
      },
    });
    const req = await invoked;
    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    await runPromise;

    expect(req.authzContext.stepId).toBe("inLoop");
    expect(req.place).toEqual({ stepPath: ["rework", "inLoop"] });
  });

  test("a later quiet check supersedes one still waiting, which is not answered", async () => {
    const baseDir = await makeTempDir("child-quiet-superseded-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });
    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: createMemoryFrameStream().writer,
      bindings: buildBindings({ baseDir, childKeyPair }),
    });
    await waitForUpstreamPayload(childToSupervisor, "ready");

    // Input on its way to a run keeps the child from being quiet.
    const delivered = beginDelivery();
    try {
      for (const requestId of ["quiet-abandoned", "quiet-current"]) {
        await supervisorSender.send({
          type: "quiet.request",
          data: { requestId, runId: "run-1", wait: true },
        });
      }
      // The child takes frames in order, so both checks wait once this
      // answers.
      await supervisorSender.send({
        type: "parked-correlations.request",
        data: { requestId: "parked-1" },
      });
      await waitForUpstreamPayload(
        childToSupervisor,
        "parked-correlations.response",
      );
    } finally {
      delivered();
    }
    await waitForUpstreamPayload(childToSupervisor, "quiet.response");
    await supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "quiet-after", runId: "run-1", wait: false },
    });
    const answers = await waitForUpstreamPayloads(
      childToSupervisor,
      "quiet.response",
      2,
    );
    expect(answers.map((answer) => answer.data.requestId)).toEqual([
      "quiet-current",
      "quiet-after",
    ]);

    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    await runPromise;
  });

  test.each([true, false])(
    "a quiet check a run ends during answers it as ended (wait: %p)",
    async (wait) => {
      const baseDir = await makeTempDir("child-quiet-ends-");
      const supervisorKeyPair = await generateKeyPair();
      const childKeyPair = await generateKeyPair();
      const channelId = generateChannelId();
      const hmacKey = generateHmacKey();
      const {
        packageDir: closurePackageDir,
        approvedHash: definitionHash,
        definition,
      } = await materializeClosure("child-def-", emptyWorkflowDefinition());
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
      const supervisorToChild = createMemoryNdjsonStream();
      const childToSupervisor = createMemoryNdjsonStream();
      const env = parseSpawnTimeEnv(
        makeSpawnEnv({
          channelId,
          hmacKeyHex: hexEncode(hmacKey),
          hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
          definitionHash,
          closurePackageDir,
        }),
      );
      const supervisorSender = createControlChannelSender({
        privateKeySeed: supervisorKeyPair.privateKey,
        channelId,
        writer: supervisorToChild.writer,
      });
      await sendAuthoritySet(supervisorSender, {
        snapshot: AUTHORITY_SNAPSHOT,
      });
      const runPromise = runWorkflowChild({
        env,
        definition,
        controlReader: supervisorToChild.reader,
        controlWriter: childToSupervisor.writer,
        eventWriter: createMemoryFrameStream().writer,
        bindings: buildBindings({ baseDir, childKeyPair }),
      });
      await waitForUpstreamPayload(childToSupervisor, "ready");

      // The check starts before the run exists and waits past its end.
      const delivered = beginDelivery();
      try {
        await supervisorSender.send({
          type: "quiet.request",
          data: { requestId: "quiet-1", runId: "run-1", wait },
        });
        await supervisorSender.send({
          type: "trigger.fire",
          data: {
            runId: "run-1",
            mailIdentity: { messageId: "msg-1" },
            receivedAt: 1,
            payload: textMail("hello from the inbox"),
          },
        });
        await waitForUpstreamPayload(childToSupervisor, "terminal.event");
      } finally {
        delivered();
      }
      expect(
        (await waitForUpstreamPayload(childToSupervisor, "quiet.response"))
          .data,
      ).toEqual({ requestId: "quiet-1", ended: true });

      await supervisorSender.send({
        type: "shutdown",
        data: { reason: "test done" },
      });
      supervisorToChild.close();
      await runPromise;
    },
  );

  test("answers a quiet check and a probe with the earliest queued timer, and one for an ended run as ended", async () => {
    const baseDir = await makeTempDir("child-quiet-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());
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
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    const wakeAt = "2026-10-02T00:00:00.000Z";
    const bindings: RunWorkflowChildBindings = {
      ...buildBindings({ baseDir, childKeyPair }),
      earliestQueuedTimer: () => new Date(wakeAt),
      stopScheduler: async () => undefined,
    };
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });
    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });
    await waitForUpstreamPayload(childToSupervisor, "ready");

    await supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "quiet-1", runId: "run-1", wait: false },
    });
    expect(
      (await waitForUpstreamPayload(childToSupervisor, "quiet.response")).data,
    ).toEqual({
      requestId: "quiet-1",
      quiet: true,
      quietForMs: expect.any(Number),
      wakeAt,
    });
    await supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "probe-1", runId: "run-1", wait: false, probe: true },
    });
    expect(
      (await waitForUpstreamPayloads(childToSupervisor, "quiet.response", 2))[1]
        ?.data,
    ).toEqual({
      requestId: "probe-1",
      quiet: true,
      quietForMs: expect.any(Number),
      wakeAt,
    });

    await supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-1",
        mailIdentity: { messageId: "msg-1" },
        receivedAt: 1,
        payload: textMail("hello from the inbox"),
      },
    });
    await waitForUpstreamPayload(childToSupervisor, "terminal.event");
    await supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "quiet-2", runId: "run-1", wait: true },
    });
    const answers = await waitForUpstreamPayloads(
      childToSupervisor,
      "quiet.response",
      3,
    );
    // An ended run decides nothing about quiet, so it reports no timer.
    expect(answers[2]?.data).toEqual({ requestId: "quiet-2", ended: true });

    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    await runPromise;
  });

  test("stops the host scheduler once the control loop ends, so its timers do not keep the process open", async () => {
    const baseDir = await makeTempDir("child-stop-scheduler-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    let schedulerStops = 0;
    const bindings: RunWorkflowChildBindings = {
      ...buildBindings({ baseDir, childKeyPair }),
      stopScheduler: async () => {
        schedulerStops += 1;
      },
    };
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });
    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });
    await waitForUpstreamPayload(childToSupervisor, "ready");
    expect(schedulerStops).toBe(0);

    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    await runPromise;
    expect(schedulerStops).toBeGreaterThan(0);
  });

  test("a shutdown stops the host scheduler before it cancels the writes, so a timer's commit it cancels is no failure", async () => {
    const baseDir = await makeTempDir("child-shutdown-order-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    const order: string[] = [];
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });
    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings: {
        ...buildBindings({ baseDir, childKeyPair }),
        stopScheduler: async () => {
          order.push("stop scheduler");
        },
      },
      substrateWriteBridge: {
        handleMergeRequest: () => undefined,
        handleDeltaRequest: () => undefined,
        handleWriteResponse: () => undefined,
        cancelAll: () => {
          order.push("cancel writes");
        },
      },
    });
    await waitForUpstreamPayload(childToSupervisor, "ready");

    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    await runPromise;
    expect(order[0]).toBe("stop scheduler");
    expect(order).toContain("cancel writes");
  });

  test("a control channel that closes with no shutdown frame still stops the host scheduler", async () => {
    const baseDir = await makeTempDir("child-stop-scheduler-eof-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    let schedulerStops = 0;
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });
    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: createMemoryFrameStream().writer,
      bindings: {
        ...buildBindings({ baseDir, childKeyPair }),
        stopScheduler: async () => {
          schedulerStops += 1;
        },
      },
    });
    await waitForUpstreamPayload(childToSupervisor, "ready");
    supervisorToChild.close();
    await runPromise;
    expect(schedulerStops).toBeGreaterThan(0);
  });

  test("answers a quiet check as not quiet while a step is in flight", async () => {
    const baseDir = await makeTempDir("child-quiet-step-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-quiet-step-def-", {
      id: "test-workflow",
      triggers: [],
      steps: { "step-1": agentStep("step-1") },
      stepOrder: ["step-1"],
    });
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
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    const stepStarted = Promise.withResolvers<undefined>();
    const finishStep = Promise.withResolvers<undefined>();
    const bindings: RunWorkflowChildBindings = {
      ...buildBindings({ baseDir, childKeyPair }),
      invokeStep: async () => {
        stepStarted.resolve(undefined);
        await finishStep.promise;
        return { output: null };
      },
    };
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });
    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: createMemoryFrameStream().writer,
      bindings,
    });
    await waitForUpstreamPayload(childToSupervisor, "ready");

    await supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-1",
        mailIdentity: { messageId: "msg-1" },
        receivedAt: 1,
        payload: textMail("hello from the inbox"),
      },
    });
    await stepStarted.promise;
    await supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "quiet-1", runId: "run-1", wait: false },
    });
    expect(
      (await waitForUpstreamPayload(childToSupervisor, "quiet.response")).data,
    ).toEqual({ requestId: "quiet-1", quiet: false });

    finishStep.resolve(undefined);
    await waitForUpstreamPayload(childToSupervisor, "terminal.event");
    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    await runPromise;
  });

  test("a quiet check that does not wait looks once more when something starts while it reads the run's history, and answers not quiet if it starts again", async () => {
    const baseDir = await makeTempDir("child-quiet-read-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    const base = buildBindings({ baseDir, childKeyPair });
    // The check reads the run's log before it decides and again after each
    // look, so the second read is the first look's and the third the second's.
    let reads = 0;
    let onRead: ((read: number) => void) | null = null;
    const bindings: RunWorkflowChildBindings = {
      ...base,
      substrate: {
        ...base.substrate,
        openCommittedReads: async (...args) => {
          reads += 1;
          onRead?.(reads);
          return base.substrate.openCommittedReads(...args);
        },
      },
    };
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });
    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: createMemoryFrameStream().writer,
      bindings,
    });
    await waitForUpstreamPayload(childToSupervisor, "ready");

    // Activity that starts and ends during a read, as a step a timer began
    // can; nothing is working by the time the answer goes out.
    reads = 0;
    onRead = (read) => {
      if (read >= 2) beginDelivery()();
    };
    await supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "quiet-1", runId: "run-1", wait: false },
    });
    expect(
      (
        await waitForUpstreamPayloads(childToSupervisor, "quiet.response", 1)
      ).at(-1)?.data,
    ).toEqual({ requestId: "quiet-1", quiet: false });

    // During the first look only: the second look is still.
    reads = 0;
    onRead = (read) => {
      if (read === 2) beginDelivery()();
    };
    await supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "quiet-2", runId: "run-1", wait: false },
    });
    expect(
      (
        await waitForUpstreamPayloads(childToSupervisor, "quiet.response", 2)
      ).at(-1)?.data,
    ).toEqual({
      requestId: "quiet-2",
      quiet: true,
      quietForMs: expect.any(Number),
    });
    onRead = null;

    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    await runPromise;
  });

  test("a quiet check that does not wait looks once more after its own flush, and answers not quiet if that look finds more", async () => {
    const baseDir = await makeTempDir("child-quiet-flush-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });
    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: createMemoryFrameStream().writer,
      bindings: buildBindings({ baseDir, childKeyPair }),
    });
    await waitForUpstreamPayload(childToSupervisor, "ready");

    // Every flush is delivered to a waiting run, as a write to a log a run
    // watches is. Flushing `run-chained-from` also leaves another event
    // buffered, as work the delivery set off would.
    const inner = createInMemoryRepoStore();
    const buffer = (runId: string) =>
      commitBuffered({ repoStore }, runId, {
        kind: "RunStarted",
        seq: 1,
        at: "2026-01-01T00:00:00.000Z",
        runId,
        definitionHash: "definition-hash-abc",
        trigger: { type: "manual", payload: null },
      });
    const repoStore: typeof inner = {
      read: (id) => inner.read(id),
      append: (id, event) => inner.append(id, event),
      appendBatch: async (id, events) => {
        beginDelivery()();
        await inner.appendBatch(id, events);
        if (id === "run-chained-from") await buffer("run-chained-to");
      },
      subscribe: (id, opts) => inner.subscribe(id, opts),
    };
    const answerTo = async (requestId: string) =>
      (
        await waitForUpstreamPayloads(
          childToSupervisor,
          "quiet.response",
          requestId === "quiet-1" ? 1 : 2,
        )
      ).at(-1)?.data;

    // The second look finds the event the first flush left behind.
    await buffer("run-chained-from");
    await supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "quiet-1", runId: "run-1", wait: false },
    });
    expect(await answerTo("quiet-1")).toEqual({
      requestId: "quiet-1",
      quiet: false,
    });

    // Only the check's own flush moved, so the second look is still.
    await buffer("run-buffered");
    await supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "quiet-2", runId: "run-1", wait: false },
    });
    expect(await answerTo("quiet-2")).toEqual({
      requestId: "quiet-2",
      quiet: true,
      quietForMs: expect.any(Number),
    });

    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    await runPromise;
  });

  test("answers a quiet check it cannot carry out with the error, as not quiet", async () => {
    const baseDir = await makeTempDir("child-quiet-error-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    const base = buildBindings({ baseDir, childKeyPair });
    let failReads = false;
    const bindings: RunWorkflowChildBindings = {
      ...base,
      substrate: {
        ...base.substrate,
        openCommittedReads: (...args) =>
          failReads
            ? Promise.reject(new Error("the run log could not be read"))
            : base.substrate.openCommittedReads(...args),
      },
    };
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });
    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: createMemoryFrameStream().writer,
      bindings,
    });
    await waitForUpstreamPayload(childToSupervisor, "ready");

    failReads = true;
    await supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "quiet-1", runId: "run-1", wait: false },
    });
    expect(
      (await waitForUpstreamPayload(childToSupervisor, "quiet.response")).data,
    ).toEqual({
      requestId: "quiet-1",
      quiet: false,
      error: "the run log could not be read",
    });
    failReads = false;

    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    await runPromise;
  });

  test("answers input.taken for a committed signal, a duplicate trigger and a signal for no run", async () => {
    const baseDir = await makeTempDir("child-input-taken-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-input-taken-def-", {
      id: "test-workflow",
      triggers: [],
      steps: { "step-1": agentStep("step-1") },
      stepOrder: ["step-1"],
    });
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
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    // The step holds the run in flight until the test lets it finish.
    const stepStarted = Promise.withResolvers<undefined>();
    const finishStep = Promise.withResolvers<undefined>();
    const bindings: RunWorkflowChildBindings = {
      ...buildBindings({ baseDir, childKeyPair }),
      invokeStep: async () => {
        stepStarted.resolve(undefined);
        await finishStep.promise;
        return { output: null };
      },
    };
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });
    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });
    await waitForUpstreamPayload(childToSupervisor, "ready");
    const taken = async (requestId: string) =>
      (
        await waitForUpstreamPayload(
          childToSupervisor,
          "input.taken",
          (payload) => payload.data.requestId === requestId,
        )
      ).data.committed;
    const trigger = {
      type: "trigger.fire",
      data: {
        runId: "run-1",
        mailIdentity: { messageId: "msg-1" },
        receivedAt: 1,
        payload: textMail("hello from the inbox"),
      },
    } as const;
    const signal = (runId: string, requestId: string) => ({
      type: "signal.deliver" as const,
      data: {
        runId,
        signalName: "gate",
        signalId: `sig-${requestId}`,
        payload: { approved: true },
        requestId,
      },
    });

    await supervisorSender.send({
      ...trigger,
      data: { ...trigger.data, requestId: "first" },
    });
    expect(await taken("first")).toBe(true);
    await stepStarted.promise;
    await supervisorSender.send({
      ...trigger,
      data: { ...trigger.data, requestId: "duplicate" },
    });
    expect(await taken("duplicate")).toBe(false);
    await supervisorSender.send(signal("run-1", "signal"));
    expect(await taken("signal")).toBe(true);
    await supervisorSender.send(signal("run-ghost", "no-run"));
    expect(await taken("no-run")).toBe(false);

    finishStep.resolve(undefined);
    await waitForUpstreamPayload(childToSupervisor, "terminal.event");
    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    await runPromise;
  });

  test("routes a mailbox.notify to the watch registry as an exists event", async () => {
    const baseDir = await makeTempDir("child-mailbox-notify-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();

    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    const bindings = buildBindings({ baseDir, childKeyPair });
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });

    // The watch callback is the delivery signal: `fire` schedules it on a
    // microtask, so the test reports the arrival from the callback rather
    // than waiting for the microtask to have run.
    const registry = createMailboxWatchRegistry();
    const received: MailboxEvent[] = [];
    const delivered = createChangeNotifier();
    registry.watch("INBOX", (event) => {
      received.push(event);
      delivered.notify();
    });

    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
      mailboxWatchRegistry: registry,
    });

    await waitForUpstreamPayload(childToSupervisor, "ready");

    await supervisorSender.send({
      type: "mailbox.notify",
      data: {
        runId: "run-1",
        mailbox: "INBOX",
        uid: 7,
        headers: {
          from: "user@integration",
          to: ["run@integration"],
          date: "",
          messageId: "<m7@integration>",
        },
      },
    });
    await delivered.until(() => received.length >= 1);
    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();

    await runPromise;
    expect(received).toEqual([
      {
        type: "exists",
        uid: 7,
        headers: {
          from: "user@integration",
          to: ["run@integration"],
          date: "",
          messageId: "<m7@integration>",
        },
      },
    ]);
  });

  test("drops a signal.deliver for a run this child is not driving, and still answers it", async () => {
    const baseDir = await makeTempDir("child-signal-drop-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();

    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    // Every prefix the child asked the substrate to commit, recorded at the
    // call rather than after it. The non-dropped `signal.deliver` path fires
    // the deliver off the control loop, so its commit COMPLETES at an
    // unbounded later point -- but `SignalChannel.deliver` reaches
    // `writeTreePreservingPrefix` with no await before it, so the call itself
    // lands inside the frame's own dispatch. Recording the call therefore
    // makes "the commit never started" observable by the time the child has
    // processed the following `shutdown`.
    const writtenPrefixes: string[] = [];
    const base = buildBindings({ baseDir, childKeyPair });
    const bindings: RunWorkflowChildBindings = {
      ...base,
      substrate: new Proxy(base.substrate, {
        get(target, prop, receiver) {
          if (prop !== "writeTreePreservingPrefix") {
            return Reflect.get(target, prop, receiver);
          }
          return (
            ...args: Parameters<RepoStore["writeTreePreservingPrefix"]>
          ) => {
            writtenPrefixes.push(args[3].preservePrefix);
            return target.writeTreePreservingPrefix(...args);
          };
        },
      }),
    };
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });

    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });

    await waitForUpstreamPayload(childToSupervisor, "ready");

    // No trigger.fire was sent, so "ghost-run" is not in `runsInFlight`.
    await supervisorSender.send({
      type: "signal.deliver",
      data: {
        runId: "ghost-run",
        signalName: "go",
        signalId: "sig-1",
        payload: { x: 1 },
        requestId: "signal-1",
      },
    });
    // A standby attempt waits for the reply, so a dropped delivery answers too,
    // as not committed.
    const delivered = await waitForUpstreamPayload(
      childToSupervisor,
      "input.taken",
    );
    expect(delivered.data).toEqual({ requestId: "signal-1", committed: false });
    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();

    const result = await runPromise;
    expect(result.triggeredRunIds).toEqual([]);

    // The guard dropped the delivery: the child never asked the substrate to
    // commit under the unknown run's prefix.
    expect(writtenPrefixes).not.toContain("runs/ghost-run/events/");

    // ... and no events subtree exists on disk for it.
    const ghostEventsDir = path.join(
      baseDir,
      "workflow-run",
      "deployment-x",
      "runs",
      "ghost-run",
      "events",
    );
    const ghostExists = await fs
      .access(ghostEventsDir)
      .then(() => true)
      .catch(() => false);
    expect(ghostExists).toBe(false);
  });

  test("cold path fires cleanupRunStorage once per run at run granularity, never before terminal", async () => {
    const baseDir = await makeTempDir("child-cold-cleanup-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());
    for (const messageId of ["msg-1", "msg-2"]) {
      await seedProcessingEntry(
        baseDir,
        { kind: "workflow-run", id: "deployment-x" },
        {
          address: "deployment-x@example.com",
          messageId,
          receivedAt: 1,
          text: `body ${messageId}`,
        },
      );
    }

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();

    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );

    // Record every runId the run-loop asks to reclaim, in order. A run's
    // entry must appear only after that run reaches its terminal status,
    // and exactly once -- proving run (not step) granularity and that no
    // in-flight run's subtree is touched. The callback reports each
    // reclamation so the test waits on the reclamation itself.
    const cleaned: string[] = [];
    const reclaimed = createChangeNotifier();
    const bindings: RunWorkflowChildBindings = {
      ...buildBindings({ baseDir, childKeyPair }),
      cleanupRunStorage: (runId: string) => {
        cleaned.push(runId);
        reclaimed.notify();
        return Promise.resolve();
      },
    };

    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });

    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });

    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });

    await waitForUpstreamPayload(childToSupervisor, "ready");

    // Two independent runs. The stub `invokeStep` returns immediately, so
    // each run reaches terminal on its own; the run-loop fires cleanup per
    // run with that run's id.
    await supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-1",
        mailIdentity: { messageId: "msg-1" },
        receivedAt: 1,
        payload: textMail("body msg-1"),
      },
    });
    await supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-2",
        mailIdentity: { messageId: "msg-2" },
        receivedAt: 2,
        payload: textMail("body msg-2"),
      },
    });
    // Both runs reach terminal asynchronously; the run-loop fires cleanup
    // in each run's completion continuation. Wait for both reclamations
    // before tearing the loop down so the assertion observes the per-run
    // firing rather than racing the shutdown.
    await reclaimed.until(() => cleaned.length >= 2);
    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();

    const result = await runPromise;
    expect(result.triggeredRunIds).toEqual(["run-1", "run-2"]);
    // Exactly one reclamation per run, keyed by that run's id -- never a
    // per-step or per-attempt call, never another run's id.
    expect([...cleaned].sort()).toEqual(["run-1", "run-2"]);
  });

  test("RunStarted records the trigger's mail identity in exactly one field", async () => {
    const baseDir = await makeTempDir("child-mail-identity-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    // Each run reaches terminal on its own, and the run-loop then reclaims
    // it, so the reclamation is the signal that the run's log is complete.
    const cleaned: string[] = [];
    const reclaimed = createChangeNotifier();
    const bindings: RunWorkflowChildBindings = {
      ...buildBindings({ baseDir, childKeyPair }),
      cleanupRunStorage: (runId: string) => {
        cleaned.push(runId);
        reclaimed.notify();
        return Promise.resolve();
      },
    };
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });
    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });
    await waitForUpstreamPayload(childToSupervisor, "ready");

    const deliveryKey = `mail-${"ab".repeat(32)}`;
    // A sender-scoped claim-check entry names its delivery key.
    await supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-scoped",
        mailIdentity: { deliveryKey },
        receivedAt: 1,
        payload: textMail("scoped"),
      },
    });
    // A legacy claim-check entry, written before the delivery key existed,
    // names its bare Message-ID.
    await supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-legacy",
        mailIdentity: { messageId: "<legacy@example.com>" },
        receivedAt: 2,
        payload: textMail("legacy"),
      },
    });
    await reclaimed.until(() => cleaned.length >= 2);
    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    await runPromise;

    const scoped = await readRunStarted(baseDir, "run-scoped");
    expect(scoped.consumedDeliveryKey).toBe(deliveryKey);
    expect(scoped.consumedMessageId).toBeUndefined();
    const legacy = await readRunStarted(baseDir, "run-legacy");
    expect(legacy.consumedMessageId).toBe("<legacy@example.com>");
    expect(legacy.consumedDeliveryKey).toBeUndefined();
  });

  test("warm path never fires cleanupRunStorage on run completion", async () => {
    const baseDir = await makeTempDir("child-warm-no-cleanup-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-warm-def-", {
      id: "test-workflow",
      triggers: [],
      steps: { "step-1": agentStep("step-1") },
      stepOrder: ["step-1"],
    });
    await seedProcessingEntry(
      baseDir,
      { kind: "workflow-run", id: "deployment-x" },
      {
        address: "deployment-x@example.com",
        messageId: "msg-1",
        receivedAt: 1,
        text: "warm body",
      },
    );

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();

    // The warm single-step deployment reuses one stable workspace across
    // runs, so deleting per run would wipe a live conversation's files. The
    // run-loop's warm-keep gate must suppress the per-run cleanup entirely
    // even when a callback is wired.
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );

    const cleaned: string[] = [];
    const bindings: RunWorkflowChildBindings = {
      ...buildBindings({ baseDir, childKeyPair }),
      cleanupRunStorage: (runId: string) => {
        cleaned.push(runId);
        return Promise.resolve();
      },
    };

    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });

    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });

    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });

    // Decode the child's upstream frames so the test can observe the run
    // reach TERMINAL. The warm gate lives in the same void-ed
    // `handle.complete.then(...)` continuation that emits the
    // `terminal.event`, and that continuation runs the gate BEFORE the
    // emit. Waiting for `terminal.event` therefore proves the continuation
    // executed -- so a subsequent `cleaned` assertion fires at exactly the
    // point the cold path WOULD have deleted, making the suppression proof
    // non-vacuous rather than passing merely because the continuation never
    // ran. The receiver verifies against the key `buildBindings` gives the
    // child; `flushed()`-based waits elsewhere are non-consuming, so every
    // frame is still queued for this iterator.
    const recvIter = receiveControlChannel({
      publicKey: childKeyPair.publicKey,
      channelId,
      reader: childToSupervisor.reader,
      onCrash: (reason) => {
        throw new Error(`unexpected control channel crash: ${reason}`);
      },
    });

    await supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-1",
        mailIdentity: { messageId: "msg-1" },
        receivedAt: 1,
        payload: textMail("warm body"),
      },
    });

    let terminalSeq: number | null = null;
    for await (const payload of recvIter) {
      if (payload.type === "terminal.event" && payload.data.runId === "run-1") {
        terminalSeq = payload.data.seq;
        break;
      }
    }
    // The frame's seq is sourced from the run's committed terminal event, so
    // a real (non-zero) seq proves the child test substrate faithfully
    // persisted and read back the run's event log rather than round-tripping
    // an empty one.
    expect(terminalSeq).not.toBeNull();
    expect(terminalSeq).toBeGreaterThan(0);
    // The run reached terminal AND the completion continuation ran (it
    // emitted the terminal.event we just observed). On the cold path the
    // same continuation would have called cleanupRunStorage by now; the
    // warm gate suppressed it. Asserting here -- before shutdown -- proves
    // the suppression, not a race.
    expect(cleaned).toEqual([]);

    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();

    const result = await runPromise;
    expect(result.triggeredRunIds).toEqual(["run-1"]);
    expect(cleaned).toEqual([]);
  });

  test("self-discovery resumes non-terminal runs and skips terminal ones", async () => {
    const baseDir = await makeTempDir("child-discover-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());
    // Run "live" has RunStarted but no terminal event.
    await seedRun(
      baseDir,
      { kind: "workflow-run", id: "deployment-x" },
      "run-live",
      [
        {
          seq: 1,
          type: "RunStarted",
          at: "2026-01-01T00:00:00.000Z",
          runId: "run-live",
          definitionHash: "definition-hash-abc",
          trigger: { type: "manual", payload: null },
        },
      ],
    );
    // Run "done" has a RunCompleted terminal event.
    await seedRun(
      baseDir,
      { kind: "workflow-run", id: "deployment-x" },
      "run-done",
      [
        {
          seq: 1,
          type: "RunStarted",
          at: "2026-01-01T00:00:00.000Z",
          runId: "run-done",
          definitionHash: "definition-hash-abc",
          trigger: { type: "manual", payload: null },
        },
        {
          seq: 2,
          type: "RunCompleted",
          at: "2026-01-01T00:00:01.000Z",
        },
      ],
    );

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();

    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );

    const bindings = buildBindings({
      baseDir,
      childKeyPair,
      topLevelRunId: "run-live",
    });

    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });

    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });

    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });

    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();

    const result = await runPromise;
    expect(result.resumedRunIds).toEqual(["run-live"]);
    expect(result.resumedRunIds).not.toContain("run-done");
  });

  test("self-discovery refuses an in-flight run that is not the deployment's top-level run", async () => {
    const baseDir = await makeTempDir("child-discover-other-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());
    await seedRun(
      baseDir,
      { kind: "workflow-run", id: "deployment-x" },
      "run-other",
      [
        {
          seq: 1,
          type: "RunStarted",
          at: "2026-01-01T00:00:00.000Z",
          runId: "run-other",
          definitionHash: "definition-hash-abc",
          trigger: { type: "manual", payload: null },
        },
      ],
    );
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });

    await expect(
      runWorkflowChild({
        env,
        definition,
        controlReader: supervisorToChild.reader,
        controlWriter: childToSupervisor.writer,
        eventWriter: eventStream.writer,
        bindings: buildBindings({
          baseDir,
          childKeyPair,
          topLevelRunId: "run-top",
        }),
      }),
    ).rejects.toThrow(
      "discovered in-flight top-level run run-other, but the deployment's top-level run is run-top",
    );
    supervisorToChild.close();
  });

  test("a re-fired trigger for a self-discovered run does not spawn a second driver", async () => {
    // Commit 1 leaves a crashed agent step as a discoverable non-terminal
    // log; the supervisor both resumes it (self-discovery) AND re-fires
    // the same runId via `trigger.fire` (runId = messageId). Without a
    // one-driver-per-run claim the re-fire spawns a SECOND `runtimeRun`
    // for the same runId in the same process; the two concurrent drivers
    // race to settle the residual and the loser throws an uncaught
    // TransitionError, or both emit a terminal. The claim makes the
    // re-fire decline: exactly one driver, exactly one terminal.
    const baseDir = await makeTempDir("child-single-driver-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const runId = "run-crashed";
    // A one-step workflow whose sole step is an agent `step`, so the
    // seeded crashed StepStarted settles as a `StepFailed`
    // (crash-mid-invocation) rather than resolving to a coordination
    // primitive the resume could re-arm.
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-single-driver-def-", {
      id: "test-workflow",
      triggers: [],
      steps: {
        "step-1": {
          kind: "step",
          id: "step-1",
          agent: {
            id: "crashed-agent",
            systemPrompt: "crashed agent",
            toolFactories: [],
            capabilities: [],
            inference: {
              sources: [{ provider: "anthropic", model: "stub-model" }],
            },
          },
          input: { from: "trigger.payload" },
          drainBehavior: "cancel",
        },
      },
      stepOrder: ["step-1"],
    });
    // Surviving non-terminal log: RunStarted + the agent step's
    // StepStarted with no StepCompleted -- a crash mid-invocation.
    await seedRun(
      baseDir,
      { kind: "workflow-run", id: "deployment-x" },
      runId,
      [
        {
          seq: 1,
          type: "RunStarted",
          at: "2026-01-01T00:00:00.000Z",
          runId,
          definitionHash: "definition-hash-abc",
          trigger: { type: "manual", payload: null },
        },
        {
          seq: 2,
          type: "StepStarted",
          at: "2026-01-01T00:00:00.500Z",
          stepId: "step-1",
          attempt: 0,
          input: { ref: "blob:seed-input" },
        },
      ],
    );
    // A processing entry for messageId = runId, so the re-fired
    // `trigger.fire` COULD resolve its trigger payload and drive a second
    // run if the guard were absent.
    await seedProcessingEntry(
      baseDir,
      { kind: "workflow-run", id: "deployment-x" },
      {
        address: "deployment-x@example.com",
        messageId: runId,
        receivedAt: 1,
        text: "re-fired inbound",
      },
    );

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();

    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );

    // Spy invokeStep: the resumed crashed step must settle WITHOUT
    // re-invoking the agent (commit 2a's at-most-once refusal), so this
    // counter must stay at zero for the resumed run.
    let invokeCalls = 0;
    const bindings: RunWorkflowChildBindings = {
      ...buildBindings({ baseDir, childKeyPair, topLevelRunId: runId }),
      invokeStep: async () => {
        invokeCalls += 1;
        return { output: null };
      },
    };

    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });

    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });

    // Capture the child's error diagnostics. A second concurrent driver
    // loses the race to settle the crashed residual and its uncaught
    // TransitionError (terminal-phase / step-phase) is logged through the
    // child's `logger.error` into `console.error`. No such string may
    // escape when exactly one driver runs.
    const capturedErrors: string[] = [];
    // eslint-disable-next-line no-console -- test spy restored in finally
    const originalConsoleError = console.error;
    // eslint-disable-next-line no-console -- test spy restored in finally
    console.error = (...args: unknown[]) => {
      capturedErrors.push(args.map((a) => String(a)).join(" "));
    };

    let result: Awaited<ReturnType<typeof runWorkflowChild>>;
    const terminals: number[] = [];
    try {
      const runPromise = runWorkflowChild({
        env,
        definition,
        controlReader: supervisorToChild.reader,
        controlWriter: childToSupervisor.writer,
        eventWriter: eventStream.writer,
        bindings,
      });

      // Decode the child's upstream frames live so the test observes the
      // run reach terminal (self-discovery completes before `ready`, so the
      // crashed runId is in the one-driver map before the trigger). The
      // receiver verifies against the key `buildBindings` gives the child.
      const recvIter = receiveControlChannel({
        publicKey: childKeyPair.publicKey,
        channelId,
        reader: childToSupervisor.reader,
        onCrash: (reason) => {
          throw new Error(`unexpected control channel crash: ${reason}`);
        },
      });

      // The supervisor re-fires the same runId: runId = messageId, no
      // resumeFromEvents. The guard must decline this second drive.
      await supervisorSender.send({
        type: "trigger.fire",
        data: {
          runId,
          mailIdentity: { messageId: runId },
          receivedAt: 1,
          payload: textMail("re-fired inbound"),
        },
      });

      // Wait for the run's terminal, counting every terminal.event for the
      // runId. Breaking here finalizes the generator, so this is the only
      // pass over the stream -- see the at-least-one assertion below for why
      // a second pass is not what this test needs.
      for await (const payload of recvIter) {
        if (payload.type === "terminal.event" && payload.data.runId === runId) {
          terminals.push(payload.data.seq);
          break;
        }
      }

      await supervisorSender.send({
        type: "shutdown",
        data: { reason: "test done" },
      });
      supervisorToChild.close();

      result = await runPromise;
      childToSupervisor.close();
    } finally {
      // eslint-disable-next-line no-console -- restore the spied method
      console.error = originalConsoleError;
    }

    // Load-bearing for this seeded interleaving: the losing second driver
    // throws while settling the crashed residual (a StepFailed-onto-already-
    // terminal TransitionError) and that throw lands in its fire-and-forget
    // continuation, logged through the child's `logger.error`. No such
    // string may escape when exactly one driver runs. This is the check
    // that fails when the guard is removed -- the loser throws BEFORE it
    // reaches a terminal emission, so `terminals` still has length 1.
    expect(
      capturedErrors.some((line) => line.includes("TransitionError")),
    ).toBe(false);
    // A terminal.event for the runId arrived. The single pass above breaks on
    // the first one, so this counts nothing beyond that -- at-least-one is
    // also all the code promises: the guard prevents two CONCURRENT drivers,
    // not a duplicate terminal from a re-fire that arrives after the resumed
    // driver settled, which short-circuits without re-invoking and re-emits
    // benignly for the supervisor to absorb.
    expect(terminals.length).toBeGreaterThanOrEqual(1);
    // The crashed step settled without re-invoking the agent (commit 2a's
    // at-most-once refusal); the load-bearing zero-invocation assertion.
    expect(invokeCalls).toBe(0);
    // The self-discovery driver resumed the run; the re-fire was accepted
    // (recorded once) but drove nothing.
    expect(result.resumedRunIds).toContain(runId);
    expect(result.triggeredRunIds).toEqual([runId]);
  });

  test("grants-updated frame replaces the active credentialsSnapshot", async () => {
    const baseDir = await makeTempDir("child-grants-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();

    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );

    const bindings = buildBindings({
      baseDir,
      childKeyPair,
    });

    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });

    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });

    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });

    const refreshedSnapshot = {
      steps: [
        {
          stepId: "step-1",
          grants: [{ resource: "thing", action: "read" }],
          contentHash: "freshhash",
        },
      ],
    };
    await supervisorSender.send({
      type: "grants-updated",
      data: {
        snapshot: refreshedSnapshot,
        stepHashes: { "step-1": "freshhash" },
      },
    });
    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();

    const result = await runPromise;
    expect(result.finalCredentialsSnapshot).not.toBeNull();
    expect(result.finalCredentialsSnapshot?.steps[0]?.contentHash).toBe(
      "freshhash",
    );
    expect(result.finalCredentialsSnapshot?.steps[0]?.grants).toEqual([
      { resource: "thing", action: "read" },
    ]);
  });

  // A child over an empty definition, with a supervisor-side sender. The
  // test sends the child's first frame itself.
  async function startChildWithoutAuthority(
    prefix: string,
    // A frame the child's own sender sends before the child starts, as a
    // due timer or a resumed run does during startup.
    earlyFrame?: ControlPayload,
    bindingOverrides: Partial<RunWorkflowChildBindings> = {},
  ) {
    const baseDir = await makeTempDir(prefix);
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    const upstreamSender = holdControlChannelSender(
      createControlChannelSender({
        privateKeySeed: childKeyPair.privateKey,
        channelId,
        writer: childToSupervisor.writer,
      }),
    );
    const earlySent =
      earlyFrame === undefined ? undefined : upstreamSender.send(earlyFrame);
    const bindings: RunWorkflowChildBindings = {
      ...buildBindings({ baseDir, childKeyPair }),
      ...bindingOverrides,
    };
    const parkReleases = createParkReleases(upstreamSender);
    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
      upstreamSender,
      parkReleases,
    });
    return {
      channelId,
      childPublicKey: childKeyPair.publicKey,
      supervisorSender,
      supervisorToChild,
      childToSupervisor,
      runPromise,
      earlySent,
      bindings,
      parkReleases,
    };
  }

  test("a frame sent during startup goes upstream after ready and resumed.runs", async () => {
    const child = await startChildWithoutAuthority("child-early-frame-", {
      type: "recycle.request",
      data: { reason: "early" },
    });
    const recvIter = receiveControlChannel({
      publicKey: child.childPublicKey,
      channelId: child.channelId,
      reader: child.childToSupervisor.reader,
      onCrash: (reason) => {
        throw new Error(`unexpected control channel crash: ${reason}`);
      },
    });
    await sendAuthoritySet(child.supervisorSender, {
      snapshot: AUTHORITY_SNAPSHOT,
    });

    const types: string[] = [];
    for await (const payload of recvIter) {
      types.push(payload.type);
      if (types.length === 3) break;
    }
    expect(types).toEqual(["ready", "resumed.runs", "recycle.request"]);
    await child.earlySent;

    await child.supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    child.supervisorToChild.close();
    await child.runPromise;
  });

  test("a parked-correlations answer leaves out a wait released ahead of its write", async () => {
    const child = await startChildWithoutAuthority(
      "child-parked-released-",
      undefined,
      {
        loadParkedApproval: async () => ({
          name: "charge_card",
          description: "Charge the customer's card",
          inputSchema: { type: "object" },
          arguments: { amount: 100 },
        }),
      },
    );
    await sendAuthoritySet(child.supervisorSender, {
      snapshot: AUTHORITY_SNAPSHOT,
    });
    // The child has listed the runs it resumes by now, so it answers for the
    // run written below without driving it.
    await waitForUpstreamPayload(child.childToSupervisor, "resumed.runs");
    const history = createWorkflowRunRepoStore({
      substrate: child.bindings.substrate,
      repoId: child.bindings.workflowRunRepoId,
      principal: child.bindings.principal,
      ref: child.bindings.workflowRunRef,
    });
    const at = "2026-01-01T00:00:00.000Z";
    const runId = "run-parked";
    await history.appendBatch(runId, [
      {
        kind: "RunStarted",
        seq: 1,
        at,
        runId,
        definitionHash: "definition-hash-abc",
        trigger: { type: "manual", payload: null },
      },
      ...["kept", "released"].map(
        (stepId, index): WorkflowEvent => ({
          kind: "StepStarted",
          seq: 2 + index,
          at,
          stepId,
          attempt: 1,
          input: { ref: "inline:null" },
        }),
      ),
      ...["kept", "released"].map(
        (stepId, index): WorkflowEvent => ({
          kind: "SignalAwaited",
          seq: 4 + index,
          at,
          stepId,
          signalName: signalName(`corr-${stepId}`),
          parkKind: "approval",
        }),
      ),
    ]);
    // A retire whose write has not landed: its release is out, and committed
    // history still shows the wait.
    const landed = Promise.withResolvers<undefined>();
    const retiring = child.parkReleases
      .wrap({ ...history, appendBatch: () => landed.promise })
      .appendBatch(runId, [
        {
          kind: "SignalAwaitAbandoned",
          seq: 6,
          at,
          stepId: "released",
          signalName: signalName("corr-released"),
        },
      ]);

    await child.supervisorSender.send({
      type: "parked-correlations.request",
      data: { requestId: "parked-1" },
    });
    const answer = await waitForUpstreamPayload(
      child.childToSupervisor,
      "parked-correlations.response",
    );
    expect(answer.data.parked.map((park) => park.correlationId)).toEqual([
      "corr-kept",
    ]);

    landed.resolve(undefined);
    await retiring;
    await child.supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    child.supervisorToChild.close();
    await child.runPromise;
  });

  test("a child whose first control frame is not authority.set fails before it readies", async () => {
    const child = await startChildWithoutAuthority("child-no-authority-");
    await child.supervisorSender.send({
      type: "shutdown",
      data: { reason: "no authority" },
    });
    child.supervisorToChild.close();

    await expect(child.runPromise).rejects.toThrow(
      /first control frame must be authority.set, got shutdown/,
    );
    expect(child.childToSupervisor.flushed()).toHaveLength(0);
  });

  test("authority.set with no snapshot leaves the child with none", async () => {
    const child = await startChildWithoutAuthority("child-authority-null-");
    await sendAuthoritySet(child.supervisorSender, { snapshot: null });
    await child.supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    child.supervisorToChild.close();

    const result = await child.runPromise;
    expect(result.finalCredentialsSnapshot).toBeNull();
  });

  test("a later authority.set replaces the snapshot", async () => {
    const child = await startChildWithoutAuthority("child-authority-replace-");
    await sendAuthoritySet(child.supervisorSender, {
      snapshot: AUTHORITY_SNAPSHOT,
    });
    await sendAuthoritySet(child.supervisorSender, {
      snapshot: {
        steps: [
          {
            stepId: "step-1",
            grants: [{ resource: "thing", action: "read" }],
            contentHash: "replaced",
          },
        ],
      },
    });
    await child.supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    child.supervisorToChild.close();

    const result = await child.runPromise;
    expect(result.finalCredentialsSnapshot?.steps[0]?.contentHash).toBe(
      "replaced",
    );
  });

  test("an authority.set with no snapshot keeps the current one", async () => {
    const child = await startChildWithoutAuthority("child-authority-keep-");
    await sendAuthoritySet(child.supervisorSender, {
      snapshot: AUTHORITY_SNAPSHOT,
    });
    await child.supervisorSender.send({
      type: "authority.set",
      data: { delivery: null },
    });
    await child.supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    child.supervisorToChild.close();

    const result = await child.runPromise;
    expect(result.finalCredentialsSnapshot?.steps[0]?.contentHash).toBe(
      AUTHORITY_SNAPSHOT.steps[0]?.contentHash,
    );
  });

  test("sources-updated on a multi-step deployment is rejected", async () => {
    const baseDir = await makeTempDir("child-sources-multistep-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-sources-multistep-def-", {
      id: "test-workflow",
      triggers: [],
      steps: { "step-1": agentStep("step-1"), "step-2": agentStep("step-2") },
      stepOrder: ["step-1", "step-2"],
    });

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();

    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );
    const bindings = buildBindings({ baseDir, childKeyPair });
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });

    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });

    await supervisorSender.send({
      type: "sources-updated",
      data: {
        sources: [
          {
            id: "primary",
            provider: "anthropic",
            baseURL: "https://api.anthropic.com",
            credentialId: "sk-x",
            model: "claude-test",
          },
        ],
        defaultSource: "primary",
      },
    });

    await expect(runPromise).rejects.toThrow(/single-step deployment/);
    supervisorToChild.close();
  });

  test("the process entry reports its verified definition first, under the key it publishes", async () => {
    const baseDir = await makeTempDir("child-definition-report-");
    const supervisorKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const { packageDir: closurePackageDir, approvedHash: definitionHash } =
      await materializeClosure("child-def-", emptyWorkflowDefinition());

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();

    // The child reads the supervisor's `authority.set` before it readies.
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });

    const runPromise = runWorkflowChildFromProcessEnv(
      () => Promise.resolve(buildBindings({ baseDir })),
      {
        rawEnv: makeSpawnEnv({
          channelId,
          hmacKeyHex: hexEncode(generateHmacKey()),
          hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
          definitionHash,
          closurePackageDir,
        }),
        controlReader: supervisorToChild.reader,
        controlWriter: childToSupervisor.writer,
        eventWriter: eventStream.writer,
      },
    );

    // The supervisor's receiver learns the child's verifying key from the
    // definition frame itself; the supervisor's private key never enters
    // this code path.
    const crashes: string[] = [];
    const recvIter = receiveControlChannel({
      publicKey: { bootstrapFromDefinition: true },
      channelId,
      reader: childToSupervisor.reader,
      onCrash: (reason) => crashes.push(reason),
    });
    const first = await recvIter.next();
    if (first.done === true || first.value.type !== "definition") {
      throw new Error("expected the child's definition frame first");
    }
    const { result } = first.value.data;
    if (!result.ok) throw new Error(`definition load failed: ${result.error}`);
    expect(await computeWireDefinitionHash(result.projection)).toBe(
      definitionHash,
    );
    const second = await recvIter.next();
    expect(second.done === true ? undefined : second.value.type).toBe("ready");
    expect(crashes).toHaveLength(0);

    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "test done" },
    });
    supervisorToChild.close();
    childToSupervisor.close();
    await runPromise;
  });

  test("rejects a control frame whose signature does not verify", async () => {
    const baseDir = await makeTempDir("child-bad-sig-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const otherKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-def-", emptyWorkflowDefinition());

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();

    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );

    const bindings = buildBindings({
      baseDir,
      childKeyPair,
    });

    // Sign with the WRONG key -- the receiver iterator's signature
    // check rejects the frame and ends the channel, so the child never
    // gets the `authority.set` it must read first.
    const wrongSender = createControlChannelSender({
      privateKeySeed: otherKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });

    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });

    await wrongSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-bad",
        mailIdentity: { messageId: "msg-bad" },
        receivedAt: 1,
        payload: textMail("test input"),
      },
    });
    supervisorToChild.close();

    await expect(runPromise).rejects.toThrow(
      /ended before the supervisor's authority.set frame/,
    );
  });
});

describe("a signal for a park a resumed run holds", () => {
  const RUN_ID = "run-parked";
  const NAME = signalName("corr-parked");
  const AT = "2026-01-01T00:00:00.000Z";

  // A child resuming a run parked on an approval, held at the run's first read
  // of its log, so a signal arrives while the resume is under way.
  async function resumeParkedRun() {
    const baseDir = await makeTempDir("child-resume-hold-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const repoId: RepoId = { kind: "workflow-run", id: "deployment-x" };
    const principalShape = {
      kind: "workflow-process",
      anchorRunId: "deployment-x",
    };
    const principal: Principal = principalShape;
    const substrate = createRepoStore({
      dataDir: baseDir,
      signingKey: await generateKeyPair(),
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: () => ({ allowed: true }),
    });
    await substrate.writeTree({ kind: "hub" }, repoId, "refs/heads/main", {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      message: "genesis",
    });
    const seeded = createWorkflowRunRepoStore({
      substrate,
      repoId,
      principal,
      ref: "refs/heads/main",
    });
    await seeded.appendBatch(RUN_ID, [
      {
        kind: "RunStarted",
        seq: 1,
        at: AT,
        runId: RUN_ID,
        definitionHash: "definition-hash-abc",
        trigger: { type: "manual", payload: null },
      },
      {
        kind: "StepStarted",
        seq: 2,
        at: AT,
        stepId: "step-1",
        attempt: 1,
        input: { ref: "inline:null" },
      },
      {
        kind: "SignalAwaited",
        seq: 3,
        at: AT,
        stepId: "step-1",
        signalName: NAME,
        parkKind: "approval",
      },
    ]);
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure("child-resume-hold-def-", {
      id: "test-workflow",
      triggers: [],
      steps: { "step-1": agentStep("step-1") },
      stepOrder: ["step-1"],
    });

    const readHeld = Promise.withResolvers<undefined>();
    const releaseRead = Promise.withResolvers<undefined>();
    // Self-discovery reads the log once before the run starts.
    let reads = 0;
    const writeHold = {
      on: false,
      reached: Promise.withResolvers<undefined>(),
      release: Promise.withResolvers<undefined>(),
    };
    const heldAtFirstRead = new Proxy(substrate, {
      get(target, prop, receiver) {
        if (prop === "writeTreeDelta") {
          return async (...args: Parameters<RepoStore["writeTreeDelta"]>) => {
            if (writeHold.on) {
              writeHold.reached.resolve(undefined);
              await writeHold.release.promise;
            }
            return target.writeTreeDelta(...args);
          };
        }
        if (prop !== "openCommittedReads") {
          return Reflect.get(target, prop, receiver);
        }
        return async (...args: Parameters<RepoStore["openCommittedReads"]>) => {
          reads += 1;
          if (reads === 2) {
            readHeld.resolve(undefined);
            await releaseRead.promise;
          }
          return target.openCommittedReads(...args);
        };
      },
    });

    const decisions: unknown[] = [];
    const bindings: RunWorkflowChildBindings = {
      ...buildBindings({ baseDir, childKeyPair, topLevelRunId: RUN_ID }),
      substrate: heldAtFirstRead,
      principal,
      invokeStep: async (req) => {
        if (req.resume !== undefined) decisions.push(req.resume.decision);
        return { output: null };
      },
    };
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();
    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });
    await sendAuthoritySet(supervisorSender, { snapshot: AUTHORITY_SNAPSHOT });
    const childDone = runWorkflowChild({
      env: parseSpawnTimeEnv(
        makeSpawnEnv({
          channelId,
          hmacKeyHex: hexEncode(hmacKey),
          hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
          definitionHash,
          closurePackageDir,
        }),
      ),
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });
    await readHeld.promise;

    // Sends the signal, then waits until the child has taken that frame and
    // has no committed input on its way: a signal not held has landed by then.
    const deliverAndSettle = async (): Promise<void> => {
      await supervisorSender.send({
        type: "signal.deliver",
        data: {
          runId: RUN_ID,
          signalName: NAME,
          signalId: "sig-1",
          payload: { outcome: "approved" },
          requestId: "signal-1",
        },
      });
      await supervisorSender.send({
        type: "quiet.request",
        data: { requestId: "settled", runId: RUN_ID, wait: false },
      });
      await waitForUpstreamPayload(childToSupervisor, "quiet.response");
    };
    const shutDown = async (): Promise<void> => {
      await supervisorSender.send({
        type: "shutdown",
        data: { reason: "test done" },
      });
      supervisorToChild.close();
      await childDone;
    };
    return {
      childToSupervisor,
      supervisorSender,
      decisions,
      deliverAndSettle,
      releaseRead: () => {
        releaseRead.resolve(undefined);
      },
      seeded,
      shutDown,
      writeHold,
    };
  }

  test("a signal whose commit is in flight keeps the child from answering quiet", async () => {
    const child = await resumeParkedRun();
    child.releaseRead();
    await child.supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "parked", runId: RUN_ID, wait: true },
    });
    const parked = await waitForUpstreamPayload(
      child.childToSupervisor,
      "quiet.response",
    );
    expect(parked.data).toMatchObject({ requestId: "parked", quiet: true });

    child.writeHold.on = true;
    await child.supervisorSender.send({
      type: "signal.deliver",
      data: {
        runId: RUN_ID,
        signalName: NAME,
        signalId: "sig-1",
        payload: { outcome: "approved" },
        requestId: "signal-1",
      },
    });
    await child.writeHold.reached.promise;
    await child.supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "during-commit", runId: RUN_ID, wait: false },
    });
    // Frames are handled in order, so the answer for a run this child does not
    // drive shows the check has started.
    await child.supervisorSender.send({
      type: "signal.deliver",
      data: {
        runId: "run-absent",
        signalName: NAME,
        signalId: "sig-absent",
        payload: null,
        requestId: "after-check",
      },
    });
    await waitForUpstreamPayload(child.childToSupervisor, "input.taken");

    child.writeHold.on = false;
    child.writeHold.release.resolve(undefined);
    await waitForUpstreamPayload(child.childToSupervisor, "terminal.event");
    await waitForUpstreamPayloads(child.childToSupervisor, "quiet.response", 2);
    // A child that counts the delivery answers only once the commit settled.
    const frames = child.childToSupervisor.flushed();
    const committedAt = frames.findIndex((line) => line.includes('"signal-1"'));
    const answeredAt = frames.findIndex((line) =>
      line.includes('"during-commit"'),
    );
    expect(committedAt).toBeGreaterThanOrEqual(0);
    expect(answeredAt).toBeGreaterThan(committedAt);
    await child.shutDown();
  });

  test("a probe's quiet time starts over once the run works on a signal", async () => {
    const child = await resumeParkedRun();
    child.releaseRead();
    await child.supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "parked", runId: RUN_ID, wait: true },
    });
    await waitForUpstreamPayload(child.childToSupervisor, "quiet.response");
    // Spin rather than sleep, so the earlier quiet start lies strictly
    // before the signal.
    const spinFrom = performance.now();
    let spun = performance.now();
    while (spun - spinFrom < 5) spun = performance.now();
    await child.supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "probe-1", runId: RUN_ID, wait: false, probe: true },
    });
    const first = (
      await waitForUpstreamPayloads(
        child.childToSupervisor,
        "quiet.response",
        2,
      )
    )[1]?.data;
    const beforeSignal = performance.now();
    await child.supervisorSender.send({
      type: "signal.deliver",
      data: {
        runId: RUN_ID,
        signalName: NAME,
        signalId: "sig-1",
        payload: { outcome: "approved" },
        requestId: "signal-1",
      },
    });
    await waitForUpstreamPayload(child.childToSupervisor, "terminal.event");
    await child.supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "probe-2", runId: RUN_ID, wait: false, probe: true },
    });
    const second = (
      await waitForUpstreamPayloads(
        child.childToSupervisor,
        "quiet.response",
        3,
      )
    )[2]?.data;
    const bound = performance.now() - beforeSignal;
    expect(first).toMatchObject({ quiet: true });
    expect(second).toMatchObject({ quiet: true });
    if (second === undefined || !("quietForMs" in second))
      throw new Error("no quietForMs");
    expect(second.quietForMs).toBeLessThanOrEqual(bound);
    await child.shutDown();
  });

  test("does not delay a probe, which is answered from memory at once", async () => {
    const child = await resumeParkedRun();
    child.releaseRead();
    await child.supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "parked", runId: RUN_ID, wait: true },
    });
    await waitForUpstreamPayload(child.childToSupervisor, "quiet.response");
    await child.supervisorSender.send({
      type: "quiet.request",
      data: {
        requestId: "probe-quiet",
        runId: RUN_ID,
        wait: false,
        probe: true,
      },
    });
    expect(
      (
        await waitForUpstreamPayloads(
          child.childToSupervisor,
          "quiet.response",
          2,
        )
      )[1]?.data,
    ).toEqual({
      requestId: "probe-quiet",
      quiet: true,
      quietForMs: expect.any(Number),
    });

    child.writeHold.on = true;
    await child.supervisorSender.send({
      type: "signal.deliver",
      data: {
        runId: RUN_ID,
        signalName: NAME,
        signalId: "sig-1",
        payload: { outcome: "approved" },
        requestId: "signal-1",
      },
    });
    await child.writeHold.reached.promise;
    await child.supervisorSender.send({
      type: "quiet.request",
      data: {
        requestId: "probe-busy",
        runId: RUN_ID,
        wait: false,
        probe: true,
      },
    });
    // Answered with the commit still held, which a full check waits out.
    expect(
      (
        await waitForUpstreamPayloads(
          child.childToSupervisor,
          "quiet.response",
          3,
        )
      )[2]?.data,
    ).toEqual({ requestId: "probe-busy", quiet: false });

    child.writeHold.on = false;
    child.writeHold.release.resolve(undefined);
    await waitForUpstreamPayload(child.childToSupervisor, "terminal.event");
    await child.shutDown();
  });

  test("lands once the run waits on the park again", async () => {
    const child = await resumeParkedRun();
    await child.deliverAndSettle();
    expect((await child.seeded.read(RUN_ID)).map((e) => e.kind)).toEqual([
      "RunStarted",
      "StepStarted",
      "SignalAwaited",
    ]);

    child.releaseRead();
    const taken = await waitForUpstreamPayload(
      child.childToSupervisor,
      "input.taken",
    );
    expect(taken.data).toEqual({ requestId: "signal-1", committed: true });
    const terminal = await waitForUpstreamPayload(
      child.childToSupervisor,
      "terminal.event",
    );
    expect(terminal.data.runId).toBe(RUN_ID);
    await child.shutDown();

    expect(child.decisions).toEqual([{ outcome: "approved" }]);
    const log = await child.seeded.read(RUN_ID);
    expect(log.filter((e) => e.kind === "SignalAwaited")).toHaveLength(1);
    expect(log.at(-1)?.kind).toBe("RunCompleted");
  });

  test("a signal for a run whose log already ended is answered as not committed", async () => {
    const child = await resumeParkedRun();
    child.releaseRead();
    await child.supervisorSender.send({
      type: "quiet.request",
      data: { requestId: "parked", runId: RUN_ID, wait: true },
    });
    await waitForUpstreamPayload(child.childToSupervisor, "quiet.response");

    // The end is committed, and the child still counts the run as in flight
    // until its driver finishes.
    await child.seeded.append(RUN_ID, {
      kind: "RunFailed",
      seq: 4,
      at: AT,
      error: { message: "ended" },
    });
    await child.supervisorSender.send({
      type: "signal.deliver",
      data: {
        runId: RUN_ID,
        signalName: NAME,
        signalId: "sig-1",
        payload: { outcome: "approved" },
        requestId: "signal-1",
      },
    });
    const taken = await waitForUpstreamPayload(
      child.childToSupervisor,
      "input.taken",
    );
    expect(taken.data).toEqual({ requestId: "signal-1", committed: false });
    await child.shutDown();
    expect(
      (await child.seeded.read(RUN_ID)).filter(
        (e) => e.kind === "SignalReceived",
      ),
    ).toEqual([]);
  });

  test("is answered as not committed when the child shuts down first", async () => {
    const child = await resumeParkedRun();
    await child.deliverAndSettle();
    const shutdown = child.shutDown();
    const taken = await waitForUpstreamPayload(
      child.childToSupervisor,
      "input.taken",
    );
    expect(taken.data).toEqual({ requestId: "signal-1", committed: false });
    child.releaseRead();
    await shutdown;
    expect(
      (await child.seeded.read(RUN_ID)).filter(
        (e) => e.kind === "SignalReceived",
      ),
    ).toEqual([]);
  });
});

describe("runWorkflowChildFromProcessEnv", () => {
  test("missing spawn-time env throws via parseSpawnTimeEnv", async () => {
    const { runWorkflowChildFromProcessEnv } = await import("./index");
    await expect(
      runWorkflowChildFromProcessEnv(
        async () => {
          throw new Error(
            "factory must not be invoked when env validation fails",
          );
        },
        { rawEnv: {} },
      ),
    ).rejects.toThrow(/spawn-time env failed validation/);
  });

  test("missing substrate-config key throws before the factory runs", async () => {
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const hostKeypair = await generateKeyPair();
    const env = makeSpawnEnv({
      channelId,
      hmacKeyHex: hexEncode(hmacKey),
      hostPubKeyHex: hexEncode(hostKeypair.publicKey),
    });
    const { runWorkflowChildFromProcessEnv } = await import("./index");
    await expect(
      runWorkflowChildFromProcessEnv(
        async () => {
          throw new Error("factory must not be invoked when key is missing");
        },
        {
          rawEnv: env,
          substrateConfigKeys: ["MISSING_KEY"],
        },
      ),
    ).rejects.toThrow(/MISSING_KEY is unset/);
  });
});

const STUB_SOURCE: InferenceSource = {
  id: "anthropic:stub",
  provider: "anthropic",
  baseURL: "https://api.anthropic.com",
  credentialId: "sk-stub",
  model: "stub-model",
};

function stubStepEnv(): StepEnvBase {
  return {
    sources: [STUB_SOURCE],
    defaultSource: STUB_SOURCE.id,
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub; the spy agentFactory never reads the env
    storage: {} as ContextStore,
    workdir: "/tmp/warm-agent-roundtrip-stub",
    audit: noopAuditStore(),
    directors: createDefaultDirectorRegistry(),
  };
}

interface WarmAgentSpy {
  lspSpawnCount: number;
  lspAlive: boolean;
  closeCount: number;
  readonly conversation: string[];
  readonly replies: string[];
  readonly sourceRotations: {
    sources: InferenceSource[];
    defaultSource: string;
  }[];
  /**
   * Fires after every recorded mutation above. The spy's arrays are mutated
   * in place, so there is no event for a test to await; this is the spy
   * reporting its own change instead.
   */
  readonly changed: ChangeNotifier;
}

/**
 * Spy agent that models the warm-keep lifecycle guards for the
 * round-trip integration test: an LSP-subprocess analogue spawned once
 * at construction and disposed on `close()`, an in-memory conversation
 * retained across sends, and a `stream()` that ends only at `close()`.
 * The reply echoes the running conversation so the second reply
 * reflects the first message (continuity).
 */
function buildWarmAgentSpy(): { agent: Agent; spy: WarmAgentSpy } {
  const spy: WarmAgentSpy = {
    lspSpawnCount: 1,
    lspAlive: true,
    closeCount: 0,
    conversation: [],
    replies: [],
    sourceRotations: [],
    changed: createChangeNotifier(),
  };
  let endStream: () => void = () => undefined;
  const streamEnded = new Promise<void>((resolve) => {
    endStream = resolve;
  });
  const agent: Agent = {
    async send(content): Promise<SendResult> {
      if (!spy.lspAlive) {
        throw new Error("warm spy: send after LSP disposed");
      }
      // A mail-derived input reaches `agent.send` as an `InboundMessage`; its
      // `content` carries the conversation text (absent for an attachments-only
      // message). A plain string arrives verbatim.
      const text =
        typeof content === "string" ? content : (content.content ?? "");
      // The child frames the inbound mail as the conversation text; the
      // seeded body is the substring we assert on. Record just the
      // running transcript so continuity is observable.
      spy.conversation.push(text);
      const reply = `r${String(spy.conversation.length)}:${spy.conversation.join("|")}`;
      spy.replies.push(reply);
      spy.changed.notify();
      return {
        type: "reply",
        turnId: "turn-test",
        reply,
        turn: {
          role: "assistant",
          content: [{ type: "text", text: reply }],
          model: STUB_SOURCE.model,
          timestamp: 0,
        },
      };
    },
    async *stream() {
      yield stubReactorEvent("inference.start");
      await streamEnded;
    },
    deliver(_message: InboundMessage) {
      throw new Error("stub deliver() not used");
    },
    async close() {
      spy.closeCount += 1;
      spy.lspAlive = false;
      endStream();
    },
    setSource(_source: InferenceSource) {
      throw new Error("stub setSource() not used");
    },
    setSources(sources: InferenceSource[], defaultSource: string) {
      // Live source rotation lands here on the warm agent. Record it so the
      // sources-updated round-trip can assert the swap reached the agent
      // in place rather than rebuilding it.
      spy.sourceRotations.push({ sources, defaultSource });
      spy.changed.notify();
    },
    async history() {
      return [];
    },
    async checkpoints() {
      return [];
    },
    async readAt() {
      return [];
    },
    blobReader: stubWarmBlobReader(),
  };
  return { agent, spy };
}

function stubWarmBlobReader(): BlobReader {
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub; never read on the warm path
  return {} as BlobReader;
}

// The warm agent's `stream()` yields the reactor's emitted-event type;
// the step-invoker forwarder reads only `.type` off each item. A bare
// shape is enough -- the cast localizes the structural mismatch to the
// test stub rather than widening the production type.
type StreamEvent = Agent["stream"] extends () => AsyncIterable<infer E>
  ? E
  : never;

function stubReactorEvent(type: string): StreamEvent {
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub event; only `type` is read by the forwarder
  return { type, seq: 1, data: {} } as unknown as StreamEvent;
}

/**
 * The one-step warm-roundtrip workflow definition whose sole step's input
 * defaults to the trigger payload, so the child's `trigger.fire` delivers the
 * inbound mail body to `agent.send`. The step's `agent` carries `inference`
 * (the live shape the projector canonicalizes and the child runs); the spy
 * agentFactory ignores the metadata. Materialized as a source-ref closure the
 * child evaluates and re-verifies at boot.
 */
function warmWorkflowDefinition(stepId: string): {
  id: string;
  triggers: unknown[];
  steps: Record<string, unknown>;
  stepOrder: string[];
} {
  return {
    id: "warm-roundtrip-workflow",
    triggers: [{ type: "manual" }],
    steps: {
      [stepId]: {
        kind: "step",
        id: stepId,
        agent: {
          id: "warm-agent",
          systemPrompt: "warm agent",
          toolFactories: [],
          capabilities: [],
          inference: {
            sources: [{ provider: "anthropic", model: "stub-model" }],
          },
        },
        input: { from: "trigger.payload" },
        drainBehavior: "cancel",
      },
    },
    stepOrder: [stepId],
  };
}

/**
 * Seed a claim-check processing entry into a resolved repo directory
 * (the child reads it with a flat fs read via `readProcessingEntry`).
 * Mirrors `seedProcessingEntry` but takes the already-resolved repo dir
 * so it can target a real substrate's `getRepoDir(repoId)`.
 */
async function seedProcessingEntryInDir(
  repoDir: string,
  opts: {
    address: string;
    messageId: string;
    receivedAt: number;
    text: string;
  },
): Promise<void> {
  const dir = path.join(
    repoDir,
    "addresses",
    encodeURIComponent(opts.address),
    "processing",
  );
  await fs.mkdir(dir, { recursive: true });
  const rawMessage = assembleConversationMessage(opts.address, opts.text);
  const envelope = {
    messageId: opts.messageId,
    receivedAt: opts.receivedAt,
    address: opts.address,
    rawMessage: base64Encode(rawMessage),
  };
  await fs.writeFile(
    path.join(dir, `${String(opts.receivedAt)}-${opts.messageId}.json`),
    JSON.stringify(envelope),
  );
}

describe("warm-agent round-trip (Phase 4.4)", () => {
  test("two sequential messages reuse one warm agent, spawn the LSP once, hold continuity, and evict on shutdown", async () => {
    const baseDir = await makeTempDir("warm-roundtrip-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const stepId = "step-1";
    const anchorRunId = "deployment-x";
    const workflowRunRepoId: RepoId = {
      kind: "workflow-run",
      id: anchorRunId,
    };

    // Real substrate so the runtime body's event commits persist and
    // read back (the runtime stalls against a non-persisting stub). The
    // workflow-run kind handler is the same one the production substrate
    // registers; the allow-all authorize matches the substrate test
    // pattern. A `workflow-process` principal scoped to the deployment is
    // what the kind handler accepts as the runtime body's writer.
    const signingKey: KeyPair = await generateKeyPair();
    const allowAll: AuthorizeFn = () => ({ allowed: true });
    const substrate = createRepoStore({
      dataDir: baseDir,
      signingKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: allowAll,
    });
    // The workflow-run kind handler accepts a `workflow-process`
    // principal scoped to the deployment as the runtime body's writer;
    // the anchorRunId satisfies `enforceWorkflowProcessPathScope`.
    const principalShape = { kind: "workflow-process", anchorRunId };
    const principal: Principal = principalShape;

    // Genesis the workflow-run repo so the runtime's first append has a
    // coherent prior tree, then seed the two inbound messages' claim-check
    // processing entries the child reads at each `trigger.fire`.
    await substrate.writeTree(
      { kind: "hub" },
      workflowRunRepoId,
      "refs/heads/main",
      {
        files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
        message: "genesis",
      },
    );
    const runRepoDir = substrate.getRepoDir(workflowRunRepoId);
    await seedProcessingEntryInDir(runRepoDir, {
      address: "deployment-x@example.com",
      messageId: "msg-1",
      receivedAt: 1,
      text: "alpha body",
    });
    await seedProcessingEntryInDir(runRepoDir, {
      address: "deployment-x@example.com",
      messageId: "msg-2",
      receivedAt: 2,
      text: "bravo body",
    });

    // The workflow definition the child loads: source-ref is the only deploy
    // lineage, so the child evaluates a materialized closure and re-verifies
    // it at boot. The workflow-asset repo is not read on this path.
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure(
      "warm-roundtrip-def-",
      warmWorkflowDefinition(stepId),
    );

    const { agent, spy } = buildWarmAgentSpy();
    let factoryCalls = 0;

    // The real run-loop wiring: the child's `invokeStep` binding builds
    // a fresh `createWorkflowStepInvoker` per invocation and forwards the
    // run-loop's warm cache to it. This mirrors the sidecar's production
    // binding (`substrate-factory.ts`) minus the tool-bearing
    // factory -- here the agentFactory is a spy that counts builds.
    const invokeStep: ChildStepInvoker = async (
      req,
      onEvent,
      authorize,
      warmCache,
      _sourcesRef,
      _credentialWiring,
      mailPartReader,
    ) =>
      createWorkflowStepInvoker({
        workflowAuthorize: authorize,
        buildEnv: async () => ({ env: stubStepEnv(), conversation: undefined }),
        agentFactory: async () => {
          factoryCalls += 1;
          return agent;
        },
        onEvent: (event) => onEvent(event),
        mailPartReader,
        ...(warmCache !== undefined ? { warmCache } : {}),
      })(req);

    const bindings: RunWorkflowChildBindings = {
      substrate,
      workflowRunRepoId,
      workflowRunRef: "refs/heads/main",
      principal,
      topLevelRunId: "run-1",
      invokeStep,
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
      ipcChildKeyPairFactory: () => Promise.resolve(childKeyPair),
    };

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();

    // A single-step definition is the long-lived deployment the child
    // warm-keeps: the run-loop builds a warm cache and the step-invoker
    // reuses the agent across messages.
    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );

    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });

    await sendAuthoritySet(supervisorSender, {
      snapshot: {
        steps: [
          {
            stepId,
            grants: [],
            contentHash: "deadbeef",
          },
        ],
      },
    });

    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });

    await waitForUpstreamPayload(childToSupervisor, "ready");

    // First message.
    await supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-1",
        mailIdentity: { messageId: "msg-1" },
        receivedAt: 1,
        payload: textMail("alpha body"),
      },
    });
    await spy.changed.until(() => spy.replies.length >= 1);

    // After one message the agent was built exactly once, the LSP is
    // alive (no teardown between messages), and nothing was closed.
    expect(factoryCalls).toBe(1);
    expect(spy.lspAlive).toBe(true);
    expect(spy.closeCount).toBe(0);

    // Second message.
    await supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-2",
        mailIdentity: { messageId: "msg-2" },
        receivedAt: 2,
        payload: textMail("bravo body"),
      },
    });
    await spy.changed.until(() => spy.replies.length >= 2);

    // STILL one build -- the warm agent was reused, not rebuilt -- and
    // the LSP subprocess was spawned once and never torn down between
    // the two messages. This is exactly what fails against per-message
    // teardown: there, factoryCalls would be 2 and the LSP would respawn.
    expect(factoryCalls).toBe(1);
    expect(spy.lspSpawnCount).toBe(1);
    expect(spy.lspAlive).toBe(true);
    expect(spy.closeCount).toBe(0);

    // Conversation continuity: the warm agent retained the first
    // message in memory, so the second reply reflects BOTH bodies.
    expect(spy.replies[0]).toContain("alpha body");
    expect(spy.replies[1]).toContain("alpha body");
    expect(spy.replies[1]).toContain("bravo body");

    // Both runs end before the undeploy, so none is left counted as work
    // in this process.
    await waitForUpstreamPayloads(childToSupervisor, "terminal.event", 2);
    // Undeploy -> shutdown. Eviction runs the wrapped close exactly once
    // and the LSP subprocess dies.
    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "undeploy" },
    });
    supervisorToChild.close();
    const result = await runPromise;

    expect(result.triggeredRunIds).toEqual(["run-1", "run-2"]);
    expect(spy.closeCount).toBe(1);
    expect(spy.lspAlive).toBe(false);
  });

  test("a sources-updated frame swaps the built warm agent's sources in place", async () => {
    const baseDir = await makeTempDir("warm-sources-");
    const supervisorKeyPair = await generateKeyPair();
    const childKeyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    const stepId = "step-1";
    const anchorRunId = "deployment-x";
    const workflowRunRepoId: RepoId = {
      kind: "workflow-run",
      id: anchorRunId,
    };

    const signingKey: KeyPair = await generateKeyPair();
    const allowAll: AuthorizeFn = () => ({ allowed: true });
    const substrate = createRepoStore({
      dataDir: baseDir,
      signingKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: allowAll,
    });
    const principalShape = { kind: "workflow-process", anchorRunId };
    const principal: Principal = principalShape;

    await substrate.writeTree(
      { kind: "hub" },
      workflowRunRepoId,
      "refs/heads/main",
      { files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" }, message: "genesis" },
    );
    const runRepoDir = substrate.getRepoDir(workflowRunRepoId);
    await seedProcessingEntryInDir(runRepoDir, {
      address: "deployment-x@example.com",
      messageId: "msg-1",
      receivedAt: 1,
      text: "alpha body",
    });
    // Source-ref is the only deploy lineage: the child evaluates a
    // materialized closure and re-verifies it at boot; the workflow-asset repo
    // is not read on this path.
    const {
      packageDir: closurePackageDir,
      approvedHash: definitionHash,
      definition,
    } = await materializeClosure(
      "warm-sources-def-",
      warmWorkflowDefinition(stepId),
    );

    const { agent, spy } = buildWarmAgentSpy();
    let factoryCalls = 0;
    const invokeStep: ChildStepInvoker = async (
      req,
      onEvent,
      authorize,
      warmCache,
      _sourcesRef,
      _credentialWiring,
      mailPartReader,
    ) =>
      createWorkflowStepInvoker({
        workflowAuthorize: authorize,
        buildEnv: async () => ({ env: stubStepEnv(), conversation: undefined }),
        agentFactory: async () => {
          factoryCalls += 1;
          return agent;
        },
        onEvent: (event) => onEvent(event),
        mailPartReader,
        ...(warmCache !== undefined ? { warmCache } : {}),
      })(req);

    const bindings: RunWorkflowChildBindings = {
      substrate,
      workflowRunRepoId,
      workflowRunRef: "refs/heads/main",
      principal,
      topLevelRunId: "run-1",
      invokeStep,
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
      ipcChildKeyPairFactory: () => Promise.resolve(childKeyPair),
    };

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventStream = createMemoryFrameStream();

    const env = parseSpawnTimeEnv(
      makeSpawnEnv({
        channelId,
        hmacKeyHex: hexEncode(hmacKey),
        hostPubKeyHex: hexEncode(supervisorKeyPair.publicKey),
        definitionHash,
        closurePackageDir,
      }),
    );

    const supervisorSender = createControlChannelSender({
      privateKeySeed: supervisorKeyPair.privateKey,
      channelId,
      writer: supervisorToChild.writer,
    });

    await sendAuthoritySet(supervisorSender, {
      snapshot: {
        steps: [
          {
            stepId,
            grants: [],
            contentHash: "deadbeef",
          },
        ],
      },
    });

    const runPromise = runWorkflowChild({
      env,
      definition,
      controlReader: supervisorToChild.reader,
      controlWriter: childToSupervisor.writer,
      eventWriter: eventStream.writer,
      bindings,
    });

    await waitForUpstreamPayload(childToSupervisor, "ready");

    // Build the warm agent with one message so the cache holds an entry.
    await supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-1",
        mailIdentity: { messageId: "msg-1" },
        receivedAt: 1,
        payload: textMail("alpha body"),
      },
    });
    await spy.changed.until(() => spy.replies.length >= 1);
    expect(factoryCalls).toBe(1);

    // Rotate the sources on the live warm agent.
    const rotated: InferenceSource[] = [
      {
        id: "rotated",
        provider: "openai",
        baseURL: "https://api.openai.com",
        credentialId: "sk-rotated",
        model: "gpt-rotated",
      },
    ];
    await supervisorSender.send({
      type: "sources-updated",
      data: { sources: rotated, defaultSource: "rotated" },
    });
    await spy.changed.until(() => spy.sourceRotations.length >= 1);

    // The swap reached the built agent in place, carrying the frame's list
    // and default, and did NOT rebuild the agent.
    expect(spy.sourceRotations).toHaveLength(1);
    expect(spy.sourceRotations[0]?.sources).toEqual(rotated);
    expect(spy.sourceRotations[0]?.defaultSource).toBe("rotated");
    expect(factoryCalls).toBe(1);

    // The run ends before the undeploy, so it is not left counted as work in
    // this process.
    await waitForUpstreamPayload(childToSupervisor, "terminal.event");
    await supervisorSender.send({
      type: "shutdown",
      data: { reason: "undeploy" },
    });
    supervisorToChild.close();
    await runPromise;
  });
});

describe("event channel writer wiring", () => {
  test("the event sender encodes and authenticates frames sent through it", async () => {
    // Sanity check: a frame the child's event sender would emit is
    // round-trippable through the receiver iterator. This is a
    // synthetic exercise but pinning it here guarantees the writer
    // shape `runWorkflowChild` accepts matches the IPC primitives.
    const hmacKey = generateHmacKey();
    const channelId = generateChannelId();
    const stream = createMemoryFrameStream();
    const { createEventChannelSender } = await import("../ipc/index");
    const sender = createEventChannelSender({
      hmacKey,
      channelId,
      writer: stream.writer,
    });
    await sender.send({
      type: "reactor.turn.started",
      seq: 1,
      data: { turnId: "t", resumed: false, messageId: "m" },
    });
    stream.close();
    const crashes: string[] = [];
    const recv = receiveEventChannel({
      hmacKey,
      channelId,
      reader: stream.reader,
      onCrash: (reason) => crashes.push(reason),
    });
    let firstType: string | undefined;
    for await (const payload of recv) {
      firstType = payload.type;
      break;
    }
    expect(firstType).toBe("reactor.turn.started");
    expect(crashes).toHaveLength(0);
  });
});

describe("emitTerminalEvent", () => {
  function capturingSender(): {
    sender: ControlChannelSender;
    sent: ControlPayload[];
  } {
    const sent: ControlPayload[] = [];
    const sender: ControlChannelSender = {
      seq: 0,
      send: (payload) => {
        sent.push(payload);
        return Promise.resolve();
      },
    };
    return { sender, sent };
  }

  test("mirrors a RunCompleted terminal event, sourcing seq and at from it", async () => {
    const { sender, sent } = capturingSender();
    const result: RunResult = {
      runId: "run-ok",
      terminalStatus: "completed",
      outputs: {},
      events: [{ kind: "RunCompleted", seq: 5, at: "2026-01-01T00:00:05Z" }],
    };
    await emitTerminalEvent(sender, result);
    expect(sent).toEqual([
      {
        type: "terminal.event",
        data: {
          runId: "run-ok",
          seq: 5,
          kind: "RunCompleted",
          at: "2026-01-01T00:00:05Z",
        },
      },
    ]);
  });

  test("mirrors a RunFailed terminal event, sourcing the error message from it", async () => {
    const { sender, sent } = capturingSender();
    const result: RunResult = {
      runId: "run-boom",
      terminalStatus: "failed",
      outputs: {},
      events: [
        {
          kind: "RunFailed",
          seq: 7,
          at: "2026-01-01T00:00:07Z",
          error: { message: "step blew up" },
        },
      ],
    };
    await emitTerminalEvent(sender, result);
    expect(sent).toEqual([
      {
        type: "terminal.event",
        data: {
          runId: "run-boom",
          seq: 7,
          kind: "RunFailed",
          at: "2026-01-01T00:00:07Z",
          error: { message: "step blew up" },
        },
      },
    ]);
  });

  test("throws when the committed log carries no terminal event", () => {
    const { sender, sent } = capturingSender();
    const result: RunResult = {
      runId: "run-nolog",
      terminalStatus: "completed",
      outputs: {},
      events: [],
    };
    // The runtime commits the terminal event last, so its absence is a
    // producer bug. Throw rather than emit a seq-0 frame that would desync
    // the supervisor from the durable log.
    expect(() => emitTerminalEvent(sender, result)).toThrow(
      /carries no terminal event/,
    );
    expect(sent).toEqual([]);
  });

  test("throws when the terminal event kind disagrees with the terminal status", () => {
    const { sender, sent } = capturingSender();
    const result: RunResult = {
      runId: "run-mismatch",
      terminalStatus: "completed",
      outputs: {},
      events: [
        {
          kind: "RunFailed",
          seq: 9,
          at: "2026-01-01T00:00:09Z",
          error: { message: "actually failed" },
        },
      ],
    };
    // Emitting a RunCompleted frame carrying the RunFailed's seq would claim
    // completion while pointing at a failure's audit entry.
    expect(() => emitTerminalEvent(sender, result)).toThrow(
      /committed terminal event is RunFailed/,
    );
    expect(sent).toEqual([]);
  });
});

describe("emitParkNotify", () => {
  function capturingSender(): {
    sender: ControlChannelSender;
    sent: ControlPayload[];
  } {
    const sent: ControlPayload[] = [];
    const sender: ControlChannelSender = {
      seq: 0,
      send: (payload) => {
        sent.push(payload);
        return Promise.resolve();
      },
    };
    return { sender, sent };
  }

  const parkSnapshot: ApprovalSnapshot = {
    name: "charge_card",
    description: "Charge the customer's card",
    inputSchema: { type: "object" },
    arguments: { amount: 100 },
  };

  test("forwards a control-plane suspension as a park.notify frame", async () => {
    const { sender, sent } = capturingSender();
    const park: WorkflowPark = {
      runId: "run-park",
      correlationId: "corr-42",
      parkKind: "approval",
      approvalSnapshot: parkSnapshot,
    };
    await emitParkNotify(sender, park);
    expect(sent).toEqual([
      {
        type: "park.notify",
        data: {
          runId: "run-park",
          correlationId: "corr-42",
          parkKind: "approval",
          snapshot: parkSnapshot,
        },
      },
    ]);
  });

  test("swallows a send failure so a lost frame does not crash the caller", async () => {
    const sender: ControlChannelSender = {
      seq: 0,
      send: () => Promise.reject(new Error("hub link down")),
    };
    // Best-effort like emitTerminalEvent's send: the failure is logged, not
    // rethrown, so the run's park path is not torn down by a transient
    // upstream send error. The correlation goes unregistered until re-emitted.
    await emitParkNotify(sender, {
      runId: "run-park",
      correlationId: "corr-42",
      parkKind: "approval",
      approvalSnapshot: parkSnapshot,
    });
  });
});
