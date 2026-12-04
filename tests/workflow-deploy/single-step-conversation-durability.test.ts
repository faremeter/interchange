// Single-step conversation-durability integration test (Phase 4.5).
//
// The durable conversation store of an agent step continues across the step's
// invocations and across a child respawn. The test fires three triggers
// straight at children, each a new invocation of the same step. A child takes
// one trigger, on its deployment's one top-level run, so each trigger has its
// own child: the first two share one local store directory, and the third is a
// respawn on a fresh one. A deployed one-step workflow answers only its first
// mail, so this is not a deployed mail conversation; an onTrigger section on
// mail is. No agent stays live between turns: each turn builds the step's
// agent, restores the step's committed conversation from the workflow-run
// substrate (its state directory `runs/<runId>/steps/<stepId>/state/`, a
// bucket-sharded WAL plus a periodic checkpoint, beside the run's event log),
// runs one turn and closes the agent, and the turn's settle commits the
// conversation once the turn settles.
//
// Harness choice (in-process run-loop). A respawn IS a second
// `runWorkflowChild` invocation against the SAME on-disk substrate. The
// in-process harness models exactly that, deterministically. Its own build
// opens a durable conversation store for the invocation
// (`createDurableConversationStore` with an invocation lifetime), restores it
// from the substrate before the agent is built, and binds the turn's
// conversation to that store with `createStoreStepConversation`, whose
// `settle` commits it. This build is not `createSidecarStepBuildEnv`: the
// step-storage and full-lifecycle tests cover that function. The step
// invoker takes the same per-turn path a spawned child takes, minus the OS
// process boundary whose kill timing would only add nondeterminism to the
// durability assertion.
//
// The spy agent is storage-aware: it loads its prior turns from
// `env.storage` at build (exactly as a real reactor does via
// `contextStore.load()`), appends each inbound message, and writes the
// turns back through `env.storage`. The reply echoes the running
// transcript, so a reply reflecting a PRIOR message is the load-bearing
// proof of continuity. After respawn the rebuilt spy's prior turns come
// only from the substrate restore -- there is no in-memory carry-over
// across turns or across the two `runWorkflowChild` invocations.

import { describe, test, expect } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { type } from "arktype";

import { generateKeyPair } from "@intx/crypto";
import { base64Encode, hexEncode } from "@intx/types";
import { waitUntil } from "@intx/types/testing";
import {
  computeLiveDefinitionHash,
  createTerminalChildHandle,
  unavailableActionCredentials,
  type StepInvokeRequest,
  type WorkflowDefinition,
} from "@intx/workflow";
import {
  createDefaultDirectorRegistry,
  type Agent,
  type AgentDefinition,
  type BaseEnv,
  type SendResult,
} from "@intx/agent";
import { createSSHSignature } from "@intx/crypto";
import type { KeyPair } from "@intx/types/key-pair";
import type { ConversationTurn } from "@intx/types/conversation";
import type { InboundMessage, Mail } from "@intx/types/mail-transport";
import type { InferenceSource } from "@intx/types/inference-config";
import type {
  RepoId,
  RepoStore,
  WorkflowRunWorkflowProcessPrincipal,
} from "@intx/hub-sessions";
import {
  createRepoStore,
  workflowRunKindHandler,
  WORKFLOW_RUN_GITIGNORE_PATH,
} from "@intx/hub-sessions";
import { assembleMessage, assembleSignedContent } from "@intx/mime";
import {
  createMemoryFrameStream,
  createMemoryNdjsonStream,
  sendAuthoritySet,
  waitForUpstreamPayload,
} from "@intx/workflow-host/testing";
import {
  createControlChannelSender,
  createWorkflowStepInvoker,
  generateChannelId,
  generateHmacKey,
  loadWorkflowDefinitionFromClosure,
  parseSpawnTimeEnv,
  runWorkflowChild,
  discoverInFlightRuns,
  createDurableConversationStore,
  createStoreStepConversation,
  createWorkflowRunRepoStore,
  readStepState,
  type ChildStepInvoker,
  type RunWorkflowChildBindings,
  type StepBuild,
} from "@intx/workflow-host";
import { openNodeWorkflowClosure } from "@intx/workflow-host/node";
import { stepPlaceKey } from "@intx/types/step-place";

import {
  createNodeStorageRuntime,
  createIsogitStorage,
} from "@intx/storage-isogit/node";
const DEPLOYMENT_ID = "run_durability-deployment";
const STEP_ID = "step-1";
const MAILBOX = "durability-deployment@example.com";
const WORKFLOW_RUN_REF = "refs/heads/main";

const STUB_SOURCE: InferenceSource = {
  id: "anthropic:stub",
  provider: "anthropic",
  baseURL: "https://api.anthropic.com",
  credentialId: "sk-stub",
  model: "stub-model",
};

// Build the minimal decoded `Mail` for a plain-text body: a single
// `text/plain` part whose decoded text is inlined (its `ref` is never read
// for text parts). This is the shape a `trigger.fire` control-frame payload
// now carries.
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

// The step-invoker forwarder reads only `.type` off each stream item.
type StreamEvent = Agent["stream"] extends () => AsyncIterable<infer E>
  ? E
  : never;

function stubStreamEvent(): StreamEvent {
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub event; only `type` is read by the forwarder
  return {
    type: "inference.start",
    seq: 1,
    data: {},
  } as unknown as StreamEvent;
}

const TurnShape = type({
  role: "string",
  content: type({ type: "string", "text?": "string" }).array(),
});

/**
 * Reconstruct the durable conversation from the two-tier substrate layout
 * (checkpoint + WAL) in the step's committed state directory and return the
 * user-turn texts. Goes through the production `readStepState` so the test
 * reads the conversation the same way each turn's restore does -- not
 * by re-deriving the WAL fold independently. Validating each turn at the read boundary keeps the
 * test honest about the on-disk shape without an unchecked `as`.
 */
async function readSnapshotUserTexts(args: {
  substrate: RepoStore;
  workflowRunRepoId: RepoId;
  principal: WorkflowRunWorkflowProcessPrincipal;
}): Promise<string[]> {
  const reconstructed = await readStepState({
    ...args,
    workflowRunRef: WORKFLOW_RUN_REF,
    runId: DEPLOYMENT_ID,
    stepId: STEP_ID,
  });
  if (reconstructed === null) return [];
  const texts: string[] = [];
  for (const rawTurn of reconstructed.turns) {
    const turn = TurnShape(rawTurn);
    if (turn instanceof type.errors) {
      throw new Error(`reconstructed turn failed validation: ${turn.summary}`);
    }
    if (turn.role !== "user") continue;
    for (const block of turn.content) {
      texts.push(block.text ?? "");
    }
  }
  return texts;
}

function assembleConversationMessage(to: string, text: string): Uint8Array {
  const signedContent = assembleSignedContent({ kind: "conversation", text });
  return assembleMessage(
    {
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
    },
    signedContent,
    new Uint8Array([0]),
  );
}

async function seedProcessingEntry(
  runRepoDir: string,
  opts: { messageId: string; receivedAt: number; text: string },
): Promise<void> {
  const dir = path.join(
    runRepoDir,
    "addresses",
    encodeURIComponent(MAILBOX),
    "processing",
  );
  await fs.mkdir(dir, { recursive: true });
  const rawMessage = assembleConversationMessage(MAILBOX, opts.text);
  const envelope = {
    messageId: opts.messageId,
    receivedAt: opts.receivedAt,
    address: MAILBOX,
    rawMessage: base64Encode(rawMessage),
  };
  await fs.writeFile(
    path.join(dir, `${String(opts.receivedAt)}-${opts.messageId}.json`),
    JSON.stringify(envelope),
  );
}

// The one-step workflow definition this test deploys. Source-ref is the only
// deploy lineage, so it is materialized as a code closure the child evaluates
// and re-verifies against `DEFINITION_HASH` at the load boundary; the approved
// hash the spawn env carries is the project-then-hash of the live definition
// the closure evaluates to (`computeLiveDefinitionHash`), not a placeholder.
const ONE_STEP_WORKFLOW_DEFINITION = {
  id: "durability-workflow",
  triggers: [{ type: "manual" }],
  steps: {
    [STEP_ID]: {
      kind: "step",
      id: STEP_ID,
      agent: {
        id: "step-agent",
        systemPrompt: "step agent",
        toolFactories: [],
        capabilities: [],
        inference: { sources: [{ provider: "anthropic", model: "stub" }] },
      },
      input: { from: "trigger.payload" },
      drainBehavior: "cancel",
    },
  },
  stepOrder: [STEP_ID],
};

/**
 * Materialize the source-ref workflow-definition closure on disk and return
 * the hub-approved wire hash the closure evaluates to (project-then-hash via
 * `computeLiveDefinitionHash`). The child evaluates this closure at
 * `CLOSURE_PACKAGE_DIR` and re-verifies the recompute against `DEFINITION_HASH`.
 * The closure dir is stable across the respawn (it models the sidecar's
 * persistent materialization), so both the initial spawn and the respawn read
 * the same bytes.
 */
async function materializeClosure(
  packageDir: string,
): Promise<{ approvedHash: string; definition: WorkflowDefinition }> {
  await fs.mkdir(packageDir, { recursive: true });
  await fs.writeFile(
    path.join(packageDir, "package.json"),
    JSON.stringify({
      name: "@fixture/durability",
      version: "1.0.0",
      interchange: { workflow: "workflow.mjs" },
    }),
    "utf8",
  );
  await fs.writeFile(
    path.join(packageDir, "workflow.mjs"),
    `export const workflow = ${JSON.stringify(ONE_STEP_WORKFLOW_DEFINITION)};\n`,
    "utf8",
  );
  const live = await loadWorkflowDefinitionFromClosure({
    closure: await openNodeWorkflowClosure(packageDir),
  });
  return {
    approvedHash: await computeLiveDefinitionHash(live),
    definition: live,
  };
}

/**
 * Storage-aware spy agent. Mirrors a real reactor's storage contract:
 * loads prior turns from `env.storage` at build (the restore path feeds
 * these), records each inbound message as a user turn, persists the
 * turns back through `env.storage.writeTurns` + `commit`, and replies
 * with the running transcript so continuity is observable. After respawn
 * the rebuilt spy's prior turns come ONLY from the substrate restore.
 */
function buildStorageAwareSpyAgentFactory(): {
  agentFactory: <EnvReq extends BaseEnv>(
    def: AgentDefinition<EnvReq>,
    env: EnvReq,
  ) => Promise<Agent>;
  builds: () => number;
  replies: () => string[];
} {
  let builds = 0;
  const replies: string[] = [];
  const agentFactory = async <EnvReq extends BaseEnv>(
    _def: AgentDefinition<EnvReq>,
    env: EnvReq,
  ): Promise<Agent> => {
    builds += 1;
    const storage = env.storage;
    let endStream: () => void = () => undefined;
    const streamEnded = new Promise<void>((resolve) => {
      endStream = resolve;
    });
    // Load prior turns at build -- exactly the restore-on-build path.
    const loaded = await storage.load();
    const turns: ConversationTurn[] = [...loaded.turns];
    const agent: Agent = {
      async send(content): Promise<SendResult> {
        // A mail-derived input reaches `agent.send` as an `InboundMessage`; its
        // `content` carries the conversation text (absent for an
        // attachments-only message). A plain string arrives verbatim.
        const text =
          typeof content === "string" ? content : (content.content ?? "");
        turns.push({
          role: "user",
          content: [{ type: "text", text }],
          timestamp: 0,
        });
        const transcript = turns
          .filter((t) => t.role === "user")
          .map((t) =>
            t.content.map((c) => (c.type === "text" ? c.text : "")).join(""),
          )
          .join("|");
        const reply = `reply:${transcript}`;
        replies.push(reply);
        const assistant: ConversationTurn = {
          role: "assistant",
          content: [{ type: "text", text: reply }],
          model: STUB_SOURCE.model,
          timestamp: 0,
        };
        turns.push(assistant);
        // Persist the running history so the run-boundary mirror reads
        // the latest turns from the local store, exactly as a reactor
        // checkpoint would leave them.
        await storage.writeTurns(turns);
        await storage.writeMetadata({
          pendingOperations: [],
          tokenUsage: {
            input: 0,
            output: 0,
            cacheRead: 0,
            cacheWrite: 0,
            thinking: 0,
          },
        });
        await storage.commit({ message: "spy turn" });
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
        // One inert event so the step-invoker's forwarder has something
        // to read; the loop ends only when `close()` resolves the
        // stream.
        yield stubStreamEvent();
        await streamEnded;
      },
      deliver(_message: InboundMessage) {
        throw new Error("spy deliver() unused");
      },
      async close() {
        endStream();
      },
      setSource() {
        throw new Error("spy setSource() unused");
      },
      async history() {
        return turns;
      },
      async checkpoints() {
        return [];
      },
      async readAt() {
        return [];
      },
      // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub; the spy path never reads blobReader
      blobReader: {} as Agent["blobReader"],
    };
    return agent;
  };
  return { agentFactory, builds: () => builds, replies: () => [...replies] };
}

interface ChildHandles {
  supervisorSender: ReturnType<typeof createControlChannelSender>;
  supervisorToChild: ReturnType<typeof createMemoryNdjsonStream>;
  childToSupervisor: ReturnType<typeof createMemoryNdjsonStream>;
  runPromise: Promise<Awaited<ReturnType<typeof runWorkflowChild>>>;
  builds: () => number;
  replies: () => string[];
}

describe("single-step conversation durability across respawn (Phase 4.5)", () => {
  test("each turn restores the step's conversation from the substrate, also after respawn", async () => {
    const baseDir = await fs.mkdtemp(
      path.join(os.tmpdir(), "conversation-durability-"),
    );
    const signingKey: KeyPair = await generateKeyPair();
    const supervisorKeyPair = await generateKeyPair();

    const workflowRunRepoId: RepoId = {
      kind: "workflow-run",
      id: DEPLOYMENT_ID,
    };
    const principal: WorkflowRunWorkflowProcessPrincipal = {
      kind: "workflow-process",
      anchorRunId: DEPLOYMENT_ID,
    };

    const substrate = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: baseDir,
      signingKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: () => ({ allowed: true }),
    });

    // Genesis the workflow-run repo the runtime commits its event log and
    // durable conversation state to.
    await substrate.writeTree(
      { kind: "hub" },
      workflowRunRepoId,
      WORKFLOW_RUN_REF,
      {
        files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
        message: "genesis",
      },
    );

    // Source-ref is the only deploy lineage: the child evaluates a materialized
    // closure and re-verifies it against DEFINITION_HASH at the load boundary.
    // The closure dir is stable across the respawn (it models the sidecar's
    // persistent materialization); the workflow-asset repo is not read here.
    const closurePackageDir = path.join(baseDir, "workflow-closure");
    const { approvedHash: definitionHash, definition } =
      await materializeClosure(closurePackageDir);

    const runRepoDir = substrate.getRepoDir(workflowRunRepoId);
    await seedProcessingEntry(runRepoDir, {
      messageId: "msg-1",
      receivedAt: 1,
      text: "alpha",
    });
    await seedProcessingEntry(runRepoDir, {
      messageId: "msg-2",
      receivedAt: 2,
      text: "bravo",
    });
    await seedProcessingEntry(runRepoDir, {
      messageId: "msg-3",
      receivedAt: 3,
      text: "charlie",
    });

    const conversationSigner = (payload: string): Promise<string> =>
      Promise.resolve(
        createSSHSignature(
          payload,
          signingKey.privateKey,
          signingKey.publicKey,
        ),
      );

    // Build a child against the shared substrate. Each call models one
    // process lifetime. No store outlives a turn: each turn opens the step's
    // durable store for its invocation and restores it from the substrate.
    //
    // `localDataDir` is the root of the child's LOCAL conversation isogit
    // stores. The respawn case points it at a FRESH dir to model a
    // fresh-process / fresh-container respawn where the local stores are
    // GONE and the only surviving conversation state is in the shared
    // workflow-run substrate. That makes the substrate restore the SOLE
    // possible source of continuity.
    //
    // `topLevelRunId` is the run that the child's one trigger starts. Every
    // turn files the step's state under DEPLOYMENT_ID, so the turns of the
    // different children continue one conversation.
    const startChild = (
      childKeyPair: KeyPair,
      localDataDir: string,
      topLevelRunId: string,
    ): ChildHandles => {
      const channelId = generateChannelId();
      const hmacKey = generateHmacKey();
      const supervisorToChild = createMemoryNdjsonStream();
      const childToSupervisor = createMemoryNdjsonStream();
      const eventStream = createMemoryFrameStream();

      const { agentFactory, builds, replies } =
        buildStorageAwareSpyAgentFactory();

      const buildEnv = async (req: StepInvokeRequest): Promise<StepBuild> => {
        const { runId, stepId, attempt } = req.authzContext;
        if (
          runId === undefined ||
          stepId === undefined ||
          attempt === undefined
        ) {
          throw new Error("the runtime stamps every step invocation");
        }
        const store = await createDurableConversationStore({
          isogit: createIsogitStorage(createNodeStorageRuntime()),
          localStoreDir: path.join(
            localDataDir,
            "step-state",
            runId,
            String(attempt),
          ),
          signer: conversationSigner,
          substrate,
          workflowRunRepoId,
          workflowRunRef: WORKFLOW_RUN_REF,
          principal,
          runId: DEPLOYMENT_ID,
          stepId: stepPlaceKey(req.place),
          lifetime: {
            invocation: { runId, stepId, attempt },
          },
          mailboxAddress: MAILBOX,
        });
        await store.restoreFromSubstrate();
        return {
          env: {
            sources: [STUB_SOURCE],
            defaultSource: STUB_SOURCE.id,
            storage: store.storage,
            workdir: path.join(localDataDir, "workdir", runId),
            audit: store.storage,
            directors: createDefaultDirectorRegistry(),
            readCurrentMaterial: () => ({ secret: "test-secret" }),
          },
          conversation: createStoreStepConversation(store, () =>
            Promise.reject(new Error("the step replies by mail to no one")),
          ),
        };
      };

      const invokeStep: ChildStepInvoker = async (
        req,
        onEvent,
        authorize,
        _stepSources,
        _credentialWiring,
        mailPartReader,
      ) => {
        return createWorkflowStepInvoker({
          workflowAuthorize: authorize,
          buildEnv,
          agentFactory,
          onEvent: (event) => onEvent(event),
          mailPartReader,
        })(req);
      };

      const bindings: RunWorkflowChildBindings = {
        substrate,
        cleanupRunStorage: async () => undefined,
        workflowRunRepoId,
        workflowRunRef: WORKFLOW_RUN_REF,
        principal,
        topLevelRunId,
        invokeStep,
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
        ipcChildKeyPairFactory: () => Promise.resolve(childKeyPair),
      };

      const env = parseSpawnTimeEnv({
        IPC_CHANNEL_ID: channelId,
        IPC_HMAC_KEY: hexEncode(hmacKey),
        HOST_PUBKEY: hexEncode(supervisorKeyPair.publicKey),
        DEPLOYMENT_ID,
        DEFINITION_HASH: definitionHash,
        MAILBOX_ADDRESS: MAILBOX,
        // Source-ref: both the initial spawn and the respawn evaluate the same
        // stable closure dir; the respawn wipes only the child's local store.
        CLOSURE_PACKAGE_DIR: closurePackageDir,
      });

      const supervisorSender = createControlChannelSender({
        privateKeySeed: supervisorKeyPair.privateKey,
        channelId,
        writer: supervisorToChild.writer,
      });

      // The child reads the supervisor's `authority.set` before it resumes.
      const runPromise = sendAuthoritySet(supervisorSender, {
        snapshot: {
          steps: [
            {
              stepId: STEP_ID,
              grants: [],
              contentHash: "deadbeef",
            },
          ],
        },
      }).then(async () =>
        runWorkflowChild({
          env,
          definition,
          closure: await openNodeWorkflowClosure(env.closurePackageDir),
          controlReader: supervisorToChild.reader,
          controlWriter: childToSupervisor.writer,
          eventWriter: eventStream.writer,
          bindings,
        }),
      );

      return {
        supervisorSender,
        supervisorToChild,
        childToSupervisor,
        runPromise,
        builds,
        replies,
      };
    };

    // The child reports a run's end once that end is durable. Other frames
    // name the run earlier, such as the release it sends ahead of that write.
    const runEnded = (child: ReturnType<typeof startChild>, runId: string) =>
      waitForUpstreamPayload(
        child.childToSupervisor,
        "terminal.event",
        (payload) => payload.data.runId === runId,
      );

    const stopChild = async (child: ChildHandles, reason: string) => {
      await child.supervisorSender.send({
        type: "shutdown",
        data: { reason },
      });
      child.supervisorToChild.close();
      await child.runPromise;
    };

    // --- Children #1 and #2: two-turn conversation (local store under
    // baseDir) ---
    const child1 = startChild(await generateKeyPair(), baseDir, "run-1");
    await waitUntil(() => child1.childToSupervisor.flushed().length > 0);

    await child1.supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-1",
        mailIdentity: { deliveryKey: "mail-1" },
        receivedAt: 1,
        payload: textMail("alpha"),
      },
    });
    await runEnded(child1, "run-1");
    // One build for the turn: no agent stays live after it.
    expect(child1.builds()).toBe(1);
    await stopChild(child1, "next mail");

    const child2 = startChild(await generateKeyPair(), baseDir, "run-2");
    await waitUntil(() => child2.childToSupervisor.flushed().length > 0);

    await child2.supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-2",
        mailIdentity: { deliveryKey: "mail-2" },
        receivedAt: 2,
        payload: textMail("bravo"),
      },
    });
    await runEnded(child2, "run-2");
    expect(child2.builds()).toBe(1);

    // The conversation was COMMITTED to the substrate in the step's state
    // directory (checkpoint + WAL), beside the run-event log. Reconstruct it
    // straight back from the workflow-run substrate's committed tree.
    const committedState = { substrate, workflowRunRepoId, principal };
    const afterChild1 = await readSnapshotUserTexts(committedState);
    expect(afterChild1).toEqual(["alpha", "bravo"]);

    // Tear down child #2 (the respawn). Both runs reached a terminal
    // event, so the substrate carries no in-flight run.
    await stopChild(child2, "respawn");

    // Consistency of restore ordering vs discoverInFlightRuns: after a
    // clean teardown every run is terminal, so discovery finds none --
    // the conversation restore is orthogonal to run resume and does not
    // double-apply against a resumed run's event-log replay.
    const runtimeRepoStore = createWorkflowRunRepoStore({
      substrate,
      repoId: workflowRunRepoId,
      principal,
      ref: WORKFLOW_RUN_REF,
    });
    const discovered = await discoverInFlightRuns({
      substrate,
      repoId: workflowRunRepoId,
      runtimeRepoStore,
    });
    expect(discovered.map((d) => d.runId).sort()).toEqual([]);

    // --- Child #3: FRESH-CONTAINER respawn ---
    //
    // The respawn points its LOCAL conversation store at a brand-new dir,
    // modelling a recycle onto a different host (or a containerized child
    // with an ephemeral local FS): the in-host local isogit store is GONE.
    // The shared workflow-run substrate is the only surviving conversation
    // state, so any post-respawn continuity can come ONLY from the
    // substrate restore -- not from a local store masking it.
    const freshLocalDataDir = await fs.mkdtemp(
      path.join(os.tmpdir(), "conversation-durability-respawn-"),
    );

    const child3 = startChild(
      await generateKeyPair(),
      freshLocalDataDir,
      "run-3",
    );
    await waitUntil(() => child3.childToSupervisor.flushed().length > 0);

    await child3.supervisorSender.send({
      type: "trigger.fire",
      data: {
        runId: "run-3",
        mailIdentity: { deliveryKey: "mail-3" },
        receivedAt: 3,
        payload: textMail("charlie"),
      },
    });
    await runEnded(child3, "run-3");

    // The respawned child built the step's agent once, for its one turn.
    expect(child3.builds()).toBe(1);

    // THE durability dividend, now proven LOAD-BEARING: the post-respawn
    // transcript in the substrate reflects the PRE-respawn conversation
    // (alpha, bravo) plus the new message (charlie). The respawn's local
    // store started EMPTY (fresh dir), so the rebuilt agent's only
    // possible source for alpha+bravo is the substrate restore. If the
    // substrate restore were broken, the rebuilt agent would have loaded
    // zero prior turns, appended only charlie, and mirrored ["charlie"]
    // back -- overwriting the prior snapshot -- and this would read just
    // ["charlie"]. Reading the full transcript proves the substrate
    // restore reconstructed the conversation with no local-store fallback.
    const afterRespawn = await readSnapshotUserTexts(committedState);
    expect(afterRespawn).toEqual(["alpha", "bravo", "charlie"]);

    // The turn's store restored the prior conversation into the fresh local
    // store, so the step's agent loaded it there: its reply names every
    // earlier body.
    expect(child3.replies()).toEqual(["reply:alpha|bravo|charlie"]);

    await stopChild(child3, "done");

    await fs.rm(baseDir, { recursive: true, force: true });
    await fs.rm(freshLocalDataDir, { recursive: true, force: true });
  });
});
