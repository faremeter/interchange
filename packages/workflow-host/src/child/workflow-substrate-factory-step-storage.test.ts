// Per-step scratch keying for `createSidecarStepBuildEnv` (#3 leak fix).
//
// `stepStorageRoot` rooted every step invocation's workspace + tool
// scratch under the per-message `runId`, and nothing ever reclaimed it,
// so a long-lived deployment's `workflow-step-state/` grew without
// bound. The fix keys the warm single-step agent's scratch STABLY per
// agent (so the cached agent reuses one workspace across runs and the
// warm case is bounded to one dir per agent) while the cold/multi-step
// path keeps its per-run keying (reclaimed at run completion / undeploy
// elsewhere).
//
// These tests pin the keying directly off the production `buildEnv` the
// substrate factory wires:
//   - WARM (`durableConversation` present): two different runIds produce
//     the SAME `env.workdir`, and a file written for run-1 is visible in
//     the env built for run-2 -- the workspace-continuity the stable key
//     buys.
//   - COLD (no `durableConversation`): two different runIds produce
//     DIFFERENT `env.workdir`s, each under that run's subtree -- the
//     per-run keying the run-completion cleanup reclaims.
//
// The cold path also backs each invocation's `ContextStore` with the step's
// committed state in the workflow-run substrate, under the deployment's
// top-level run at the key of the step's place: it restores that state on a
// fresh host, the build's conversation commits the turn, and another
// invocation (a retried attempt, or a later run of the same place) starts
// over rather than continuing an earlier invocation's conversation.

import { afterAll, describe, test, expect } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import type {
  AuditStore,
  BlobReader,
  ContextStore,
  InferenceSource,
  Mail,
  OutboundMessage,
  PendingOperation,
  ToolCall,
} from "@intx/types/runtime";
import type { MailSigner } from "@intx/types/mail-signer";
import type { RuntimeCapabilities } from "@intx/types/runtime-capabilities";
import { generateKeyPair } from "@intx/crypto";
import {
  createRepoStore,
  workflowRunKindHandler,
  workflowRunStepSeedPath,
  workflowRunStepStatePrefix,
  WORKFLOW_RUN_GITIGNORE_PATH,
  type RepoId,
  type RepoStore,
  type WorkflowRunWorkflowProcessPrincipal,
} from "@intx/hub-sessions";
import { createBuiltinRegistry } from "@intx/inference/providers";
import {
  createDefaultDirectorRegistry,
  type Agent,
  type BaseEnv,
  type SendResult,
} from "@intx/agent";
import {
  createDurableConversationStore,
  createWorkflowStepInvoker,
  readStepState,
  type ChildOutboundMailBridge,
  type DurableConversationRegistry,
  type SourcesSnapshotRef,
  type StepBuild,
} from "@intx/workflow-host";
import {
  scopedStepId,
  type StepInvokeRequest,
  unavailableMailSigner,
  type WorkflowAuthorizeFn,
} from "@intx/workflow";

import {
  createSidecarStepBuildEnv,
  type SidecarStepBuildEnvDeps,
} from "./substrate-factory";
import { createMailboxWatchRegistry } from "./mailbox-watch-registry";
import type { SupervisorBackedTransportInbound } from "./supervisor-backed-transport";

const STEP_ID = "step-1";
// The run the deployment mailbox names, under which every step's state lives.
const TOP_LEVEL_RUN_ID = "run_deployment-keying";
const WORKFLOW_RUN_REPO_ID: RepoId = {
  kind: "workflow-run",
  id: "deployment-keying",
};
const WORKFLOW_RUN_REF = "refs/heads/main";
const PRINCIPAL: WorkflowRunWorkflowProcessPrincipal = {
  kind: "workflow-process",
  anchorRunId: WORKFLOW_RUN_REPO_ID.id,
};
const ZERO_USAGE = {
  input: 0,
  output: 0,
  cacheRead: 0,
  cacheWrite: 0,
  thinking: 0,
};
const signer = (payload: string): Promise<string> =>
  Promise.resolve(`sig:${String(payload.length)}`);

/** A workflow-run substrate with the production kind handler validating every write. */
async function createSubstrate(dataDir: string): Promise<RepoStore> {
  const substrate = createRepoStore({
    dataDir: path.join(dataDir, "substrate"),
    signingKey: await generateKeyPair(),
    handlers: { "workflow-run": workflowRunKindHandler },
    authorize: () => ({ allowed: true }),
  });
  await substrate.writeTree(
    { kind: "hub" },
    WORKFLOW_RUN_REPO_ID,
    WORKFLOW_RUN_REF,
    { files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" }, message: "genesis" },
  );
  return substrate;
}

const SOURCE: InferenceSource = {
  id: STEP_ID,
  provider: "anthropic",
  baseURL: "https://api.anthropic.com",
  credentialId: "sk-keying",
  model: "claude-keying",
};

function stubOutboundMailBridge(): ChildOutboundMailBridge {
  return {
    submit: () => Promise.reject(new Error("unused in buildEnv keying test")),
    handleResult: () => undefined,
    cancelAll: () => undefined,
    pendingCount: 0,
  };
}

// buildEnv only hands the inbound surface to the transport; no test here
// calls a mailbox method.
function stubInbound(): SupervisorBackedTransportInbound {
  const unused = () => Promise.reject(new Error("unused in buildEnv test"));
  return {
    watchRegistry: createMailboxWatchRegistry(),
    mutationBridge: {
      submit: unused,
      handleResult: () => undefined,
      cancelAll: () => undefined,
      pendingCount: 0,
    },
    callBridge: {
      submit: unused,
      handleResult: () => undefined,
      cancelAll: () => undefined,
      pendingCount: 0,
    },
  };
}

// A warm `durableConversation` whose `acquire(stepId)` returns a storage
// the env builder files into `env.storage`. `buildEnv` never invokes the
// store's methods, so a structural double-cast stub is sufficient and is
// the documented test-stub escape hatch for a wide library interface.
function stubDurableConversationRegistry(): DurableConversationRegistry {
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- buildEnv only files `.storage` into the env; it never calls the store's methods, so a structural stub cannot be satisfied field-by-field
  const storage = {} as ContextStore & AuditStore;
  const store = {
    storage,
    mirrorToSubstrate: () => Promise.resolve(),
    restoreFromSubstrate: () => Promise.resolve(),
  };
  return {
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- the registry's full DurableConversationStore surface is not exercised by buildEnv
    acquire: () => Promise.resolve(store as never),
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- same: only `.storage` is read
    get: () => store as never,
  };
}

function buildDeps(opts: {
  dataDir: string;
  substrate: RepoStore;
  durableConversation?: DurableConversationRegistry;
  mailSigner?: MailSigner;
  outboundMailBridge?: ChildOutboundMailBridge;
}): SidecarStepBuildEnvDeps {
  return {
    dataDir: opts.dataDir,
    workflowRunRepoId: WORKFLOW_RUN_REPO_ID,
    substrate: opts.substrate,
    workflowRunRef: WORKFLOW_RUN_REF,
    principal: PRINCIPAL,
    signer,
    topLevelRunId: TOP_LEVEL_RUN_ID,
    mailboxAddress: `${TOP_LEVEL_RUN_ID}@example.com`,
    outboundMailBridge: opts.outboundMailBridge ?? stubOutboundMailBridge(),
    adapters: createBuiltinRegistry(),
    closurePackageDir: "/unused-closure",
    directors: createDefaultDirectorRegistry(),
    mailSigner: opts.mailSigner ?? unavailableMailSigner,
    inbound: stubInbound(),
    ...(opts.durableConversation !== undefined
      ? { durableConversation: opts.durableConversation }
      : {}),
  };
}

function sourcesRefFor(
  chain: InferenceSource[] = [SOURCE],
): SourcesSnapshotRef {
  return { current: { [STEP_ID]: chain } };
}

function requestForRun(runId: string, attempt = 1): StepInvokeRequest {
  return {
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- buildEnv reads only authzContext; the agent definition is never consulted here
    agent: { toolFactories: [] } as unknown as StepInvokeRequest["agent"],
    input: null,
    replyByMail: false,
    authzContext: { stepId: STEP_ID, runId, attempt },
    place: { stepPath: [STEP_ID] },
    signal: new AbortController().signal,
  };
}

const tempDirs: string[] = [];

afterAll(async () => {
  for (const dir of tempDirs.splice(0)) {
    await fs.rm(dir, { recursive: true, force: true });
  }
});

async function makeTempDir(): Promise<string> {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "sidecar-step-keying-"));
  tempDirs.push(dir);
  return dir;
}

describe("createSidecarStepBuildEnv per-step scratch keying", () => {
  test("warm path keys one stable workdir across runs and preserves files", async () => {
    const dataDir = await makeTempDir();
    const buildEnv = createSidecarStepBuildEnv(
      buildDeps({
        dataDir,
        substrate: await createSubstrate(dataDir),
        durableConversation: stubDurableConversationRegistry(),
      }),
    );

    const sourcesRef = sourcesRefFor();
    const { env: env1 } = await buildEnv(requestForRun("run-1"), sourcesRef);
    // A file the agent would write during run-1's turn.
    const marker = path.join(env1.workdir, "turn-1.txt");
    await fs.writeFile(marker, "carried");

    const { env: env2 } = await buildEnv(requestForRun("run-2"), sourcesRef);

    // Stable keying: a different runId resolves to the SAME workdir, so
    // the warm case is bounded to one dir per agent (not one-per-message)
    // and the workspace survives across runs/respawn.
    expect(env2.workdir).toBe(env1.workdir);
    // The warm workdir lives under the stable `warm/<stepId>/` sub-root,
    // never under any run's `runs/<runId>/` subtree.
    expect(env1.workdir).toContain(
      path.join("workflow-step-state", WORKFLOW_RUN_REPO_ID.id, "warm"),
    );
    expect(env1.workdir).not.toContain(path.join("runs", "run-1"));
    // Continuity: the file written in run-1 is visible in run-2's env.
    expect(
      await fs.readFile(path.join(env2.workdir, "turn-1.txt"), "utf8"),
    ).toBe("carried");
  });

  test("cold path keys a distinct per-run workdir under that run's subtree", async () => {
    const dataDir = await makeTempDir();
    const buildEnv = createSidecarStepBuildEnv(
      buildDeps({ dataDir, substrate: await createSubstrate(dataDir) }),
    );
    const sourcesRef = sourcesRefFor();

    const { env: env1 } = await buildEnv(requestForRun("run-1"), sourcesRef);
    const { env: env2 } = await buildEnv(requestForRun("run-2"), sourcesRef);

    // Per-run keying: each run gets its own workdir, rooted under that
    // run's `runs/<runId>/` subtree -- exactly what the run-completion
    // cleanup reclaims at run granularity.
    expect(env2.workdir).not.toBe(env1.workdir);
    expect(env1.workdir).toContain(
      path.join(
        "workflow-step-state",
        WORKFLOW_RUN_REPO_ID.id,
        "runs",
        "run-1",
      ),
    );
    expect(env2.workdir).toContain(path.join("runs", "run-2"));
    // The cold path never parks scratch under the warm sub-root.
    expect(env1.workdir).not.toContain(path.join("warm", STEP_ID));
  });

  test("feeds the reactor the whole failover chain with the head pinned as default", async () => {
    // The reactor resolves its initial source by `defaultSource` and fails
    // over forward across `sources`; the child must hand it the full ordered
    // chain, not just the active source, or cross-provider failover is lost.
    const failoverSource: InferenceSource = {
      id: "failover",
      provider: "openai",
      baseURL: "https://api.openai.com",
      credentialId: "sk-failover",
      model: "gpt-failover",
    };
    const chain = [SOURCE, failoverSource];
    const dataDir = await makeTempDir();
    const buildEnv = createSidecarStepBuildEnv(
      buildDeps({ dataDir, substrate: await createSubstrate(dataDir) }),
    );

    const { env } = await buildEnv(
      requestForRun("run-1"),
      sourcesRefFor(chain),
    );

    // The whole chain reaches the reactor, ordered, with element 0 as the
    // initial source.
    expect(env.sources).toEqual(chain);
    expect(env.defaultSource).toBe(SOURCE.id);
  });

  test("resolves sources from the mutable ref at build time", async () => {
    // The build reads the source table through the ref, so a rotation that
    // writes the ref before a build is reflected in the agent that build
    // constructs (the cold-window path; a warm already-built agent swaps
    // sources through the warm cache, not here).
    const dataDir = await makeTempDir();
    const buildEnv = createSidecarStepBuildEnv(
      buildDeps({ dataDir, substrate: await createSubstrate(dataDir) }),
    );
    const sourcesRef = sourcesRefFor();

    const { env: before } = await buildEnv(requestForRun("run-1"), sourcesRef);
    expect(before.sources).toEqual([SOURCE]);

    const rotated: InferenceSource = {
      id: "rotated",
      provider: "openai",
      baseURL: "https://api.openai.com",
      credentialId: "sk-rotated",
      model: "gpt-rotated",
    };
    sourcesRef.current = { [STEP_ID]: [rotated] };

    const { env: after } = await buildEnv(requestForRun("run-2"), sourcesRef);
    expect(after.sources).toEqual([rotated]);
    expect(after.defaultSource).toBe(rotated.id);
  });

  test("cold path refuses a place whose key is too long to name a state directory", async () => {
    const dataDir = await makeTempDir();
    const buildEnv = createSidecarStepBuildEnv(
      buildDeps({ dataDir, substrate: await createSubstrate(dataDir) }),
    );

    await expect(
      buildEnv(
        {
          ...requestForRun("run-1"),
          place: { stepPath: ["c".repeat(130), "d".repeat(130), STEP_ID] },
        },
        sourcesRefFor(),
      ),
    ).rejects.toThrow("a step's state directory name is limited to 255 bytes");
  });

  test("a map iteration resolves the base step's source while keeping scratch scoped", async () => {
    // Deploy pins one source per base step, keyed by the base step id; a map
    // iteration runs under a scoped step id `<base>[<index>]`. The source
    // table holds only the base id, so without base resolution the build
    // would throw "no InferenceSource pinned". The scratch, by contrast,
    // stays keyed by the scoped id so concurrent iterations never collide.
    const dataDir = await makeTempDir();
    const buildEnv = createSidecarStepBuildEnv(
      buildDeps({ dataDir, substrate: await createSubstrate(dataDir) }),
    );
    const scopedId = scopedStepId(STEP_ID, 0);

    const scopedRequest: StepInvokeRequest = {
      // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- buildEnv reads only authzContext; the agent definition is never consulted here
      agent: { toolFactories: [] } as unknown as StepInvokeRequest["agent"],
      input: null,
      replyByMail: false,
      authzContext: { stepId: scopedId, runId: "run-1", attempt: 1 },
      place: { stepPath: [STEP_ID], mapIndex: 0 },
      signal: new AbortController().signal,
    };
    const { env } = await buildEnv(scopedRequest, sourcesRefFor());

    // The scoped iteration resolves the base step's pinned source.
    expect(env.sources).toEqual([SOURCE]);
    expect(env.defaultSource).toBe(SOURCE.id);
    // Per-iteration scratch stays keyed by the scoped id, not the base.
    expect(env.workdir).toContain(path.join("steps", scopedId));
  });
});

// A re-dispatchable ask-rail approval gate always carries a `suspendedCall`
// (the call to re-run on approval). An async-tool pending marker uses the
// same `kind: "approval"` but never sets `suspendedCall`, and on resume the
// reactor clears its gate WITHOUT re-dispatching. The cold-path resume
// keying assertion must therefore find a `suspendedCall`-bearing op for the
// resumed correlationId, mirroring the reactor's own discriminator.
const SUSPENDED_CALL: ToolCall = {
  id: "call-1",
  name: "charge_card",
  arguments: { amount: 100 },
};

function approvalOp(
  correlationId: string,
  opts: { suspendedCall?: ToolCall } = {},
): PendingOperation {
  return {
    correlationId,
    kind: "approval",
    registeredAt: 0,
    gateId: `gate-${correlationId}`,
    turnId: `turn-${correlationId}`,
    gated: true,
    ...(opts.suspendedCall !== undefined
      ? { suspendedCall: opts.suspendedCall }
      : {}),
  };
}

/**
 * Commit a step's state for attempt 1 of the step in `runId` through the
 * production cold-path store, from a local store the env under test never
 * sees, so the env can only find it by restoring from the substrate.
 */
async function seedColdStore(
  substrate: RepoStore,
  runId: string,
  pendingOperations: PendingOperation[],
): Promise<void> {
  const store = await createDurableConversationStore({
    localStoreDir: await makeTempDir(),
    signer,
    substrate,
    workflowRunRepoId: WORKFLOW_RUN_REPO_ID,
    workflowRunRef: WORKFLOW_RUN_REF,
    principal: PRINCIPAL,
    runId: TOP_LEVEL_RUN_ID,
    stepId: STEP_ID,
    lifetime: {
      kind: "invocation",
      invocation: { runId, stepId: STEP_ID, attempt: 1 },
    },
    mailboxAddress: "agent@example.com",
  });
  await store.restoreFromSubstrate();
  await store.storage.writeMetadata({
    pendingOperations,
    tokenUsage: ZERO_USAGE,
  });
  await store.mirrorToSubstrate();
}

function approvalResumeRequest(
  runId: string,
  correlationId: string,
): StepInvokeRequest {
  return {
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- buildEnv reads only authzContext and resume; the agent definition is never consulted here
    agent: { toolFactories: [] } as unknown as StepInvokeRequest["agent"],
    input: null,
    replyByMail: false,
    authzContext: { stepId: STEP_ID, runId, attempt: 1 },
    place: { stepPath: [STEP_ID] },
    resume: {
      correlationId,
      decision: { outcome: "approved" },
      kind: "approval",
    },
    signal: new AbortController().signal,
  };
}

function isRuntimeCapabilities(value: unknown): value is RuntimeCapabilities {
  return (
    typeof value === "object" &&
    value !== null &&
    "resolve" in value &&
    typeof value.resolve === "function"
  );
}

describe("createSidecarStepBuildEnv capabilities", () => {
  test("a step tool resolves the child's mail signer as mail.signer", async () => {
    const dataDir = await makeTempDir();
    const mailSigner: MailSigner = {
      compose: () => Promise.reject(new Error("not composed in this test")),
    };
    const buildEnv = createSidecarStepBuildEnv(
      buildDeps({
        dataDir,
        substrate: await createSubstrate(dataDir),
        durableConversation: stubDurableConversationRegistry(),
        mailSigner,
      }),
    );

    const { env } = await buildEnv(requestForRun("run-1"), sourcesRefFor());

    // A tool reads `capabilities` from its own env type; StepEnvBase does
    // not declare it, so narrow it here.
    const capabilities = "capabilities" in env ? env.capabilities : undefined;
    if (!isRuntimeCapabilities(capabilities)) {
      throw new Error("the step env carries no capabilities");
    }
    expect(capabilities.resolve("mail.signer")).toBe(mailSigner);
  });
});

describe("createSidecarStepBuildEnv cold-path approval-resume keying", () => {
  test("rejects a resume whose matching pending op carries no suspendedCall", async () => {
    const dataDir = await makeTempDir();
    const substrate = await createSubstrate(dataDir);
    // A pending op that matches the correlationId but is not a
    // re-dispatchable gate (no suspendedCall) -- an async-tool marker, not
    // the ask-rail approval the resume must find.
    await seedColdStore(substrate, "run-1", [approvalOp("corr-1")]);
    const buildEnv = createSidecarStepBuildEnv(
      buildDeps({ dataDir, substrate }),
    );

    await expect(
      buildEnv(approvalResumeRequest("run-1", "corr-1"), sourcesRefFor()),
    ).rejects.toThrow(/keying violation/);
  });

  test("accepts a resume that finds a suspendedCall-bearing approval gate", async () => {
    const dataDir = await makeTempDir();
    const substrate = await createSubstrate(dataDir);
    await seedColdStore(substrate, "run-1", [
      approvalOp("corr-1", { suspendedCall: SUSPENDED_CALL }),
    ]);
    const buildEnv = createSidecarStepBuildEnv(
      buildDeps({ dataDir, substrate }),
    );

    const { env } = await buildEnv(
      approvalResumeRequest("run-1", "corr-1"),
      sourcesRefFor(),
    );

    expect(env.workdir).toContain(path.join("runs", "run-1"));
  });

  test("rejects a resume whose correlationId has no pending op at all", async () => {
    const dataDir = await makeTempDir();
    const substrate = await createSubstrate(dataDir);
    // A real gate exists, but for a different correlationId: the resumed
    // correlationId finds nothing -- the wrong-attempt forever-hang guard.
    await seedColdStore(substrate, "run-1", [
      approvalOp("other", { suspendedCall: SUSPENDED_CALL }),
    ]);
    const buildEnv = createSidecarStepBuildEnv(
      buildDeps({ dataDir, substrate }),
    );

    await expect(
      buildEnv(approvalResumeRequest("run-1", "corr-1"), sourcesRefFor()),
    ).rejects.toThrow(/keying violation/);
  });
});

describe("createSidecarStepBuildEnv cold-path step state", () => {
  const turn = (text: string) => ({
    role: "user" as const,
    content: [{ type: "text" as const, text }],
    timestamp: 1,
  });

  /** One host: its own local data dir over the shared workflow-run substrate. */
  async function host(substrate: RepoStore) {
    return createSidecarStepBuildEnv(
      buildDeps({ dataDir: await makeTempDir(), substrate }),
    );
  }

  async function takeTurn(build: StepBuild, turns: ReturnType<typeof turn>[]) {
    if (build.conversation === undefined) {
      throw new Error("a cold step build returns its conversation");
    }
    await build.env.storage.writeTurns(turns);
    await build.env.storage.commit({ message: "turn" });
    await build.conversation.settle();
  }

  test("a replacement host restores the conversation the last turn committed", async () => {
    const substrate = await createSubstrate(await makeTempDir());
    const first = await (
      await host(substrate)
    )(requestForRun("run-1"), sourcesRefFor());
    await takeTurn(first, [turn("first")]);

    const committed = await readStepState({
      substrate,
      workflowRunRepoId: WORKFLOW_RUN_REPO_ID,
      workflowRunRef: WORKFLOW_RUN_REF,
      principal: PRINCIPAL,
      runId: TOP_LEVEL_RUN_ID,
      stepId: STEP_ID,
    });
    expect(committed?.turns).toEqual([turn("first")]);
    expect(committed?.invocation).toEqual({
      runId: "run-1",
      stepId: STEP_ID,
      attempt: 1,
    });

    const replacement = await (
      await host(substrate)
    )(requestForRun("run-1"), sourcesRefFor());
    expect((await replacement.env.storage.load()).turns).toEqual([
      turn("first"),
    ]);
  });

  test("a retried attempt starts over and replaces the earlier attempt's state", async () => {
    const substrate = await createSubstrate(await makeTempDir());
    const buildEnv = await host(substrate);
    await takeTurn(await buildEnv(requestForRun("run-1", 1), sourcesRefFor()), [
      turn("attempt one"),
    ]);

    const retry = await buildEnv(requestForRun("run-1", 2), sourcesRefFor());
    expect((await retry.env.storage.load()).turns).toEqual([]);
    await takeTurn(retry, [turn("attempt two")]);

    const committed = await readStepState({
      substrate,
      workflowRunRepoId: WORKFLOW_RUN_REPO_ID,
      workflowRunRef: WORKFLOW_RUN_REF,
      principal: PRINCIPAL,
      runId: TOP_LEVEL_RUN_ID,
      stepId: STEP_ID,
    });
    expect(committed?.turns).toEqual([turn("attempt two")]);
    expect(committed?.invocation).toEqual({
      runId: "run-1",
      stepId: STEP_ID,
      attempt: 2,
    });
    await expect(
      buildEnv(requestForRun("run-1", 1), sourcesRefFor()),
    ).rejects.toThrow(/later than attempt 1/);
  });

  /** An invocation of the step at `stepPath` in the run `runId`. */
  function placedRequest(
    runId: string,
    stepPath: string[],
    attempt = 1,
  ): StepInvokeRequest {
    return { ...requestForRun(runId, attempt), place: { stepPath } };
  }

  function readKey(substrate: RepoStore, runId: string, key: string) {
    return readStepState({
      substrate,
      workflowRunRepoId: WORKFLOW_RUN_REPO_ID,
      workflowRunRef: WORKFLOW_RUN_REF,
      principal: PRINCIPAL,
      runId,
      stepId: key,
    });
  }

  async function writeSeed(
    substrate: RepoStore,
    key: string,
    turns: ReturnType<typeof turn>[],
  ): Promise<void> {
    const seedPath = workflowRunStepSeedPath(TOP_LEVEL_RUN_ID, key);
    await substrate.writeTreePreservingPrefix(
      { kind: "hub" },
      WORKFLOW_RUN_REPO_ID,
      WORKFLOW_RUN_REF,
      {
        preservePrefix: seedPath.slice(0, seedPath.lastIndexOf("/") + 1),
        merge: async () => ({
          [seedPath]: JSON.stringify({
            version: 1,
            turns,
            tokenUsage: ZERO_USAGE,
            connectorState: null,
          }),
        }),
        message: "seed step",
      },
    );
  }

  test.each([
    ["a loop body", ["loop", STEP_ID]],
    ["an onTrigger body", ["section", STEP_ID]],
    ["a childWorkflow child", ["child", STEP_ID]],
  ])(
    "%s step files its state under the top-level run at its key",
    async (_, stepPath) => {
      const substrate = await createSubstrate(await makeTempDir());
      const build = await (
        await host(substrate)
      )(placedRequest("run-body-1", stepPath), sourcesRefFor());
      await takeTurn(build, [turn("body turn")]);

      const key = stepPath.join(".");
      expect((await readKey(substrate, TOP_LEVEL_RUN_ID, key))?.turns).toEqual([
        turn("body turn"),
      ]);
      expect(await readKey(substrate, "run-body-1", STEP_ID)).toBeNull();
      const reads = await substrate.openCommittedReads(
        PRINCIPAL,
        WORKFLOW_RUN_REPO_ID,
        WORKFLOW_RUN_REF,
      );
      const stateDir = workflowRunStepStatePrefix(TOP_LEVEL_RUN_ID, key);
      expect(stateDir).toBe(`runs/${TOP_LEVEL_RUN_ID}/steps/${key}/state/`);
      expect(
        (await reads?.listDir(`runs/${TOP_LEVEL_RUN_ID}/steps`))?.map(
          (entry) => entry.name,
        ),
      ).toEqual([key]);
      expect(await reads?.listDir("runs/run-body-1")).toEqual([]);
    },
  );

  test("a later invocation of the same place starts over from the seed", async () => {
    const substrate = await createSubstrate(await makeTempDir());
    const stepPath = ["section", STEP_ID];
    const key = stepPath.join(".");
    await writeSeed(substrate, key, [turn("seeded")]);
    const buildEnv = await host(substrate);

    const first = await buildEnv(
      placedRequest("run-body-1", stepPath),
      sourcesRefFor(),
    );
    expect((await first.env.storage.load()).turns).toEqual([turn("seeded")]);
    await takeTurn(first, [turn("seeded"), turn("first event")]);

    const second = await buildEnv(
      placedRequest("run-body-2", stepPath),
      sourcesRefFor(),
    );
    expect((await second.env.storage.load()).turns).toEqual([turn("seeded")]);
    await takeTurn(second, [turn("seeded"), turn("second event")]);

    const committed = await readKey(substrate, TOP_LEVEL_RUN_ID, key);
    expect(committed?.turns).toEqual([turn("seeded"), turn("second event")]);
    expect(committed?.invocation).toEqual({
      runId: "run-body-2",
      stepId: STEP_ID,
      attempt: 1,
    });
  });

  test("a top-level map item files its state under its scoped key", async () => {
    const substrate = await createSubstrate(await makeTempDir());
    const itemId = scopedStepId(STEP_ID, 0);
    const request: StepInvokeRequest = {
      ...requestForRun(TOP_LEVEL_RUN_ID),
      authzContext: { stepId: itemId, runId: TOP_LEVEL_RUN_ID, attempt: 1 },
      place: { stepPath: [STEP_ID], mapIndex: 0 },
    };
    const build = await (await host(substrate))(request, sourcesRefFor());
    await takeTurn(build, [turn("item turn")]);

    const reads = await substrate.openCommittedReads(
      PRINCIPAL,
      WORKFLOW_RUN_REPO_ID,
      WORKFLOW_RUN_REF,
    );
    expect(
      (await reads?.listDir(`runs/${TOP_LEVEL_RUN_ID}/steps`))?.map(
        (entry) => entry.name,
      ),
    ).toEqual(["step-1%5B0%5D"]);
    const committed = await readKey(substrate, TOP_LEVEL_RUN_ID, itemId);
    expect(committed?.turns).toEqual([turn("item turn")]);
    expect(committed?.invocation).toEqual({
      runId: TOP_LEVEL_RUN_ID,
      stepId: "step-1[0]",
      attempt: 1,
    });
  });

  test("an invocation keeps its own crashed turn but not another invocation's", async () => {
    const substrate = await createSubstrate(await makeTempDir());
    const stepPath = ["section", STEP_ID];
    const key = stepPath.join(".");
    const sameHost = await host(substrate);

    await takeTurn(
      await sameHost(placedRequest("run-body-1", stepPath), sourcesRefFor()),
      [turn("body one")],
    );

    // Body run 2 commits its turn to its local store, then the host dies
    // before the settle commits it to the repo.
    const crashed = await sameHost(
      placedRequest("run-body-2", stepPath),
      sourcesRefFor(),
    );
    expect((await crashed.env.storage.load()).turns).toEqual([]);
    await crashed.env.storage.writeTurns([turn("body two")]);
    await crashed.env.storage.commit({ message: "turn" });

    const rebuilt = await sameHost(
      placedRequest("run-body-2", stepPath),
      sourcesRefFor(),
    );
    expect((await rebuilt.env.storage.load()).turns).toEqual([
      turn("body two"),
    ]);
    if (rebuilt.conversation === undefined) {
      throw new Error("a cold step build returns its conversation");
    }
    await rebuilt.conversation.settle();
    const committed = await readKey(substrate, TOP_LEVEL_RUN_ID, key);
    expect(committed?.turns).toEqual([turn("body two")]);
    expect(committed?.invocation).toEqual({
      runId: "run-body-2",
      stepId: STEP_ID,
      attempt: 1,
    });

    const replacement = await (
      await host(substrate)
    )(placedRequest("run-body-1", stepPath), sourcesRefFor());
    expect((await replacement.env.storage.load()).turns).toEqual([]);
  });

  test("state stamped with a bare attempt belongs to no invocation and starts over", async () => {
    const substrate = await createSubstrate(await makeTempDir());
    const stateDir = workflowRunStepStatePrefix(TOP_LEVEL_RUN_ID, STEP_ID);
    // The shape a build that stamped only the attempt wrote.
    await substrate.writeTreePreservingPrefix(
      PRINCIPAL,
      WORKFLOW_RUN_REPO_ID,
      WORKFLOW_RUN_REF,
      {
        preservePrefix: stateDir,
        merge: async () => ({
          [`${stateDir}checkpoint.json`]: JSON.stringify({
            turns: [turn("legacy")],
            pendingOperations: [],
            tokenUsage: ZERO_USAGE,
            connectorState: null,
            attempt: 1,
          }),
          [`${stateDir}checkpoint.meta.json`]: JSON.stringify({
            checkpointSeq: 1,
            turnCount: 1,
            pendingOperations: [],
            tokenUsage: ZERO_USAGE,
            connectorState: null,
            attempt: 1,
          }),
        }),
        message: "legacy step state",
      },
    );
    expect(
      (await readKey(substrate, TOP_LEVEL_RUN_ID, STEP_ID))?.invocation,
    ).toBeUndefined();

    const build = await (
      await host(substrate)
    )(requestForRun("run-1", 1), sourcesRefFor());
    expect((await build.env.storage.load()).turns).toEqual([]);
    await takeTurn(build, [turn("fresh")]);

    const committed = await readKey(substrate, TOP_LEVEL_RUN_ID, STEP_ID);
    expect(committed?.turns).toEqual([turn("fresh")]);
    expect(committed?.invocation).toEqual({
      runId: "run-1",
      stepId: STEP_ID,
      attempt: 1,
    });
  });

  test("a cold build's conversation sends through the bridge as the deployment mailbox", async () => {
    const dataDir = await makeTempDir();
    const submitted: { sender: string; message: OutboundMessage }[] = [];
    const buildEnv = createSidecarStepBuildEnv(
      buildDeps({
        dataDir,
        substrate: await createSubstrate(dataDir),
        outboundMailBridge: {
          ...stubOutboundMailBridge(),
          submit: async (sender, message) => {
            submitted.push({ sender, message });
            return { messageId: "<sent@example.com>", status: "delivered" };
          },
        },
      }),
    );
    const { conversation } = await buildEnv(
      requestForRun("run-1"),
      sourcesRefFor(),
    );
    if (conversation === undefined) {
      throw new Error("a cold step build returns its conversation");
    }
    const message: OutboundMessage = {
      to: "alice@example.com",
      type: "conversation.message",
      content: "hello",
    };

    expect(await conversation.send(message)).toEqual({
      messageId: "<sent@example.com>",
      status: "delivered",
    });
    expect(submitted).toEqual([
      { sender: "run_deployment-keying@example.com", message },
    ]);
  });

  test("a warm build returns no conversation", async () => {
    const dataDir = await makeTempDir();
    const buildEnv = createSidecarStepBuildEnv(
      buildDeps({
        dataDir,
        substrate: await createSubstrate(dataDir),
        durableConversation: stubDurableConversationRegistry(),
      }),
    );
    const warm = await buildEnv(requestForRun("run-1"), sourcesRefFor());
    expect(warm.conversation).toBeUndefined();
  });
});

describe("a cold step's reply over its attempt's durable store", () => {
  const MAIL: Mail = {
    headers: {
      from: "alice@example.com",
      to: ["run_deployment-keying@example.com"],
      date: "2026-01-02T03:04:05Z",
      messageId: "<a@example.com>",
    },
    rawHeaders: {},
    parts: [
      {
        contentType: "text/plain",
        ref: "mail-part:///r/<a@example.com>/0-text",
        text: "please charge the card",
      },
    ],
  };
  const allow: WorkflowAuthorizeFn = async () => ({
    effect: "allow",
    matchingGrants: [],
    resolvedBy: null,
  });

  // A step agent whose one send runs `send` against the env it was built
  // with. The cold path closes it after the turn.
  function stepAgent(send: () => Promise<SendResult>): Agent {
    return {
      send,
      stream() {
        throw new Error("stub stream() not used");
      },
      deliver() {
        throw new Error("stub deliver() not used");
      },
      async close() {
        /* no-op */
      },
      setSource() {
        throw new Error("stub setSource() not used");
      },
      setSources() {
        throw new Error("stub setSources() not used");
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
      // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub; the cold path never reads blobs
      blobReader: {} as BlobReader,
    };
  }

  // The first send parks on an approval gate the way the reactor does: it
  // commits the gate's pending operation to the step's store, then settles
  // as suspended. The next send replies.
  function parkThenReply(env: BaseEnv, sends: number): Agent {
    if (sends === 0) {
      return stepAgent(async () => {
        await env.storage.writeMetadata({
          pendingOperations: [
            approvalOp("c1", { suspendedCall: SUSPENDED_CALL }),
          ],
          tokenUsage: ZERO_USAGE,
        });
        await env.storage.commit({ message: "park" });
        return {
          type: "suspended",
          turnId: "turn-test",
          correlationId: "c1",
          approvalSnapshot: {
            name: SUSPENDED_CALL.name,
            description: "needs approval",
            inputSchema: { type: "object" },
            arguments: SUSPENDED_CALL.arguments,
          },
        };
      });
    }
    return stepAgent(async () => ({
      type: "reply",
      turnId: "turn-test",
      reply: "charged",
      turn: {
        role: "assistant",
        content: [{ type: "text", text: "charged" }],
        model: SOURCE.model,
        timestamp: 0,
      },
    }));
  }

  async function invoker(
    substrate: RepoStore,
    submitted: OutboundMessage[],
    sends: { count: number },
  ) {
    const buildEnv = createSidecarStepBuildEnv(
      buildDeps({
        dataDir: await makeTempDir(),
        substrate,
        outboundMailBridge: {
          ...stubOutboundMailBridge(),
          submit: async (_sender, message) => {
            submitted.push(message);
            return {
              messageId: `<sent-${String(submitted.length)}@example.com>`,
              status: "delivered",
            };
          },
        },
      }),
    );
    return createWorkflowStepInvoker({
      workflowAuthorize: allow,
      buildEnv: (req) => buildEnv(req, sourcesRefFor()),
      agentFactory: async (_def, env) => parkThenReply(env, sends.count++),
    });
  }

  const mailTurn: StepInvokeRequest = {
    ...requestForRun("run-1"),
    input: MAIL,
    replyByMail: true,
  };
  const resumeTurn: StepInvokeRequest = {
    ...approvalResumeRequest("run-1", "c1"),
    replyByMail: true,
  };

  test("the approval resume of a parked mail turn replies on the thread", async () => {
    const substrate = await createSubstrate(await makeTempDir());
    const submitted: OutboundMessage[] = [];
    const invoke = await invoker(substrate, submitted, { count: 0 });

    const parked = await invoke(mailTurn);
    if (!("suspend" in parked)) {
      throw new Error("expected a suspend-shaped step result");
    }
    expect(submitted).toEqual([]);
    await invoke(resumeTurn);

    expect(submitted.map((m) => [m.content, m.to, m.inReplyTo])).toEqual([
      ["charged", "alice@example.com", "<a@example.com>"],
    ]);
  });

  test("a replacement host resumes the committed park and replies on the thread", async () => {
    const substrate = await createSubstrate(await makeTempDir());
    const submitted: OutboundMessage[] = [];
    const sends = { count: 0 };

    await (
      await invoker(substrate, submitted, sends)
    )(mailTurn);
    await (
      await invoker(substrate, submitted, sends)
    )(resumeTurn);

    expect(submitted.map((m) => [m.content, m.to, m.inReplyTo])).toEqual([
      ["charged", "alice@example.com", "<a@example.com>"],
    ]);
  });
});

describe("two steps that reply by mail to the same mail", () => {
  const OTHER_STEP_ID = "step-2";
  const MAIL: Mail = {
    headers: {
      from: "alice@example.com",
      to: ["run_deployment-keying@example.com"],
      date: "2026-01-02T03:04:05Z",
      messageId: "<a@example.com>",
      references: ["<root@example.com>"],
    },
    rawHeaders: {},
    parts: [
      {
        contentType: "text/plain",
        ref: "mail-part:///r/<a@example.com>/0-text",
        text: "please answer",
      },
    ],
  };
  const allow: WorkflowAuthorizeFn = async () => ({
    effect: "allow",
    matchingGrants: [],
    resolvedBy: null,
  });

  // A step agent whose one send replies with `text`. The step path closes it
  // after the turn.
  function replyingAgent(text: string): Agent {
    return {
      async send() {
        return {
          type: "reply",
          turnId: "turn-test",
          reply: text,
          turn: {
            role: "assistant",
            content: [{ type: "text", text }],
            model: SOURCE.model,
            timestamp: 0,
          },
        };
      },
      stream() {
        throw new Error("stub stream() not used");
      },
      deliver() {
        throw new Error("stub deliver() not used");
      },
      async close() {
        /* no-op */
      },
      setSource() {
        throw new Error("stub setSource() not used");
      },
      setSources() {
        throw new Error("stub setSources() not used");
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
      // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub; the step path never reads blobs
      blobReader: {} as BlobReader,
    };
  }

  function mailTurnOf(stepId: string): StepInvokeRequest {
    const request = requestForRun("run-1");
    return {
      ...request,
      input: MAIL,
      replyByMail: true,
      authzContext: { ...request.authzContext, stepId },
      place: { stepPath: [stepId] },
    };
  }

  test("each step sends its own reply on the inbound thread", async () => {
    const submitted: OutboundMessage[] = [];
    const buildEnv = createSidecarStepBuildEnv(
      buildDeps({
        dataDir: await makeTempDir(),
        substrate: await createSubstrate(await makeTempDir()),
        outboundMailBridge: {
          ...stubOutboundMailBridge(),
          submit: async (_sender, message) => {
            submitted.push(message);
            return {
              messageId: `<sent-${String(submitted.length)}@example.com>`,
              status: "delivered",
            };
          },
        },
      }),
    );
    const sourcesRef: SourcesSnapshotRef = {
      current: {
        [STEP_ID]: [SOURCE],
        [OTHER_STEP_ID]: [{ ...SOURCE, id: OTHER_STEP_ID }],
      },
    };
    const replies = [`reply from ${STEP_ID}`, `reply from ${OTHER_STEP_ID}`];
    const invoke = createWorkflowStepInvoker({
      workflowAuthorize: allow,
      buildEnv: (req) => buildEnv(req, sourcesRef),
      agentFactory: async () => {
        const reply = replies.shift();
        if (reply === undefined) throw new Error("no scripted reply");
        return replyingAgent(reply);
      },
    });

    await invoke(mailTurnOf(STEP_ID));
    await invoke(mailTurnOf(OTHER_STEP_ID));

    expect(
      submitted.map((m) => [m.content, m.to, m.inReplyTo, m.references]),
    ).toEqual([
      [
        `reply from ${STEP_ID}`,
        "alice@example.com",
        "<a@example.com>",
        ["<root@example.com>", "<a@example.com>"],
      ],
      [
        `reply from ${OTHER_STEP_ID}`,
        "alice@example.com",
        "<a@example.com>",
        ["<root@example.com>", "<a@example.com>"],
      ],
    ]);
  });
});
