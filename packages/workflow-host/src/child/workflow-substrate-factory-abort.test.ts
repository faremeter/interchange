// A parent abort of an in-process child tears it down LOCALLY, settling it
// FAILED, not cancelled. An in-process child writes through the workflow-run
// proxy substrate, which cannot sign the supervisor `CancelRequested` a
// control-plane cancel needs (the kind handler refuses a workflow-process-signed
// cancel), so the child never self-cancels: the parent abort aborts the child's
// own controller directly, its parked step fails, and the run settles `failed`
// under its own principal with no `CancelRequested` in the log.
//
// Both in-process spawners are covered: `createSidecarRunChild`, which returns
// a live handle the parent drives, and the suspendable
// `createSidecarSpawnSuspendableChild`. Each abort is driven
// while the child is live and parked on an approval -- the reachable drain-window
// path -- so the test exercises the real teardown, not a child that already
// settled.

import { describe, test, expect, afterAll, beforeAll } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { generateKeyPair } from "@intx/crypto";
import type { ApprovalSnapshot } from "@intx/types/tool-execution";
import type { KeyPair } from "@intx/types/key-pair";
import { defineAgent, createDefaultDirectorRegistry } from "@intx/agent";
import {
  builtinCredentialProviders,
  createCredentialProviderRegistry,
} from "@intx/harness";
import { evaluateGrants } from "@intx/authz";
import type { GrantRule } from "@intx/authz";
import {
  createRepoStore,
  workflowRunKindHandler,
  WORKFLOW_RUN_GITIGNORE_PATH,
} from "@intx/hub-sessions";
import type {
  AuthorizeFn,
  RepoId,
  WorkflowRunWorkflowProcessPrincipal,
} from "@intx/hub-sessions";
import { workflowRunGrantsPath } from "@intx/hub-sessions/substrate";
import { createWorkflowRunRepoStore } from "@intx/workflow-host";
import {
  createInMemoryScheduler,
  createInMemoryRepoStore,
  defineWorkflow,
  step,
  type WorkflowDefinition,
  type WorkflowEvent,
  unavailableMailSigner,
} from "@intx/workflow";
import { waitForEvent } from "@intx/workflow/testing";
import {
  createNodeStorageRuntime,
  createIsogitStorage,
} from "@intx/storage-isogit/node";
import { unusedWorkflowClosure } from "@intx/workflow-host/testing";

import {
  createSidecarRunChild,
  createSidecarSpawnSuspendableChild,
  type SidecarChildStepInvoker,
} from "./substrate-factory";

const noWake = (): void => undefined;

const REF = "refs/heads/main";
const DEPLOYMENT_ID = "deployment-abort";
const WORKFLOW_RUN_REPO_ID: RepoId = {
  kind: "workflow-run",
  id: DEPLOYMENT_ID,
};
const allowAll: AuthorizeFn = () => ({ allowed: true });
const PRINCIPAL: WorkflowRunWorkflowProcessPrincipal = {
  kind: "workflow-process",
  anchorRunId: DEPLOYMENT_ID,
};
const BODY_STEP_AGENT_ID = "wallet-spend";
const CORRELATION_ID = "corr-abort-1";
const SNAPSHOT: ApprovalSnapshot = {
  name: BODY_STEP_AGENT_ID,
  description: "spend from the shared wallet",
  inputSchema: { amount: "number" },
  arguments: { amount: 100 },
};

const tempDirs: string[] = [];
let signingKey: KeyPair;
// `buildChildRunEnv` reads each spawned run's `assets/workflow/<ref>/sources.json`
// eagerly; the park-forever invoker never resolves inference, but the read still
// happens, so stage a minimal sources file for the body definition id.
let bodySourcesDataDir: string;

const noopOnEvent = (): void => {
  /* the event sink is not asserted in these tests */
};

beforeAll(async () => {
  signingKey = await generateKeyPair();
  bodySourcesDataDir = await makeTempDir("abort-assets-");
  const dir = path.join(bodySourcesDataDir, "assets", "workflow", "body");
  await fs.promises.mkdir(dir, { recursive: true });
  await fs.promises.writeFile(
    path.join(dir, "sources.json"),
    JSON.stringify({
      s: [
        {
          id: "anthropic:m",
          provider: "anthropic",
          baseURL: "http://localhost:1",
          credentialId: "sk-x",
          model: "m",
        },
      ],
    }),
  );
});

afterAll(async () => {
  for (const d of tempDirs.splice(0)) {
    await fs.promises.rm(d, { recursive: true, force: true }).catch(() => {
      /* best effort */
    });
  }
});

async function makeTempDir(prefix: string): Promise<string> {
  const d = await fs.promises.mkdtemp(path.join(os.tmpdir(), prefix));
  tempDirs.push(d);
  return d;
}

function grant(resource: string, action: string): GrantRule {
  return {
    id: `grant-${resource}-${action}`,
    resource,
    action,
    effect: "allow",
    origin: "creator",
    conditions: null,
    expiresAt: null,
    roleId: null,
    principalId: null,
  };
}

function bodyDefinition(id: string): WorkflowDefinition {
  const agent = defineAgent({
    id: BODY_STEP_AGENT_ID,
    systemPrompt: "s",
    tools: [],
    capabilities: [],
    inference: { sources: [{ provider: "anthropic", model: "m" }] },
  });
  return defineWorkflow({
    id,
    trigger: { type: "manual" },
    steps: { s: step({ agent }) },
  });
}

// An invoker that parks the body step on an approval and never returns an
// output: the child stays parked until the parent abort cancels it.
const parkForever: SidecarChildStepInvoker = async () => ({
  suspend: {
    correlationId: CORRELATION_ID,
    kind: "approval",
    approvalSnapshot: SNAPSHOT,
  },
});

// An invoker that stays in flight without parking: it resolves only when the
// step's own signal aborts. The terminal seam uses this because a terminal
// child may no longer park -- it has nothing upstream to answer one -- so a
// park would fail the child on its own rather than leave it running for the
// parent abort to tear down.
const hangUntilAborted: SidecarChildStepInvoker = async ({ signal }) => {
  await new Promise<void>((_resolve, reject) => {
    const fail = (): void => {
      reject(new Error("aborted"));
    };
    if (signal?.aborted === true) fail();
    else signal?.addEventListener("abort", fail, { once: true });
  });
  return { output: null };
};

const evaluateGrantsAdapter: Parameters<
  typeof createSidecarRunChild
>[0]["evaluateGrants"] = async ({ resource, action, grants }) => {
  const result = await evaluateGrants([...grants], resource, action, {
    conditions: "pessimistic",
  });
  return { effect: result.effect, matchingGrants: [], resolvedBy: null };
};

async function makeSubstrate(
  prefix: string,
): Promise<ReturnType<typeof createRepoStore>> {
  const dataDir = await makeTempDir(prefix);
  const substrate = createRepoStore({
    runtime: createNodeStorageRuntime(),
    dataDir,
    signingKey,
    handlers: { "workflow-run": workflowRunKindHandler },
    authorize: allowAll,
  });
  await substrate.writeTree({ kind: "hub" }, WORKFLOW_RUN_REPO_ID, REF, {
    files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
    message: "genesis",
  });
  return substrate;
}

async function seedRunGrants(
  substrate: ReturnType<typeof createRepoStore>,
  runId: string,
  grants: readonly GrantRule[],
): Promise<void> {
  await substrate.writeTree({ kind: "hub" }, WORKFLOW_RUN_REPO_ID, REF, {
    files: {
      [workflowRunGrantsPath(runId)]: JSON.stringify({ grants }, null, 2),
    },
    message: `seed grants for ${runId}`,
  });
}

function sharedDeps(
  substrate: ReturnType<typeof createRepoStore>,
  invokeStep: SidecarChildStepInvoker = parkForever,
) {
  return {
    isogit: createIsogitStorage(createNodeStorageRuntime()),
    substrate,
    cleanupRunStorage: async () => undefined,
    workflowRunRepoId: WORKFLOW_RUN_REPO_ID,
    workflowRunRef: REF,
    principal: PRINCIPAL,
    scheduler: createInMemoryScheduler({
      repoStore: createInMemoryRepoStore(),
      clock: () => new Date(),
    }),
    invokeStep,
    evaluateGrants: evaluateGrantsAdapter,
    dataDir: bodySourcesDataDir,
    bodySources: {},
    credentialProviders: createCredentialProviderRegistry(
      builtinCredentialProviders(),
    ),
    collectDeclaredResources: () => new Set<string>(),
    collectDeclaredCredentialConsumers: () => new Set<string>(),
    filterGrantsToDeclaredResources: (parentGrants: readonly unknown[]) =>
      parentGrants,
    closure: unusedWorkflowClosure(),
    directors: createDefaultDirectorRegistry(),
    mailSigner: unavailableMailSigner,
  };
}

function reader(substrate: ReturnType<typeof createRepoStore>) {
  return createWorkflowRunRepoStore({
    substrate,
    repoId: WORKFLOW_RUN_REPO_ID,
    principal: PRINCIPAL,
    ref: REF,
  });
}

// Wait for the child to reach `kind` in its durable log, so the abort lands
// while the child is genuinely in flight. The two seams reach that state
// differently: a suspendable body parks on a `SignalAwaited`, while a terminal
// child cannot park and is instead held open mid-step after its `StepStarted`.
// The commit is the signal, so subscribe to the run's log instead of re-reading
// it on a timer; the waiter replays what is already committed, so a state that
// landed before the call counts exactly as a later one does.
async function waitForChildEvent(
  substrate: ReturnType<typeof createRepoStore>,
  childRunId: string,
  kind: WorkflowEvent["kind"],
): Promise<void> {
  await waitForEvent(reader(substrate), childRunId, (e) => e.kind === kind);
}

// Assert the child's durable log shows a LOCAL fail teardown: a StepFailed and
// the terminal RunFailed, and NO CancelRequested (the in-process child cannot
// sign one, so the teardown never writes one).
async function expectLocalFailTeardown(
  substrate: ReturnType<typeof createRepoStore>,
  childRunId: string,
): Promise<void> {
  const events: readonly WorkflowEvent[] =
    await reader(substrate).read(childRunId);
  expect(events.some((e) => e.kind === "StepFailed")).toBe(true);
  expect(events.some((e) => e.kind === "RunFailed")).toBe(true);
  expect(events.some((e) => e.kind === "CancelRequested")).toBe(false);
}

describe("in-process child parent-abort", () => {
  test("createSidecarRunChild settles failed via local teardown", async () => {
    const substrate = await makeSubstrate("abort-terminal-");
    const parentRunId = "run-parent";
    await seedRunGrants(substrate, parentRunId, [
      grant(`tool:${BODY_STEP_AGENT_ID}`, "invoke"),
    ]);

    const runChild = createSidecarRunChild(
      sharedDeps(substrate, hangUntilAborted),
    );
    const abort = new AbortController();
    const childRunId = "run-body-terminal";
    const settled = runChild(
      {
        definition: bodyDefinition("body"),
        definitionRef: REF,
        childRunId,
        input: null,
        parentRunId,
        parentStepId: "s",
        signal: abort.signal,
        depth: 1,
        maxChildSpawnDepth: 32,
        stepPathPrefix: ["s"],
      },
      noopOnEvent,
    );

    await waitForChildEvent(substrate, childRunId, "StepStarted");
    abort.abort();

    const result = await settled;
    const event = await result.next(noWake);
    expect(event.kind).toBe("terminal");
    if (event.kind !== "terminal") throw new Error("expected a terminal");
    expect(event.terminalStatus).toBe("failed");
    await expectLocalFailTeardown(substrate, childRunId);
  });

  test("createSidecarSpawnSuspendableChild settles failed via local teardown", async () => {
    const substrate = await makeSubstrate("abort-suspendable-");
    const parentRunId = "run-parent";
    await seedRunGrants(substrate, parentRunId, [
      grant(`tool:${BODY_STEP_AGENT_ID}`, "invoke"),
    ]);

    const spawn = createSidecarSpawnSuspendableChild(sharedDeps(substrate));
    const abort = new AbortController();
    const childRunId = "run-body-suspendable";
    const handle = await spawn(
      {
        definition: bodyDefinition("body"),
        definitionRef: REF,
        childRunId,
        input: { text: "event-0" },
        parentRunId,
        parentStepId: "section",
        signal: abort.signal,
        depth: 0,
        maxChildSpawnDepth: 32,
        stepPathPrefix: ["section"],
      },
      () => undefined,
    );

    // The body parked on an approval and the handle surfaced it: the child is
    // live. Abort the parent now.
    const parked = await handle.next(noWake);
    expect(parked.kind).toBe("park");
    abort.abort();

    const terminal = await handle.next(noWake);
    expect(terminal.kind).toBe("terminal");
    if (terminal.kind !== "terminal") throw new Error("expected a terminal");
    expect(terminal.terminalStatus).toBe("failed");
    await expectLocalFailTeardown(substrate, childRunId);
  });
});
