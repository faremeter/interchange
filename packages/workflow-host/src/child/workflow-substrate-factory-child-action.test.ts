// An action step inside a spawned body runs through that body's own env.
//
// `buildChildRunEnv` is the env both `createSidecarSpawnSuspendableChild`
// (an onTrigger body) and `createSidecarRunChild` (a childWorkflow) build.
// These tests drive a real on-disk substrate and a closure whose
// `interchange.actions` module performs one effect. The effect is proven by
// a marker file the handler writes inside `ctx.perform`, so a completed
// action that never performed the effect cannot pass.
//
// The denied capability is declared on the action and allowed on the parent
// grants file, and the injected collector leaves it out. The child's capped
// authorize must refuse it. A body that reaches an action and has no closure
// directory must reject at spawn, before the handler runs.

import { describe, test, expect, afterAll, beforeAll } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { generateKeyPair } from "@intx/crypto";
import type { KeyPair } from "@intx/types/key-pair";
import type { MailSigner } from "@intx/types/mail-signer";
import { createDefaultDirectorRegistry, defineAgent } from "@intx/agent";
import { actionConsumer, evaluateGrants } from "@intx/authz";
import type { GrantRule } from "@intx/authz";
import {
  builtinCredentialProviders,
  createCredentialProviderRegistry,
} from "@intx/harness";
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
import {
  action,
  escalation,
  loop,
  step,
  createInMemoryScheduler,
  createInMemoryRepoStore,
  defineWorkflow,
  unavailableMailSigner,
  type WorkflowDefinition,
  type WorkflowEvent,
} from "@intx/workflow";

import { createWorkflowRunRepoStore } from "@intx/workflow-host";
import {
  createNodeStorageRuntime,
  createIsogitStorage,
} from "@intx/storage-isogit/node";

import {
  createSnapshotGrantsReader,
  type CredentialsSnapshotRef,
  type RunGrantsReader,
} from "./credentials-backed-authorize";
import {
  createSidecarRunChild,
  createSidecarSpawnSuspendableChild,
  type SidecarChildStepInvoker,
} from "./substrate-factory";
import { openNodeWorkflowClosure } from "../node-workflow-closure";
import type { WorkflowClosure } from "../workflow-closure";

const noWake = (): void => undefined;

const REF = "refs/heads/main";
const DEPLOYMENT_ID = "deployment-child-action";
const WORKFLOW_RUN_REPO_ID: RepoId = {
  kind: "workflow-run",
  id: DEPLOYMENT_ID,
};
const allowAll: AuthorizeFn = () => ({ allowed: true });
const PRINCIPAL: WorkflowRunWorkflowProcessPrincipal = {
  kind: "workflow-process",
  anchorRunId: DEPLOYMENT_ID,
};

const SHIP_CAPABILITY = "ship";
const OTHER_CAPABILITY = "other";
const SHIP_RESOURCE = `effect:${SHIP_CAPABILITY}`;
const OTHER_RESOURCE = `effect:${OTHER_CAPABILITY}`;
const ALLOW_BODY_ID = "body-allow";
const DENY_BODY_ID = "body-deny";
const CHILD_BODY_ID = "child-allow";
const MAIL_BODY_ID = "body-mail";
const CREDENTIAL_BODY_ID = "body-credential";
const CREDENTIAL_LOOP_BODY_ID = "body-credential-loop";
const CREDENTIAL_LOOP_ITERATION_ID = "body-credential-loop-iteration";
const CREDENTIAL_AFTER_STEP_ID = "body-credential-after-step";
const PLACE_BODY_ID = "body-place";
const PLACE_LOOP_ITERATION_ID = "body-place-loop-iteration";
const CREDENTIAL_HANDLE = "api-token";
const CREDENTIAL_ID = "cred-child-action";
const RESOLVE_CONSUMER = actionConsumer("resolveToken");

const ACTIONS_SOURCE = `
import { writeFile } from "node:fs/promises";

export async function ship(input, ctx) {
  if (input === null || typeof input !== "object") {
    throw new Error("ship input must be an object");
  }
  const marker = input.marker;
  const capability = input.capability;
  if (typeof marker !== "string" || typeof capability !== "string") {
    throw new Error("ship input needs marker and capability strings");
  }
  return ctx.perform({
    effectId: "ship-once",
    capability,
    run: async () => {
      await writeFile(marker, "shipped");
      return { shipped: true };
    },
  });
}

export async function resolveToken(input, ctx) {
  const marker = input.marker;
  const capability = input.capability;
  if (typeof marker !== "string" || typeof capability !== "string") {
    throw new Error("resolveToken input needs marker and capability strings");
  }
  return ctx.perform({
    effectId: "resolve-once",
    capability,
    run: async ({ credentials }) => {
      const handle = await credentials.resolve("api-token");
      await writeFile(marker, handle.kind);
      return { kind: handle.kind };
    },
  });
}

export async function notify(input, ctx) {
  const marker = input.marker;
  const capability = input.capability;
  if (typeof marker !== "string" || typeof capability !== "string") {
    throw new Error("notify input needs marker and capability strings");
  }
  return ctx.perform({
    effectId: "notify-once",
    capability,
    run: async ({ mailSigner }) => {
      const composed = await mailSigner.compose({
        to: "run_target@example.com",
        content: "from a body action",
      });
      await writeFile(marker, composed.rawMessage);
      return { messageId: composed.messageId };
    },
  });
}

export function once(_output, currentInput) {
  return currentInput.pass === 0;
}

export function next(_output, currentInput) {
  return { ...currentInput, pass: currentInput.pass + 1 };
}
`;

const tempDirs: string[] = [];
let signingKey: KeyPair;
let closure: WorkflowClosure;
// Action bodies carry no agent, so the delivered source table is empty and
// this directory is never read. It still has to be a real path: the factory
// requires one for the legacy sources fallback.
let sourcesDataDir: string;

beforeAll(async () => {
  signingKey = await generateKeyPair();
  closure = await openNodeWorkflowClosure(await writeClosure());
  sourcesDataDir = await makeTempDir("child-action-sources-");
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

async function writeClosure(): Promise<string> {
  const packageDir = await makeTempDir("child-action-closure-");
  await fs.promises.writeFile(
    path.join(packageDir, "package.json"),
    JSON.stringify(
      {
        name: "@fixture/child-action",
        version: "1.0.0",
        interchange: { actions: "./actions.js", loops: "./actions.js" },
      },
      null,
      2,
    ),
  );
  await fs.promises.writeFile(
    path.join(packageDir, "actions.js"),
    ACTIONS_SOURCE,
  );
  return packageDir;
}

function grant(resource: string): GrantRule {
  return {
    id: `grant-${resource}-invoke`,
    resource,
    action: "invoke",
    effect: "allow",
    origin: "creator",
    conditions: null,
    expiresAt: null,
    roleId: null,
    principalId: null,
  };
}

function actionBody(
  id: string,
  requires: readonly string[],
  handler = "ship",
): WorkflowDefinition {
  return defineWorkflow({
    id,
    trigger: { type: "manual" },
    steps: {
      ship: action({
        handler,
        input: { from: "trigger.payload" },
        effect: { requires },
      }),
    },
  });
}

const evaluateGrantsAdapter: Parameters<
  typeof createSidecarRunChild
>[0]["evaluateGrants"] = async ({ resource, action: grantAction, grants }) => {
  const result = await evaluateGrants([...grants], resource, grantAction, {
    conditions: "pessimistic",
  });
  return { effect: result.effect, matchingGrants: [], resolvedBy: null };
};

function keepInheritedGrant(
  grantRule: unknown,
  declared: ReadonlySet<string>,
): boolean {
  if (typeof grantRule !== "object" || grantRule === null) return true;
  if (!("effect" in grantRule) || !("resource" in grantRule)) return true;
  if (grantRule.effect !== "allow") return true;
  return (
    typeof grantRule.resource === "string" && declared.has(grantRule.resource)
  );
}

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

const refuseStep: SidecarChildStepInvoker = () => {
  throw new Error("action body: no agent step should run");
};

function makeDeps(
  substrate: ReturnType<typeof createRepoStore>,
  closure: WorkflowClosure,
  mailSigner: MailSigner = unavailableMailSigner,
): Parameters<typeof createSidecarRunChild>[0] {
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
    invokeStep: refuseStep,
    evaluateGrants: evaluateGrantsAdapter,
    dataDir: sourcesDataDir,
    bodySources: {
      [ALLOW_BODY_ID]: {},
      [DENY_BODY_ID]: {},
      [CHILD_BODY_ID]: {},
      [MAIL_BODY_ID]: {},
      [CREDENTIAL_BODY_ID]: {},
      [CREDENTIAL_LOOP_BODY_ID]: {},
      [CREDENTIAL_LOOP_ITERATION_ID]: {},
      [CREDENTIAL_AFTER_STEP_ID]: {},
      [PLACE_BODY_ID]: {},
      [PLACE_LOOP_ITERATION_ID]: {},
    },
    credentialProviders: createCredentialProviderRegistry(
      builtinCredentialProviders(),
    ),
    closure,
    collectDeclaredResources: () => new Set([SHIP_RESOURCE]),
    collectDeclaredCredentialConsumers: () => new Set<string>(),
    filterGrantsToDeclaredResources: (parentGrants, declared) =>
      parentGrants.filter((grantRule) =>
        keepInheritedGrant(grantRule, declared),
      ),
    directors: createDefaultDirectorRegistry(),
    mailSigner,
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

async function markerPath(): Promise<string> {
  return path.join(await makeTempDir("child-action-marker-"), "marker");
}

describe("spawned body action steps", () => {
  test("runs a declared effect inside an onTrigger body and completes", async () => {
    const substrate = await makeSubstrate("child-action-allow-");
    const parentRunId = "run-parent-allow";
    await seedRunGrants(substrate, parentRunId, [grant(SHIP_RESOURCE)]);
    const marker = await markerPath();
    const spawn = createSidecarSpawnSuspendableChild(
      makeDeps(substrate, closure),
    );

    const handle = await spawn(
      {
        definition: actionBody(ALLOW_BODY_ID, [SHIP_CAPABILITY]),
        definitionRef: REF,
        childRunId: "run-body-allow",
        input: { marker, capability: SHIP_CAPABILITY },
        parentRunId,
        parentStepId: "section",
        signal: new AbortController().signal,
        depth: 0,
        maxChildSpawnDepth: 32,
        stepPathPrefix: ["section"],
      },
      () => undefined,
    );

    const terminal = await handle.next(noWake);
    expect(terminal.kind).toBe("terminal");
    if (terminal.kind !== "terminal") throw new Error("expected a terminal");
    expect(terminal.terminalStatus).toBe("completed");
    expect(await fs.promises.readFile(marker, "utf8")).toBe("shipped");
  });

  test("denies an effect the body did not declare even when the parent granted it", async () => {
    const substrate = await makeSubstrate("child-action-deny-");
    const parentRunId = "run-parent-deny";
    await seedRunGrants(substrate, parentRunId, [
      grant(SHIP_RESOURCE),
      grant(OTHER_RESOURCE),
    ]);
    const marker = await markerPath();
    const childRunId = "run-body-deny";
    const spawn = createSidecarSpawnSuspendableChild(
      makeDeps(substrate, closure),
    );

    const handle = await spawn(
      {
        definition: actionBody(DENY_BODY_ID, [
          SHIP_CAPABILITY,
          OTHER_CAPABILITY,
        ]),
        definitionRef: REF,
        childRunId,
        input: { marker, capability: OTHER_CAPABILITY },
        parentRunId,
        parentStepId: "section",
        signal: new AbortController().signal,
        depth: 0,
        maxChildSpawnDepth: 32,
        stepPathPrefix: ["section"],
      },
      () => undefined,
    );

    const terminal = await handle.next(noWake);
    expect(terminal.kind).toBe("terminal");
    if (terminal.kind !== "terminal") throw new Error("expected a terminal");
    expect(terminal.terminalStatus).toBe("failed");

    const events: readonly WorkflowEvent[] =
      await reader(substrate).read(childRunId);
    const stepFailed = events.find((event) => event.kind === "StepFailed");
    if (stepFailed === undefined || stepFailed.kind !== "StepFailed") {
      throw new Error(`body run ${childRunId} has no StepFailed event`);
    }
    expect(stepFailed.error.message).toContain("was not authorized");
    await expect(fs.promises.access(marker)).rejects.toThrow();
  });

  test("runs a declared effect inside a childWorkflow body and completes", async () => {
    const substrate = await makeSubstrate("child-action-child-");
    const parentRunId = "run-parent-child";
    await seedRunGrants(substrate, parentRunId, [grant(SHIP_RESOURCE)]);
    const marker = await markerPath();
    const runChild = createSidecarRunChild(makeDeps(substrate, closure));

    const result = await runChild(
      {
        definition: actionBody(CHILD_BODY_ID, [SHIP_CAPABILITY]),
        definitionRef: REF,
        childRunId: "run-child-allow",
        input: { marker, capability: SHIP_CAPABILITY },
        parentRunId,
        parentStepId: "spawn",
        signal: new AbortController().signal,
        depth: 1,
        maxChildSpawnDepth: 32,
        stepPathPrefix: ["spawn"],
      },
      () => undefined,
    );

    const event = await result.next(noWake);
    expect(event.kind).toBe("terminal");
    if (event.kind !== "terminal") throw new Error("expected a terminal");
    expect(event.terminalStatus).toBe("completed");
    expect(await fs.promises.readFile(marker, "utf8")).toBe("shipped");
  });

  test("a step in a childWorkflow body, and in a loop inside it, gets its place", async () => {
    const substrate = await makeSubstrate("child-action-place-");
    const parentRunId = "run-parent-place";
    await seedRunGrants(substrate, parentRunId, [grant(SHIP_RESOURCE)]);
    const agent = defineAgent({
      id: "place-agent",
      systemPrompt: "s",
      tools: [],
      capabilities: [],
      inference: { sources: [{ provider: "anthropic", model: "m" }] },
    });
    const body = defineWorkflow({
      id: PLACE_BODY_ID,
      trigger: { type: "manual" },
      steps: {
        work: step({ agent }),
        rework: loop({
          body: defineWorkflow({
            id: PLACE_LOOP_ITERATION_ID,
            trigger: { type: "manual" },
            steps: { inLoop: step({ agent }) },
          }),
          while: "once",
          carry: "next",
          input: { literal: { pass: 0 } },
          maxIterations: 2,
          onExhausted: "exhausted",
        }),
        exhausted: escalation({ to: "operator", after: ["rework"] }),
      },
    });
    // `work` and the loop run concurrently, so places are grouped by step.
    const places = new Map<string | undefined, unknown[]>();
    const recordPlace: SidecarChildStepInvoker = async (req) => {
      const stepId = req.authzContext.stepId;
      places.set(stepId, [...(places.get(stepId) ?? []), req.place]);
      return { output: null };
    };
    const runChild = createSidecarRunChild({
      ...makeDeps(substrate, closure),
      invokeStep: recordPlace,
    });

    const result = await runChild(
      {
        definition: body,
        definitionRef: REF,
        childRunId: "run-child-place",
        input: null,
        parentRunId,
        parentStepId: "spawn",
        signal: new AbortController().signal,
        depth: 1,
        maxChildSpawnDepth: 32,
        stepPathPrefix: ["section", "spawn"],
      },
      () => undefined,
    );

    const event = await result.next(noWake);
    expect(event.kind).toBe("terminal");
    if (event.kind !== "terminal") throw new Error("expected a terminal");
    expect(event.terminalStatus).toBe("completed");
    const inLoop = { stepPath: ["section", "spawn", "rework", "inLoop"] };
    expect(Object.fromEntries(places)).toEqual({
      work: [{ stepPath: ["section", "spawn", "work"] }],
      inLoop: [inLoop, inLoop],
    });
  });

  test("a body action composes mail through the deployment's signer", async () => {
    const substrate = await makeSubstrate("child-action-mail-");
    const parentRunId = "run-parent-mail";
    await seedRunGrants(substrate, parentRunId, [grant(SHIP_RESOURCE)]);
    const marker = await markerPath();
    const composed: string[] = [];
    const mailSigner: MailSigner = {
      async compose(message) {
        composed.push(`${message.to}: ${message.content}`);
        return { messageId: "<body@example.com>", rawMessage: "c2lnbmVk" };
      },
    };
    const spawn = createSidecarSpawnSuspendableChild(
      makeDeps(substrate, closure, mailSigner),
    );

    const handle = await spawn(
      {
        definition: actionBody(MAIL_BODY_ID, [SHIP_CAPABILITY], "notify"),
        definitionRef: REF,
        childRunId: "run-body-mail",
        input: { marker, capability: SHIP_CAPABILITY },
        parentRunId,
        parentStepId: "section",
        signal: new AbortController().signal,
        depth: 0,
        maxChildSpawnDepth: 32,
        stepPathPrefix: ["section"],
      },
      () => undefined,
    );

    const terminal = await handle.next(noWake);
    expect(terminal.kind).toBe("terminal");
    if (terminal.kind !== "terminal") throw new Error("expected a terminal");
    expect(terminal.terminalStatus).toBe("completed");
    expect(composed).toEqual(["run_target@example.com: from a body action"]);
    expect(await fs.promises.readFile(marker, "utf8")).toBe("c2lnbmVk");
  });
});

// A body action that declares the `api-token` credential and resolves it.
function credentialActionStep() {
  return action({
    handler: "resolveToken",
    input: { from: "trigger.payload" },
    effect: { requires: [SHIP_CAPABILITY] },
    credentials: [CREDENTIAL_HANDLE],
  });
}

function credentialBody(): WorkflowDefinition {
  return defineWorkflow({
    id: CREDENTIAL_BODY_ID,
    trigger: { type: "manual" },
    steps: { fetch: credentialActionStep() },
  });
}

// The same action one rung down, inside a loop the spawned body runs once.
function credentialLoopBody(): WorkflowDefinition {
  return defineWorkflow({
    id: CREDENTIAL_LOOP_BODY_ID,
    trigger: { type: "manual" },
    steps: {
      rework: loop({
        body: defineWorkflow({
          id: CREDENTIAL_LOOP_ITERATION_ID,
          trigger: { type: "manual" },
          steps: {
            fetch: action({
              handler: "resolveToken",
              input: { from: "trigger.payload" },
              effect: { requires: [SHIP_CAPABILITY] },
              credentials: [CREDENTIAL_HANDLE],
            }),
          },
        }),
        while: "once",
        carry: "next",
        input: { from: "trigger.payload" },
        maxIterations: 2,
        onExhausted: "exhausted",
      }),
      exhausted: escalation({ to: "operator", after: ["rework"] }),
    },
  });
}

// An agent step, then the credential action. The test's step invoker runs
// the agent step, so a test can change the top-level grants between the two.
function credentialAfterStepBody(): WorkflowDefinition {
  return defineWorkflow({
    id: CREDENTIAL_AFTER_STEP_ID,
    trigger: { type: "manual" },
    steps: {
      work: step({
        agent: defineAgent({
          id: "credential-after-step-agent",
          systemPrompt: "s",
          tools: [],
          capabilities: [],
          inference: { sources: [{ provider: "anthropic", model: "m" }] },
        }),
      }),
      fetch: action({
        handler: "resolveToken",
        input: { from: "trigger.payload" },
        effect: { requires: [SHIP_CAPABILITY] },
        credentials: [CREDENTIAL_HANDLE],
        after: ["work"],
      }),
    },
  });
}

function credentialUseGrant(consumer: string): GrantRule {
  return {
    id: `grant-use-${consumer}`,
    resource: `credential:${CREDENTIAL_ID}`,
    action: "use",
    effect: "allow",
    origin: "system",
    conditions: { tool: consumer },
    expiresAt: null,
    roleId: null,
    principalId: null,
  };
}

// The run's live material cell: one http credential bound to the handler.
// The grants of the top-level run, which a spawned body caps on each read.
function rootSnapshot(grants: readonly GrantRule[]) {
  return {
    steps: [{ stepId: "root", grants, contentHash: "h" }],
  };
}

function rootGrantsOf(
  ref: CredentialsSnapshotRef | readonly GrantRule[],
): RunGrantsReader {
  return createSnapshotGrantsReader(
    "current" in ref ? ref : { current: rootSnapshot(ref) },
    "test root",
  );
}

// The effect allow and the credential use allow a credential body needs.
function shipAndUseGrants(): GrantRule[] {
  return [grant(SHIP_RESOURCE), credentialUseGrant(RESOLVE_CONSUMER)];
}

function credentialCell() {
  return {
    current: {
      bindings: [
        {
          handle: CREDENTIAL_HANDLE,
          credentialId: CREDENTIAL_ID,
          consumer: RESOLVE_CONSUMER,
        },
      ],
      materials: [
        {
          credentialId: CREDENTIAL_ID,
          providerKey: "http",
          origin: "https://api.example.com",
          secret: "sk-child-action",
        },
      ],
    },
  };
}

// The cap a real body run applies: an effect allow survives when the body
// declares it, and a credential allow when its `{ tool }` condition names a
// consumer the body runs.
function credentialDeps(
  substrate: ReturnType<typeof createRepoStore>,
  consumers: ReadonlySet<string> = new Set([RESOLVE_CONSUMER]),
): Parameters<typeof createSidecarRunChild>[0] {
  return {
    ...makeDeps(substrate, closure),
    collectDeclaredCredentialConsumers: () => consumers,
    filterGrantsToDeclaredResources: (parentGrants, declared) =>
      parentGrants.filter((grantRule) => {
        if (
          typeof grantRule === "object" &&
          grantRule !== null &&
          "resource" in grantRule &&
          typeof grantRule.resource === "string" &&
          grantRule.resource.startsWith("credential:")
        ) {
          return (
            "conditions" in grantRule &&
            typeof grantRule.conditions === "object" &&
            grantRule.conditions !== null &&
            "tool" in grantRule.conditions &&
            typeof grantRule.conditions.tool === "string" &&
            consumers.has(grantRule.conditions.tool)
          );
        }
        return keepInheritedGrant(grantRule, declared);
      }),
  };
}

function spawnInput(
  definition: WorkflowDefinition,
  childRunId: string,
  parentRunId: string,
  marker: string,
) {
  return {
    definition,
    definitionRef: REF,
    childRunId,
    input: { marker, capability: SHIP_CAPABILITY, pass: 0 },
    parentRunId,
    parentStepId: "section",
    signal: new AbortController().signal,
    depth: 0,
    maxChildSpawnDepth: 32,
    stepPathPrefix: ["section"],
  };
}

describe("spawned body action credentials", () => {
  test("an onTrigger body action resolves its declared credential through the capped grants", async () => {
    const substrate = await makeSubstrate("child-action-cred-");
    const parentRunId = "run-parent-cred";
    await seedRunGrants(substrate, parentRunId, shipAndUseGrants());
    const marker = await markerPath();
    const spawn = createSidecarSpawnSuspendableChild(credentialDeps(substrate));

    const handle = await spawn(
      spawnInput(credentialBody(), "run-body-cred", parentRunId, marker),
      () => undefined,
      {
        material: credentialCell(),
        parentGrants: rootGrantsOf(shipAndUseGrants()),
        hostStop: new AbortController().signal,
      },
    );

    const terminal = await handle.next(noWake);
    if (terminal.kind !== "terminal") throw new Error("expected a terminal");
    expect(terminal.terminalStatus).toBe("completed");
    expect(await fs.promises.readFile(marker, "utf8")).toBe("http");
  });

  test("a childWorkflow body action resolves its declared credential", async () => {
    const substrate = await makeSubstrate("child-action-cred-child-");
    const parentRunId = "run-parent-cred-child";
    await seedRunGrants(substrate, parentRunId, shipAndUseGrants());
    const marker = await markerPath();
    const runChild = createSidecarRunChild(credentialDeps(substrate));

    const result = await runChild(
      {
        ...spawnInput(credentialBody(), "run-child-cred", parentRunId, marker),
        parentStepId: "spawn",
        depth: 1,
        stepPathPrefix: ["spawn"],
      },
      () => undefined,
      {
        material: credentialCell(),
        parentGrants: rootGrantsOf(shipAndUseGrants()),
        hostStop: new AbortController().signal,
      },
    );

    const event = await result.next(noWake);
    if (event.kind !== "terminal") throw new Error("expected a terminal");
    expect(event.terminalStatus).toBe("completed");
    expect(await fs.promises.readFile(marker, "utf8")).toBe("http");
  });

  test("an action inside a loop in a spawned body resolves through the inherited invoker", async () => {
    const substrate = await makeSubstrate("child-action-cred-loop-");
    const parentRunId = "run-parent-cred-loop";
    await seedRunGrants(substrate, parentRunId, shipAndUseGrants());
    const marker = await markerPath();
    const spawn = createSidecarSpawnSuspendableChild(credentialDeps(substrate));

    const handle = await spawn(
      spawnInput(
        credentialLoopBody(),
        "run-body-cred-loop",
        parentRunId,
        marker,
      ),
      () => undefined,
      {
        material: credentialCell(),
        parentGrants: rootGrantsOf(shipAndUseGrants()),
        hostStop: new AbortController().signal,
      },
    );

    const terminal = await handle.next(noWake);
    if (terminal.kind !== "terminal") throw new Error("expected a terminal");
    expect(terminal.terminalStatus).toBe("completed");
    expect(await fs.promises.readFile(marker, "utf8")).toBe("http");
  });

  test("an action inside a loop in a spawned body reads an always decision of the top-level run", async () => {
    // The parent grants the effect as ask. The top-level run now holds the
    // same grant id as allow, so the loop iteration's action reads the
    // decision through the body's cap of the top-level grants and runs
    // without a park.
    const substrate = await makeSubstrate("child-action-standing-loop-");
    const parentRunId = "run-parent-standing-loop";
    const askShip: GrantRule = { ...grant(SHIP_RESOURCE), effect: "ask" };
    await seedRunGrants(substrate, parentRunId, [
      askShip,
      credentialUseGrant(RESOLVE_CONSUMER),
    ]);
    const marker = await markerPath();
    const spawn = createSidecarSpawnSuspendableChild(credentialDeps(substrate));

    const handle = await spawn(
      spawnInput(
        credentialLoopBody(),
        "run-body-standing-loop",
        parentRunId,
        marker,
      ),
      () => undefined,
      {
        material: credentialCell(),
        parentGrants: rootGrantsOf([
          { ...askShip, effect: "allow" },
          credentialUseGrant(RESOLVE_CONSUMER),
        ]),
        hostStop: new AbortController().signal,
      },
    );

    const terminal = await handle.next(noWake);
    if (terminal.kind !== "terminal") throw new Error("expected a terminal");
    expect(terminal.terminalStatus).toBe("completed");
    expect(await fs.promises.readFile(marker, "utf8")).toBe("http");
  });

  test("a credential grant the cap drops leaves the resolve closed", async () => {
    // The parent grant names this handler, so only the cap can withhold it:
    // the body's declared consumer set leaves the handler out, so the cap
    // drops the grant from the child's run grants and Gate 2 refuses.
    const substrate = await makeSubstrate("child-action-cred-deny-");
    const parentRunId = "run-parent-cred-deny";
    await seedRunGrants(substrate, parentRunId, shipAndUseGrants());
    const marker = await markerPath();
    const childRunId = "run-body-cred-deny";
    const spawn = createSidecarSpawnSuspendableChild(
      credentialDeps(substrate, new Set()),
    );

    const handle = await spawn(
      spawnInput(credentialBody(), childRunId, parentRunId, marker),
      () => undefined,
      {
        material: credentialCell(),
        parentGrants: rootGrantsOf(shipAndUseGrants()),
        hostStop: new AbortController().signal,
      },
    );

    const terminal = await handle.next(noWake);
    if (terminal.kind !== "terminal") throw new Error("expected a terminal");
    expect(terminal.terminalStatus).toBe("failed");
    const events: readonly WorkflowEvent[] =
      await reader(substrate).read(childRunId);
    const stepFailed = events.find((event) => event.kind === "StepFailed");
    if (stepFailed === undefined || stepFailed.kind !== "StepFailed") {
      throw new Error(`body run ${childRunId} has no StepFailed event`);
    }
    expect(stepFailed.error.message).toContain(
      `consumer ${RESOLVE_CONSUMER} is not authorized to use credential ${CREDENTIAL_ID}`,
    );
    await expect(fs.promises.access(marker)).rejects.toThrow();
  });

  // Spawn the agent-step-then-action body with a step invoker that runs
  // `onStep` for the agent step.
  async function runAfterStepBody(
    substrate: ReturnType<typeof createRepoStore>,
    parentRunId: string,
    childRunId: string,
    marker: string,
    root: CredentialsSnapshotRef,
    onStep: () => void,
  ) {
    const runChild = createSidecarRunChild({
      ...credentialDeps(substrate),
      invokeStep: async () => {
        onStep();
        return { output: null };
      },
    });
    const result = await runChild(
      {
        ...spawnInput(
          credentialAfterStepBody(),
          childRunId,
          parentRunId,
          marker,
        ),
        parentStepId: "spawn",
        depth: 1,
        stepPathPrefix: ["spawn"],
      },
      () => undefined,
      {
        material: credentialCell(),
        parentGrants: rootGrantsOf(root),
        hostStop: new AbortController().signal,
      },
    );
    return result.next(noWake);
  }

  test("an action after a step resolves its credential while the top-level run holds the use grant", async () => {
    const substrate = await makeSubstrate("child-action-cred-kept-");
    const parentRunId = "run-parent-cred-kept";
    await seedRunGrants(substrate, parentRunId, shipAndUseGrants());
    const marker = await markerPath();
    let stepRan = false;

    const event = await runAfterStepBody(
      substrate,
      parentRunId,
      "run-child-cred-kept",
      marker,
      { current: rootSnapshot(shipAndUseGrants()) },
      () => {
        stepRan = true;
      },
    );

    if (event.kind !== "terminal") throw new Error("expected a terminal");
    expect(event.terminalStatus).toBe("completed");
    expect(stepRan).toBe(true);
    expect(await fs.promises.readFile(marker, "utf8")).toBe("http");
  });

  test("a credential use grant the top-level run loses mid-run closes the next resolve", async () => {
    // The parent file and the top-level run both hold the use grant at the
    // spawn. The agent step removes it from the top-level run, so the action
    // that runs next fails Gate 2 although the child's file still holds it.
    const substrate = await makeSubstrate("child-action-cred-revoked-");
    const parentRunId = "run-parent-cred-revoked";
    const childRunId = "run-child-cred-revoked";
    await seedRunGrants(substrate, parentRunId, shipAndUseGrants());
    const marker = await markerPath();
    const root: CredentialsSnapshotRef = {
      current: rootSnapshot(shipAndUseGrants()),
    };

    const event = await runAfterStepBody(
      substrate,
      parentRunId,
      childRunId,
      marker,
      root,
      () => {
        root.current = rootSnapshot([grant(SHIP_RESOURCE)]);
      },
    );

    if (event.kind !== "terminal") throw new Error("expected a terminal");
    expect(event.terminalStatus).toBe("failed");
    const events: readonly WorkflowEvent[] =
      await reader(substrate).read(childRunId);
    const stepFailed = events.find((e) => e.kind === "StepFailed");
    if (stepFailed === undefined || stepFailed.kind !== "StepFailed") {
      throw new Error(`child run ${childRunId} has no StepFailed event`);
    }
    expect(stepFailed.error.message).toContain(
      `consumer ${RESOLVE_CONSUMER} is not authorized to use credential ${CREDENTIAL_ID}`,
    );
    await expect(fs.promises.access(marker)).rejects.toThrow();
  });
});
