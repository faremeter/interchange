// The childWorkflow spawn-depth ceiling on the REAL in-process spawn path.
//
// `createSidecarRunChild` recurses on itself: a childWorkflow runs its child in
// the same process against the same shared workflow-run repo, threading `depth`
// by value through each rung (no serialization, no reset). So this harness --
// a real on-disk substrate plus the real `createSidecarRunChild` /
// `createInMemorySpawnChild` / `runtimeRun` seam -- exercises the identical spawn
// path a deployed chain runs; the hub deploy-frame and the workflow-host
// subprocess wrapper are the only things a full roundtrip would add, and neither
// is where the depth guard lives.
//
// A nested chain lets depth ACCUMULATE rung over rung until the guard fires,
// rather than pre-loading a single `depth + 1 > max` arithmetic check (that is
// covered by the runLocal and child-depth unit tests). With the ceiling lowered
// to 2, the parent (depth 0) spawns outer (1) and outer spawns mid (2) for real
// -- proving depth climbs past 0 -- and only mid spawning leaf (depth 3) trips
// the guard, landing a clean `StepFailed` that names the offending depth.

import { describe, test, expect, afterAll, beforeAll } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { generateKeyPair } from "@intx/crypto";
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
  childWorkflow,
  defineWorkflow,
  step,
  type WorkflowDefinition,
  type WorkflowEvent,
  unavailableMailSigner,
} from "@intx/workflow";
import {
  createNodeStorageRuntime,
  createIsogitStorage,
} from "@intx/storage-isogit/node";
import { unusedWorkflowClosure } from "@intx/workflow-host/testing";

import { createSnapshotGrantsReader } from "./credentials-backed-authorize";
import {
  createSidecarRunChild,
  type SidecarChildStepInvoker,
} from "./substrate-factory";

const noWake = (): void => undefined;

const REF = "refs/heads/main";
const DEPLOYMENT_ID = "deployment-child-depth";
const WORKFLOW_RUN_REPO_ID: RepoId = {
  kind: "workflow-run",
  id: DEPLOYMENT_ID,
};
const allowAll: AuthorizeFn = () => ({ allowed: true });
const PRINCIPAL: WorkflowRunWorkflowProcessPrincipal = {
  kind: "workflow-process",
  anchorRunId: DEPLOYMENT_ID,
};

const tempDirs: string[] = [];
let signingKey: KeyPair;
// `buildChildRunEnv` reads each spawned rung's `sources.json` eagerly, keyed by
// the rung's rewritten ref -- the `<enclosingId>__<stepId>` handle the deploy
// mints, which accumulates as the chain descends. The intermediate rungs carry
// no agent step, but the read still happens, so stage a minimal file for every
// rung that runs its env: the top (`depth-parent`), outer
// (`depth-parent__spawn`), and mid (`depth-parent__spawn__spawn`). The leaf rung
// is never reached because the guard fires before mid spawns it.
const RUNG_SOURCE_REFS = [
  "depth-parent",
  "depth-parent__spawn",
  "depth-parent__spawn__spawn",
] as const;
let sourcesDataDir: string;

// The guard fires before any step runs, so no invoker is ever called.
const noopInvoker: SidecarChildStepInvoker = () => {
  throw new Error("child-depth: no step should run before the guard fires");
};
const noopOnEvent = (): void => {
  /* the event sink is not asserted in this test */
};

beforeAll(async () => {
  signingKey = await generateKeyPair();
  sourcesDataDir = await makeTempDir("child-depth-assets-");
  for (const ref of RUNG_SOURCE_REFS) {
    await stageSources(ref);
  }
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

async function stageSources(ref: string): Promise<void> {
  const dir = path.join(sourcesDataDir, "assets", "workflow", ref);
  await fs.promises.mkdir(dir, { recursive: true });
  await fs.promises.writeFile(
    path.join(dir, "sources.json"),
    JSON.stringify({
      work: [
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

const evaluateGrantsAdapter: Parameters<
  typeof createSidecarRunChild
>[0]["evaluateGrants"] = async ({ resource, action, grants }) => {
  const result = await evaluateGrants([...grants], resource, action, {
    conditions: "pessimistic",
  });
  return { effect: result.effect, matchingGrants: [], resolvedBy: null };
};

// parent -> outer -> mid -> leaf, each spawning the next inline child. Depths:
// parent 0, outer 1, mid 2, leaf 3. Only the leaf carries an agent step; the
// guard fires before it ever runs.
function nestedChain(): WorkflowDefinition {
  const leaf = defineWorkflow({
    id: "depth-leaf",
    trigger: { type: "manual" },
    steps: {
      work: step({
        agent: defineAgent({
          id: "depth-leaf-agent",
          systemPrompt: "s",
          tools: [],
          capabilities: [],
          inference: { sources: [{ provider: "anthropic", model: "m" }] },
        }),
      }),
    },
  });
  const mid = defineWorkflow({
    id: "depth-mid",
    trigger: { type: "manual" },
    steps: { spawn: childWorkflow({ definition: leaf }) },
  });
  const outer = defineWorkflow({
    id: "depth-outer",
    trigger: { type: "manual" },
    steps: { spawn: childWorkflow({ definition: mid }) },
  });
  return defineWorkflow({
    id: "depth-parent",
    trigger: { type: "manual" },
    steps: { spawn: childWorkflow({ definition: outer }) },
  });
}

async function makeSubstrate(): Promise<ReturnType<typeof createRepoStore>> {
  const dataDir = await makeTempDir("child-depth-substrate-");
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

function reader(substrate: ReturnType<typeof createRepoStore>) {
  return createWorkflowRunRepoStore({
    substrate,
    repoId: WORKFLOW_RUN_REPO_ID,
    principal: PRINCIPAL,
    ref: REF,
  });
}

// The runId of the single child a rung spawned (its `ChildSpawned`).
async function spawnedChildRunId(
  substrate: ReturnType<typeof createRepoStore>,
  runId: string,
): Promise<string> {
  const events: readonly WorkflowEvent[] = await reader(substrate).read(runId);
  const spawned = events.find((e) => e.kind === "ChildSpawned");
  if (spawned === undefined || spawned.kind !== "ChildSpawned") {
    throw new Error(`run ${runId} has no ChildSpawned event`);
  }
  return spawned.childRunId;
}

describe("createSidecarRunChild spawn-depth ceiling", () => {
  test("a chain past the ceiling fails loud naming the offending depth", async () => {
    const substrate = await makeSubstrate();
    const parentRunId = "run-parent";
    await seedRunGrants(substrate, parentRunId, [
      grant("inference.source:anthropic:m", "invoke"),
    ]);

    const runChild = createSidecarRunChild({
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
      invokeStep: noopInvoker,
      evaluateGrants: evaluateGrantsAdapter,
      dataDir: sourcesDataDir,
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
    });

    // Run the top of the chain at depth 0 with the ceiling lowered to 2.
    const topRunId = "run-top";
    const result = await runChild(
      {
        definition: nestedChain(),
        definitionRef: REF,
        childRunId: topRunId,
        input: null,
        parentRunId,
        parentStepId: "s",
        signal: new AbortController().signal,
        depth: 0,
        maxChildSpawnDepth: 2,
        stepPathPrefix: ["s"],
      },
      noopOnEvent,
    );

    // The top run settled failed: the deep spawn was rejected and the failure
    // propagated up every rung's spawn step.
    const event = await result.next(noWake);
    expect(event.kind).toBe("terminal");
    if (event.kind !== "terminal") throw new Error("expected a terminal");
    expect(event.terminalStatus).toBe("failed");

    // Depth climbed for real: the parent spawned outer (depth 1) and outer
    // spawned mid (depth 2) before the guard fired -- two successful in-process
    // spawns, not a single pre-loaded arithmetic trip.
    const outerRunId = await spawnedChildRunId(substrate, topRunId);
    const midRunId = await spawnedChildRunId(substrate, outerRunId);

    // mid (depth 2) spawning leaf (depth 3) tripped the guard: its spawn step
    // failed loud, and the error names the offending depth and ceiling verbatim.
    // mid never committed a ChildSpawned (the guard fires before it).
    const midEvents: readonly WorkflowEvent[] =
      await reader(substrate).read(midRunId);
    expect(midEvents.some((e) => e.kind === "ChildSpawned")).toBe(false);
    const midStepFailed = midEvents.find((e) => e.kind === "StepFailed");
    if (midStepFailed === undefined || midStepFailed.kind !== "StepFailed") {
      throw new Error(`mid run ${midRunId} has no StepFailed event`);
    }
    expect(midStepFailed.error.message).toContain(
      'childWorkflow spawn depth 3 exceeds the maximum 2 at step "spawn"',
    );
  });
});

describe("createSidecarRunChild root grants at depth", () => {
  const resource = "inference.source:anthropic:m";

  function rootSnapshot(grants: readonly GrantRule[]) {
    return {
      steps: [{ stepId: "top", grants, contentHash: "h" }],
    };
  }

  // Each rung's cap keeps every grant, so the leaf holds what the top-level
  // run holds now.
  function makeRunChild(
    substrate: ReturnType<typeof createRepoStore>,
    invokeStep: SidecarChildStepInvoker,
  ) {
    return createSidecarRunChild({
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
      dataDir: sourcesDataDir,
      bodySources: {},
      credentialProviders: createCredentialProviderRegistry(
        builtinCredentialProviders(),
      ),
      collectDeclaredResources: () => new Set([resource]),
      collectDeclaredCredentialConsumers: () => new Set<string>(),
      filterGrantsToDeclaredResources: (parentGrants: readonly unknown[]) =>
        parentGrants,
      closure: unusedWorkflowClosure(),
      directors: createDefaultDirectorRegistry(),
      mailSigner: unavailableMailSigner,
    });
  }

  async function runChain(
    runChild: ReturnType<typeof makeRunChild>,
    parentRunId: string,
    topRunId: string,
    rootGrants: { current: ReturnType<typeof rootSnapshot> | null },
  ) {
    const result = await runChild(
      {
        definition: nestedChain(),
        definitionRef: REF,
        childRunId: topRunId,
        input: null,
        parentRunId,
        parentStepId: "s",
        signal: new AbortController().signal,
        depth: 0,
        maxChildSpawnDepth: 32,
        stepPathPrefix: ["s"],
      },
      noopOnEvent,
      {
        material: { current: null },
        parentGrants: createSnapshotGrantsReader(rootGrants, "test root"),
        hostStop: new AbortController().signal,
      },
    );
    return result.next(noWake);
  }

  beforeAll(async () => {
    await stageSources("depth-parent__spawn__spawn__spawn");
  });

  test("a grandchild rung reads an always decision of the top-level run", async () => {
    const substrate = await makeSubstrate();
    const parentRunId = "run-parent-standing";
    const ask: GrantRule = { ...grant(resource, "invoke"), effect: "ask" };
    await seedRunGrants(substrate, parentRunId, [ask]);
    const decisions: (string | null)[] = [];
    const recordLeaf: SidecarChildStepInvoker = async (req, authorize) => {
      const decision = await authorize(resource, "invoke", req.authzContext);
      decisions.push(decision.effect);
      return { output: null };
    };

    // Each rung's file copies the ask with its id; the top-level run holds the
    // same id as allow, and every rung caps its parent's current grants.
    const event = await runChain(
      makeRunChild(substrate, recordLeaf),
      parentRunId,
      "run-top-standing",
      { current: rootSnapshot([{ ...ask, effect: "allow" }]) },
    );

    expect(event.kind).toBe("terminal");
    if (event.kind !== "terminal") throw new Error("expected a terminal");
    expect(event.terminalStatus).toBe("completed");
    expect(decisions).toEqual(["allow"]);
  });

  test("a grandchild rung loses a root allow on its next call", async () => {
    const substrate = await makeSubstrate();
    const parentRunId = "run-parent-revoke";
    const allow = grant(resource, "invoke");
    await seedRunGrants(substrate, parentRunId, [allow]);
    const rootGrants = { current: rootSnapshot([allow]) };
    const decisions: (string | null)[] = [];
    const revokingLeaf: SidecarChildStepInvoker = async (req, authorize) => {
      for (const revoke of [false, true]) {
        if (revoke) rootGrants.current = rootSnapshot([]);
        const decision = await authorize(resource, "invoke", req.authzContext);
        decisions.push(decision.effect);
      }
      return { output: null };
    };

    const event = await runChain(
      makeRunChild(substrate, revokingLeaf),
      parentRunId,
      "run-top-revoke",
      rootGrants,
    );

    expect(event.kind).toBe("terminal");
    if (event.kind !== "terminal") throw new Error("expected a terminal");
    expect(event.terminalStatus).toBe("completed");
    expect(decisions).toEqual(["allow", null]);
  });
});

describe("createSidecarRunChild per-rung cap", () => {
  const resource = "inference.source:anthropic:m";

  test("a leaf does not get a root allow that a middle rung's cap drops", async () => {
    await stageSources("depth-parent__spawn__spawn__spawn");
    const substrate = await makeSubstrate();
    const parentRunId = "run-parent-per-rung";
    const allow = grant(resource, "invoke");
    await seedRunGrants(substrate, parentRunId, [allow]);
    const decisions: (string | null)[] = [];
    const leafInvoker: SidecarChildStepInvoker = async (req, authorize) => {
      const decision = await authorize(resource, "invoke", req.authzContext);
      decisions.push(decision.effect);
      return { output: null };
    };
    // The middle rung (depth-mid, lifted to ref depth-parent__spawn__spawn)
    // declares nothing; every other rung declares the resource. The cap drops
    // an allow whose resource is undeclared.
    const runChild = createSidecarRunChild({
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
      invokeStep: leafInvoker,
      evaluateGrants: evaluateGrantsAdapter,
      dataDir: sourcesDataDir,
      bodySources: {},
      credentialProviders: createCredentialProviderRegistry(
        builtinCredentialProviders(),
      ),
      collectDeclaredResources: (definition) =>
        definition.id === "depth-parent__spawn__spawn"
          ? new Set<string>()
          : new Set([resource]),
      collectDeclaredCredentialConsumers: () => new Set<string>(),
      filterGrantsToDeclaredResources: (parentGrants, declared) =>
        parentGrants.filter(
          (g) =>
            typeof g === "object" &&
            g !== null &&
            "resource" in g &&
            typeof g.resource === "string" &&
            declared.has(g.resource),
        ),
      closure: unusedWorkflowClosure(),
      directors: createDefaultDirectorRegistry(),
      mailSigner: unavailableMailSigner,
    });
    const rootGrants = {
      current: {
        steps: [{ stepId: "top", grants: [allow], contentHash: "h" }],
      },
    };
    const handle = await runChild(
      {
        definition: nestedChain(),
        definitionRef: REF,
        childRunId: "run-top-per-rung",
        input: null,
        parentRunId,
        parentStepId: "s",
        signal: new AbortController().signal,
        depth: 0,
        maxChildSpawnDepth: 32,
        stepPathPrefix: ["s"],
      },
      noopOnEvent,
      {
        material: { current: null },
        parentGrants: createSnapshotGrantsReader(rootGrants, "test root"),
        hostStop: new AbortController().signal,
      },
    );
    const event = await handle.next(noWake);
    expect(event.kind).toBe("terminal");
    expect(decisions).toEqual([null]);
  });
});
