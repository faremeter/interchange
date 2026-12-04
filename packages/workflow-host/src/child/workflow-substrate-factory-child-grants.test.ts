// A spawned child persists the grant array the injected filter returns.
//
// `createSidecarRunChild` reads the parent run's
// `runs/<parentRunId>/grants.json`, calls both collectors with the
// pre-rewrite body, and writes the filter's array to the child's own
// `runs/<childRunId>/grants.json`. An existing child file is read back and
// the collectors are not called again. A child whose parent has no grants
// file fails closed at spawn. The cap itself lives with the capability walk.
//
// A child that inherits from a top-level run authorizes against the cap of
// the top-level run's current grants, not against its file, so a grant the
// top-level run loses, regains, or changes reaches the child on its next call.

import { describe, test, expect, afterAll, beforeAll } from "bun:test";
import {
  filterGrantsToDeclaredResources,
  type collectDeclaredCredentialConsumers,
  type collectDeclaredResources,
} from "@intx/workflow-deploy/child-grants";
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
import {
  createInMemoryScheduler,
  createInMemoryRepoStore,
  defineWorkflow,
  step,
  type StepInvokeResult,
  type WorkflowDefinition,
  unavailableMailSigner,
} from "@intx/workflow";
import { createWorkflowRunRepoStore, readRunGrants } from "@intx/workflow-host";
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
const DEPLOYMENT_ID = "deployment-child-grants";
const WORKFLOW_RUN_REPO_ID: RepoId = {
  kind: "workflow-run",
  id: DEPLOYMENT_ID,
};
const allowAll: AuthorizeFn = () => ({ allowed: true });
const PRINCIPAL: WorkflowRunWorkflowProcessPrincipal = {
  kind: "workflow-process",
  anchorRunId: DEPLOYMENT_ID,
};

// The child body's single agent declares this inference source, so the
// capability walk emits it as a grant the child body declares -- a parent
// grant for it survives the cap.
const DECLARED_RESOURCE = "inference.source:anthropic:m";
// The child body declares nothing that covers this, so a parent grant for it
// is dropped from the child's inherited set.
const UNDECLARED_RESOURCE = "tool:parent-only";

const tempDirs: string[] = [];
let signingKey: KeyPair;
// The real child runtime resolves each step's inference source from a staged
// `assets/workflow/<ref>/sources.json`. These tests use a recording invoker
// that ignores the sources, but `buildChildRunEnv` reads the file eagerly, so
// stage a minimal one per child definition id these tests spawn.
let childSourcesDataDir: string;

// These tests assert grant capping, not event emission, so the sink is noop.
const noopOnEvent = (): void => {
  /* the event sink is not asserted in these tests */
};

async function stageChildSources(defId: string): Promise<void> {
  const dir = path.join(childSourcesDataDir, "assets", "workflow", defId);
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
}

beforeAll(async () => {
  signingKey = await generateKeyPair();
  childSourcesDataDir = await makeTempDir("child-grants-assets-");
  await stageChildSources("child-wf");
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

// The one-step child definition every spawn in these tests runs. Its single
// agent is toolless and declares the anthropic:m inference source, so
// `DECLARED_RESOURCE` is the one grant the child body declares.
const CHILD_STEP_AGENT_ID = "wallet-spend";
function childDefinition(id: string): WorkflowDefinition {
  const agent = defineAgent({
    id: CHILD_STEP_AGENT_ID,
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

// Grant evaluator that delegates the decision to `@intx/authz` against the
// credentials snapshot's grants alone, so a decision here reflects only the
// capped grant set the child inherited.
const evaluateGrantsAdapter: SidecarRunChildDepsEvaluator = async ({
  resource,
  action,
  grants,
}) => {
  const result = await evaluateGrants([...grants], resource, action, {
    conditions: "pessimistic",
  });
  return { effect: result.effect, matchingGrants: [], resolvedBy: null };
};
type SidecarRunChildDepsEvaluator = Parameters<
  typeof createSidecarRunChild
>[0]["evaluateGrants"];

// Build a real on-disk workflow-run substrate and seed its genesis tree.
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

// Seed a run's grants file the way the hub's `run.grants` delivery does: a
// single `runs/<runId>/grants.json` under the workflow-run repo.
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

// An invoker that authorizes a fixed list of resources against the child's env
// authorize and records each decision, so a test can assert exactly which
// inherited (capped) grants the child holds.
function recordingInvoker(
  record: { decisions: { resource: string; effect: string | null }[] },
  probeResources: readonly string[],
): SidecarChildStepInvoker {
  return async (
    req,
    authorize,
    _stepSources,
    _onEvent,
  ): Promise<StepInvokeResult> => {
    for (const resource of probeResources) {
      const decision = await authorize(resource, "invoke", req.authzContext);
      record.decisions.push({ resource, effect: decision.effect });
    }
    return { output: null };
  };
}

function makeRunChild(
  substrate: ReturnType<typeof createRepoStore>,
  invokeStep: SidecarChildStepInvoker,
  grantCap: {
    collectDeclaredResources: typeof collectDeclaredResources;
    collectDeclaredCredentialConsumers: typeof collectDeclaredCredentialConsumers;
    filterGrantsToDeclaredResources: typeof filterGrantsToDeclaredResources;
  },
): ReturnType<typeof createSidecarRunChild> {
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
    dataDir: childSourcesDataDir,
    bodySources: {},
    credentialProviders: createCredentialProviderRegistry(
      builtinCredentialProviders(),
    ),
    collectDeclaredResources: grantCap.collectDeclaredResources,
    collectDeclaredCredentialConsumers:
      grantCap.collectDeclaredCredentialConsumers,
    filterGrantsToDeclaredResources: grantCap.filterGrantsToDeclaredResources,
    closure: unusedWorkflowClosure(),
    directors: createDefaultDirectorRegistry(),
    mailSigner: unavailableMailSigner,
  });
}

describe("createSidecarRunChild grant capping", () => {
  const complete: SidecarChildStepInvoker = async () => ({ output: null });

  test("calls both collectors with the pre-rewrite body and persists the filter's array", async () => {
    const substrate = await makeSubstrate("child-grants-persist-");
    const parentRunId = "run-parent";
    await seedRunGrants(substrate, parentRunId, [
      grant(DECLARED_RESOURCE, "invoke"),
      grant(UNDECLARED_RESOURCE, "invoke"),
    ]);

    const definition = childDefinition("child-wf");
    const seenResources: WorkflowDefinition[] = [];
    const seenConsumers: WorkflowDefinition[] = [];
    const persisted = [grant("tool:from-the-stub", "invoke")];
    const sentinel = new Set<string>(["tool:sentinel-consumer"]);
    let filteredConsumers: ReadonlySet<string> | undefined;
    const runChild = makeRunChild(substrate, complete, {
      collectDeclaredResources: (body) => {
        seenResources.push(body);
        return new Set<string>();
      },
      collectDeclaredCredentialConsumers: (body) => {
        seenConsumers.push(body);
        return sentinel;
      },
      filterGrantsToDeclaredResources: (_parent, _declared, consumers) => {
        filteredConsumers = consumers;
        return persisted;
      },
    });

    const childRunId = "run-child";
    const result = await runChild(
      {
        definition,
        definitionRef: REF,
        childRunId,
        input: null,
        parentRunId,
        parentStepId: "s",
        signal: new AbortController().signal,
        depth: 1,
        maxChildSpawnDepth: 32,
        stepPathPrefix: ["s"],
      },
      noopOnEvent,
    );

    const event = await result.next(noWake);
    expect(event.kind).toBe("terminal");
    if (event.kind !== "terminal") throw new Error("expected a terminal");
    expect(event.terminalStatus).toBe("completed");
    expect(seenResources).toEqual([definition]);
    expect(seenConsumers).toEqual([definition]);
    expect(filteredConsumers).toBe(sentinel);
    const childGrants = await readRunGrants({
      repoStore: substrate,
      anchorRunId: DEPLOYMENT_ID,
      runId: childRunId,
    });
    expect(childGrants).toEqual(persisted);
  });

  test("a second build of a child before its first events reuses the staged grants", async () => {
    const substrate = await makeSubstrate("child-grants-staged-");
    const parentRunId = "run-parent";
    await seedRunGrants(substrate, parentRunId, [
      grant(DECLARED_RESOURCE, "invoke"),
    ]);
    let filters = 0;
    const staged = [grant("tool:staged", "invoke")];
    const runChild = makeRunChild(substrate, complete, {
      collectDeclaredResources: () => new Set<string>(),
      collectDeclaredCredentialConsumers: () => new Set<string>(),
      filterGrantsToDeclaredResources: () => {
        filters += 1;
        return filters === 1 ? staged : [grant("tool:recomputed", "invoke")];
      },
    });
    const args = {
      definition: childDefinition("child-wf"),
      definitionRef: REF,
      childRunId: "run-child",
      input: null,
      parentRunId,
      parentStepId: "s",
      signal: new AbortController().signal,
      depth: 1,
      maxChildSpawnDepth: 32,
      stepPathPrefix: ["s"],
    };
    await runChild(args, noopOnEvent);
    const second = await runChild(args, noopOnEvent);
    expect(filters).toBe(1);

    const event = await second.next(noWake);
    if (event.kind !== "terminal") throw new Error("expected a terminal");
    expect(
      await readRunGrants({
        repoStore: substrate,
        anchorRunId: DEPLOYMENT_ID,
        runId: "run-child",
      }),
    ).toEqual(staged);
  });

  test("an existing child grants file is read back, not recomputed (write-once)", async () => {
    const substrate = await makeSubstrate("child-grants-write-once-");
    const parentRunId = "run-parent";
    await seedRunGrants(substrate, parentRunId, [
      grant(DECLARED_RESOURCE, "invoke"),
    ]);

    const childRunId = "run-child";
    const sentinel = grant("inference.source:sentinel:preseeded", "invoke");
    await seedRunGrants(substrate, childRunId, [sentinel]);

    const record = {
      decisions: [] as { resource: string; effect: string | null }[],
    };
    let collected = 0;
    let consumersCollected = 0;
    const runChild = makeRunChild(
      substrate,
      recordingInvoker(record, [DECLARED_RESOURCE]),
      {
        collectDeclaredResources: () => {
          collected += 1;
          return new Set<string>();
        },
        collectDeclaredCredentialConsumers: () => {
          consumersCollected += 1;
          return new Set<string>();
        },
        filterGrantsToDeclaredResources: () => {
          throw new Error("filter must not run when the child file exists");
        },
      },
    );

    const result = await runChild(
      {
        definition: childDefinition("child-wf"),
        definitionRef: REF,
        childRunId,
        input: null,
        parentRunId,
        parentStepId: "s",
        signal: new AbortController().signal,
        depth: 1,
        maxChildSpawnDepth: 32,
        stepPathPrefix: ["s"],
      },
      noopOnEvent,
    );

    const event = await result.next(noWake);
    expect(event.kind).toBe("terminal");
    if (event.kind !== "terminal") throw new Error("expected a terminal");
    expect(event.terminalStatus).toBe("completed");
    expect(collected).toBe(0);
    expect(consumersCollected).toBe(0);
    const childGrants = await readRunGrants({
      repoStore: substrate,
      anchorRunId: DEPLOYMENT_ID,
      runId: childRunId,
    });
    expect(childGrants).toEqual([sentinel]);
    expect(record.decisions).toEqual([
      { resource: DECLARED_RESOURCE, effect: null },
    ]);
  });

  test("a child whose parent has no grants file fails closed at spawn", async () => {
    const substrate = await makeSubstrate("child-grants-absent-");
    const parentRunId = "run-parent-ungranted";

    const record = {
      decisions: [] as { resource: string; effect: string | null }[],
    };
    let collected = 0;
    let consumersCollected = 0;
    const runChild = makeRunChild(
      substrate,
      recordingInvoker(record, [DECLARED_RESOURCE]),
      {
        collectDeclaredResources: () => {
          collected += 1;
          return new Set<string>();
        },
        collectDeclaredCredentialConsumers: () => {
          consumersCollected += 1;
          return new Set<string>();
        },
        filterGrantsToDeclaredResources: () => {
          throw new Error(
            "filter must not run when the parent file is missing",
          );
        },
      },
    );

    await expect(
      runChild(
        {
          definition: childDefinition("child-wf"),
          definitionRef: REF,
          childRunId: "run-child",
          input: null,
          parentRunId,
          parentStepId: "s",
          signal: new AbortController().signal,
          depth: 1,
          maxChildSpawnDepth: 32,
          stepPathPrefix: ["s"],
        },
        noopOnEvent,
      ),
    ).rejects.toThrow(/has no grants file/);
    expect(collected).toBe(0);
    expect(consumersCollected).toBe(0);
    expect(record.decisions).toEqual([]);
  });
});

describe("createSidecarRunChild root grants", () => {
  const ASK_ID = "grt-ask-declared";
  const UNDECLARED_ASK_ID = "grt-ask-undeclared";
  const askDeclared: GrantRule = {
    ...grant(DECLARED_RESOURCE, "invoke"),
    id: ASK_ID,
    effect: "ask",
  };
  const askUndeclared: GrantRule = {
    ...grant(UNDECLARED_RESOURCE, "invoke"),
    id: UNDECLARED_ASK_ID,
    effect: "ask",
  };
  // A creator-origin allow on the declared resource, the only row for it.
  const allowDeclared = grant(DECLARED_RESOURCE, "invoke");
  // The real cap: the child declares DECLARED_RESOURCE only.
  const declaredCap = {
    collectDeclaredResources: () => new Set([DECLARED_RESOURCE]),
    collectDeclaredCredentialConsumers: () => new Set<string>(),
    filterGrantsToDeclaredResources,
  };

  function rootSnapshot(grants: readonly GrantRule[]) {
    return {
      steps: [{ stepId: "top", grants, contentHash: "h" }],
    };
  }

  function decided(rule: GrantRule, effect: GrantRule["effect"]): GrantRule {
    return { ...rule, effect };
  }

  type DecisionRecord = {
    decisions: { resource: string; effect: string | null }[];
  };

  function newRecord(): DecisionRecord {
    return { decisions: [] };
  }

  // An invoker that checks `resources`, then for each swap runs it and checks
  // them again, recording each decision.
  function swappingInvoker(
    record: DecisionRecord,
    resources: readonly string[],
    swaps: readonly (() => void)[],
  ): SidecarChildStepInvoker {
    return async (req, authorize): Promise<StepInvokeResult> => {
      for (const swap of [undefined, ...swaps]) {
        swap?.();
        for (const resource of resources) {
          const decision = await authorize(
            resource,
            "invoke",
            req.authzContext,
          );
          record.decisions.push({ resource, effect: decision.effect });
        }
      }
      return { output: null };
    };
  }

  async function spawn(
    substrate: ReturnType<typeof createRepoStore>,
    invokeStep: SidecarChildStepInvoker,
    parentRunId: string,
    childRunId: string,
    rootGrants: { current: ReturnType<typeof rootSnapshot> | null },
  ) {
    const runChild = makeRunChild(substrate, invokeStep, declaredCap);
    const handle = await runChild(
      {
        definition: childDefinition("child-wf"),
        definitionRef: REF,
        childRunId,
        input: null,
        parentRunId,
        parentStepId: "s",
        signal: new AbortController().signal,
        depth: 1,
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
    return handle.next(noWake);
  }

  test("a live child reads an always decision on its next step, and its grants file is unchanged", async () => {
    const substrate = await makeSubstrate("child-root-always-");
    const parentRunId = "run-parent-always";
    const childRunId = "run-child-always";
    await seedRunGrants(substrate, parentRunId, [askDeclared, askUndeclared]);
    const rootGrants = {
      current: rootSnapshot([askDeclared, askUndeclared]),
    };
    const record = newRecord();

    const event = await spawn(
      substrate,
      swappingInvoker(
        record,
        [DECLARED_RESOURCE, UNDECLARED_RESOURCE],
        [
          () => {
            // An always approve on both tools, as the top-level grants update
            // carries it: a new snapshot object.
            rootGrants.current = rootSnapshot([
              decided(askDeclared, "allow"),
              decided(askUndeclared, "allow"),
            ]);
          },
        ],
      ),
      parentRunId,
      childRunId,
      rootGrants,
    );

    expect(event.kind).toBe("terminal");
    // The cap keeps every ask, so both tools ask first. After the decision the
    // declared tool is allowed. The cap drops the allow on the undeclared tool,
    // so the child holds no row for it and the evaluator decides nothing.
    expect(record.decisions).toEqual([
      { resource: DECLARED_RESOURCE, effect: "ask" },
      { resource: UNDECLARED_RESOURCE, effect: "ask" },
      { resource: DECLARED_RESOURCE, effect: "allow" },
      { resource: UNDECLARED_RESOURCE, effect: null },
    ]);
    expect(
      await readRunGrants({
        repoStore: substrate,
        anchorRunId: DEPLOYMENT_ID,
        runId: childRunId,
      }),
    ).toEqual([askDeclared, askUndeclared]);
  });

  test("a reject with scope always turns the child ask into deny, declared or not", async () => {
    const substrate = await makeSubstrate("child-root-deny-");
    const parentRunId = "run-parent-deny";
    await seedRunGrants(substrate, parentRunId, [askDeclared, askUndeclared]);
    const rootGrants = {
      current: rootSnapshot([askDeclared, askUndeclared]),
    };
    const record = newRecord();

    await spawn(
      substrate,
      swappingInvoker(
        record,
        [DECLARED_RESOURCE, UNDECLARED_RESOURCE],
        [
          () => {
            rootGrants.current = rootSnapshot([
              decided(askDeclared, "deny"),
              decided(askUndeclared, "deny"),
            ]);
          },
        ],
      ),
      parentRunId,
      "run-child-deny",
      rootGrants,
    );

    expect(record.decisions.slice(2)).toEqual([
      { resource: DECLARED_RESOURCE, effect: "deny" },
      { resource: UNDECLARED_RESOURCE, effect: "deny" },
    ]);
  });

  test("a root allow removed mid-run is denied on the next call", async () => {
    const substrate = await makeSubstrate("child-root-revoke-");
    const parentRunId = "run-parent-revoke";
    await seedRunGrants(substrate, parentRunId, [allowDeclared]);
    const rootGrants = { current: rootSnapshot([allowDeclared]) };
    const record = newRecord();

    await spawn(
      substrate,
      swappingInvoker(
        record,
        [DECLARED_RESOURCE],
        [
          () => {
            rootGrants.current = rootSnapshot([]);
          },
        ],
      ),
      parentRunId,
      "run-child-revoke",
      rootGrants,
    );

    expect(record.decisions).toEqual([
      { resource: DECLARED_RESOURCE, effect: "allow" },
      { resource: DECLARED_RESOURCE, effect: null },
    ]);
  });

  test("a root allow regained with a new id is allowed on the next call", async () => {
    const substrate = await makeSubstrate("child-root-regain-");
    const parentRunId = "run-parent-regain";
    await seedRunGrants(substrate, parentRunId, [allowDeclared]);
    const rootGrants = { current: rootSnapshot([allowDeclared]) };
    const record = newRecord();

    await spawn(
      substrate,
      swappingInvoker(
        record,
        [DECLARED_RESOURCE],
        [
          () => {
            rootGrants.current = rootSnapshot([]);
          },
          () => {
            rootGrants.current = rootSnapshot([
              { ...allowDeclared, id: "grt-regained" },
            ]);
          },
        ],
      ),
      parentRunId,
      "run-child-regain",
      rootGrants,
    );

    expect(record.decisions).toEqual([
      { resource: DECLARED_RESOURCE, effect: "allow" },
      { resource: DECLARED_RESOURCE, effect: null },
      { resource: DECLARED_RESOURCE, effect: "allow" },
    ]);
  });

  test("a root allow changed to deny with the same id is denied on the next call", async () => {
    const substrate = await makeSubstrate("child-root-patch-");
    const parentRunId = "run-parent-patch";
    await seedRunGrants(substrate, parentRunId, [allowDeclared]);
    const rootGrants = { current: rootSnapshot([allowDeclared]) };
    const record = newRecord();

    await spawn(
      substrate,
      swappingInvoker(
        record,
        [DECLARED_RESOURCE],
        [
          () => {
            rootGrants.current = rootSnapshot([decided(allowDeclared, "deny")]);
          },
        ],
      ),
      parentRunId,
      "run-child-patch",
      rootGrants,
    );

    expect(record.decisions).toEqual([
      { resource: DECLARED_RESOURCE, effect: "allow" },
      { resource: DECLARED_RESOURCE, effect: "deny" },
    ]);
  });

  test("a resumed child whose top-level run already holds the decision reads it", async () => {
    const substrate = await makeSubstrate("child-root-resume-");
    const parentRunId = "run-parent-resume";
    const childRunId = "run-child-resume";
    // The child file was born before the decision, so it still holds ask.
    await seedRunGrants(substrate, childRunId, [askDeclared]);
    const record = newRecord();

    await spawn(
      substrate,
      recordingInvoker(record, [DECLARED_RESOURCE]),
      parentRunId,
      childRunId,
      { current: rootSnapshot([decided(askDeclared, "allow")]) },
    );

    expect(record.decisions).toEqual([
      { resource: DECLARED_RESOURCE, effect: "allow" },
    ]);
    expect(
      await readRunGrants({
        repoStore: substrate,
        anchorRunId: DEPLOYMENT_ID,
        runId: childRunId,
      }),
    ).toEqual([askDeclared]);
  });

  test("a resumed child whose file holds an allow the top-level run lost is denied", async () => {
    const substrate = await makeSubstrate("child-root-resume-lost-");
    const parentRunId = "run-parent-resume-lost";
    const childRunId = "run-child-resume-lost";
    await seedRunGrants(substrate, childRunId, [allowDeclared]);
    const record = newRecord();

    await spawn(
      substrate,
      recordingInvoker(record, [DECLARED_RESOURCE]),
      parentRunId,
      childRunId,
      { current: rootSnapshot([]) },
    );

    expect(record.decisions).toEqual([
      { resource: DECLARED_RESOURCE, effect: null },
    ]);
  });

  test("a child whose top-level run has no active snapshot fails its step", async () => {
    const substrate = await makeSubstrate("child-root-null-");
    const parentRunId = "run-parent-null";
    await seedRunGrants(substrate, parentRunId, [askDeclared]);
    const childRunId = "run-child-null";
    const record = newRecord();

    const event = await spawn(
      substrate,
      recordingInvoker(record, [DECLARED_RESOURCE]),
      parentRunId,
      childRunId,
      { current: null },
    );

    expect(event.kind).toBe("terminal");
    if (event.kind !== "terminal") throw new Error("expected a terminal");
    expect(event.terminalStatus).toBe("failed");
    expect(record.decisions).toEqual([]);
    const events = await createWorkflowRunRepoStore({
      substrate,
      repoId: WORKFLOW_RUN_REPO_ID,
      principal: PRINCIPAL,
      ref: REF,
    }).read(childRunId);
    const stepFailed = events.find((e) => e.kind === "StepFailed");
    if (stepFailed === undefined || stepFailed.kind !== "StepFailed") {
      throw new Error(`child run ${childRunId} has no StepFailed event`);
    }
    expect(stepFailed.error.message).toContain(
      "no credentials snapshot is active",
    );
    expect(stepFailed.error.message).toContain("for step s:");
  });
});
