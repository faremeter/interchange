import { describe, test, expect } from "bun:test";
import { type } from "arktype";

import {
  defineAgent,
  defineTool,
  toolFactoryMeta,
  type AgentDefinition,
  type AnnotatedToolFactory,
  type InferencePreference,
  type ToolDeclaration,
} from "@intx/agent";
import {
  action,
  awaitSignal,
  childWorkflow,
  defineWorkflow,
  escalation,
  gate,
  hashDefinition,
  loop,
  map,
  onTrigger,
  sleep,
  step,
  type BodyFailurePolicy,
  type DrainBehavior,
  type Primitive,
  type StepPrimitive,
  type WorkflowDefinition,
} from "./definition/index";
import {
  WorkflowProjectionDefinition,
  WorkflowStep,
} from "@intx/types/sidecar";
import {
  canonicalJsonStringify,
  computeWireDefinitionHash,
} from "@intx/types/wire-definition-hash";
import type { InboundMailPolicy } from "@intx/types/inbound-mail-policy";
import type { MailAccept } from "@intx/types/mail-accept";

import type { PluginToolDefinitions } from "./declared-plugins";
import {
  computeLiveDefinitionHash,
  projectLiveToInert,
  type InertStepStep,
} from "./live-inert-projector";

// ---------------------------------------------------------------------------
// Corpus builders
// ---------------------------------------------------------------------------

function mkTool(
  id: string,
  definitions: readonly ToolDeclaration[],
  requires: readonly string[] = [],
): AnnotatedToolFactory {
  return defineTool({
    id,
    requires,
    definitions,
    factory: () => ({
      definitions: [],
      run: async () => ({ callId: "c", content: "" }),
    }),
  });
}

const alphaTool = mkTool(
  "test/alpha",
  [{ name: "alpha_read" }, { name: "alpha_write", approval: "ask" }],
  ["storage"],
);
const betaTool = mkTool("test/beta", [{ name: "beta_do" }]);
// Same declarations as `alphaTool` plus one extra tool name.
const alphaToolPlus = mkTool(
  "test/alpha",
  [
    { name: "alpha_read" },
    { name: "alpha_write", approval: "ask" },
    { name: "alpha_extra" },
  ],
  ["storage"],
);
// Same as `alphaTool` but `alpha_write` no longer requires approval.
const alphaToolNoApproval = mkTool(
  "test/alpha",
  [{ name: "alpha_read" }, { name: "alpha_write" }],
  ["storage"],
);
// Same declarations as `betaTool` under a different factory id.
const gammaTool = mkTool("test/gamma", [{ name: "beta_do" }]);

function mkAgent(
  factories: readonly AnnotatedToolFactory[],
  capabilities: readonly string[],
  sources: readonly InferencePreference[],
): AgentDefinition {
  return defineAgent({
    id: "agent_main",
    systemPrompt: "main agent",
    tools: factories,
    capabilities,
    inference: { sources },
  });
}

const OPENAI: InferencePreference = { provider: "openai", model: "gpt-4o" };

const baseCapabilities = ["web.fetch:acme.test"] as const;

function mkSingleStep(agent: AgentDefinition): WorkflowDefinition {
  return defineWorkflow({
    id: "wf_main",
    trigger: { type: "mail", to: "wf@acme.test" },
    steps: { main: step({ agent }) },
  });
}

/** The baseline workflow: one step, a two-factory agent, one model source. */
function baseWorkflow(): WorkflowDefinition {
  return mkSingleStep(
    mkAgent([alphaTool, betaTool], baseCapabilities, [OPENAI]),
  );
}

const LSP_PLUGIN = "@intx/tools-lsp";
const LSP_TOOLS: PluginToolDefinitions = new Map([
  [LSP_PLUGIN, [{ name: "lsp" }]],
]);

/** The baseline agent plus one declared plugin package. */
function mkPluginAgent(): AgentDefinition {
  return defineAgent({
    id: "agent_main",
    systemPrompt: "main agent",
    tools: [alphaTool, betaTool],
    plugins: [LSP_PLUGIN],
    capabilities: [...baseCapabilities],
    inference: { sources: [OPENAI] },
  });
}

function mainStepOf(
  definition: WorkflowDefinition,
  pluginTools?: PluginToolDefinitions,
): InertStepStep {
  const projection = projectLiveToInert(definition, pluginTools);
  const main = projection.steps["main"];
  if (main === undefined || main.kind !== "step") {
    throw new Error("expected a projected `step` at key `main`");
  }
  return main;
}

function toolNamesOf(step_: InertStepStep): string[] {
  return step_.agent.toolFactories.flatMap((factory) =>
    factory.definitions.map((declaration) => declaration.name),
  );
}

// ---------------------------------------------------------------------------
// Grant-surface reification
// ---------------------------------------------------------------------------

describe("grant-surface reification", () => {
  test("projects a plain-data entry for every tool declaration name", () => {
    const main = mainStepOf(baseWorkflow());
    const names = toolNamesOf(main);
    // Positive assertion on the names themselves. A "grant set is non-empty"
    // check would pass on the toolFactories:[null] bug; naming each grant is
    // the only assertion that catches a silently-lost grant surface.
    expect(names).toContain("alpha_read");
    expect(names).toContain("alpha_write");
    expect(names).toContain("beta_do");
  });

  test("carries the approval flag per declaration", () => {
    const main = mainStepOf(baseWorkflow());
    const declarations = main.agent.toolFactories.flatMap(
      (factory) => factory.definitions,
    );
    const alphaWrite = declarations.find((d) => d.name === "alpha_write");
    const alphaRead = declarations.find((d) => d.name === "alpha_read");
    expect(alphaWrite?.approval).toBe("ask");
    expect(alphaRead?.approval).toBeUndefined();
  });

  test("N factories produce N non-null entries with their ids", () => {
    const main = mainStepOf(baseWorkflow());
    expect(main.agent.toolFactories).toHaveLength(2);
    for (const factory of main.agent.toolFactories) {
      expect(factory).not.toBeNull();
      expect(typeof factory.id).toBe("string");
      expect(factory.id.length).toBeGreaterThan(0);
    }
    expect(main.agent.toolFactories.map((f) => f.id)).toEqual([
      "test/alpha",
      "test/beta",
    ]);
  });

  test("canonicalizes model sources to (provider, model)", () => {
    const main = mainStepOf(baseWorkflow());
    expect(main.agent.modelSources).toEqual([
      { provider: "openai", model: "gpt-4o" },
    ]);
  });

  test("projects each declared plugin with the tools loaded for it", () => {
    const tools: PluginToolDefinitions = new Map([
      [LSP_PLUGIN, [{ name: "lsp" }, { name: "lsp_fix", approval: "ask" }]],
    ]);
    const main = mainStepOf(mkSingleStep(mkPluginAgent()), tools);
    expect(main.agent.plugins).toEqual([
      {
        name: LSP_PLUGIN,
        definitions: [{ name: "lsp" }, { name: "lsp_fix", approval: "ask" }],
      },
    ]);
  });

  test("throws when a declared plugin has no loaded tools", () => {
    expect(() => projectLiveToInert(mkSingleStep(mkPluginAgent()))).toThrow(
      /declares plugin "@intx\/tools-lsp" but no tool declarations were loaded/,
    );
  });

  test("omits plugins from the projection when the agent declares none", () => {
    const main = mainStepOf(baseWorkflow());
    expect(main.agent.plugins).toBeUndefined();
  });
});

// ---------------------------------------------------------------------------
// Hash sensitivity to the grant surface
// ---------------------------------------------------------------------------

describe("hash binds to the grant surface", () => {
  test("hash(with-tools) != hash(with-tools-stripped)", async () => {
    const withTools = baseWorkflow();
    const stripped = mkSingleStep(mkAgent([], baseCapabilities, [OPENAI]));
    expect(await computeLiveDefinitionHash(withTools)).not.toBe(
      await computeLiveDefinitionHash(stripped),
    );
  });

  // Each grant-surface mutation must move BOTH the projection bytes and the
  // hash. Testing the projection change alone would not prove the hash is
  // bound to the surface; testing the hash alone would not prove the surface
  // is what moved it.
  const baselineWorkflow = baseWorkflow();
  const baselineBytes = canonicalJsonStringify(
    projectLiveToInert(baselineWorkflow),
  );

  async function expectGrantMutation(
    mutated: WorkflowDefinition,
    pluginTools?: PluginToolDefinitions,
  ): Promise<void> {
    const mutatedBytes = canonicalJsonStringify(
      projectLiveToInert(mutated, pluginTools),
    );
    expect(mutatedBytes).not.toBe(baselineBytes);
    expect(await computeLiveDefinitionHash(mutated, pluginTools)).not.toBe(
      await computeLiveDefinitionHash(baselineWorkflow),
    );
  }

  test("adding a tool name changes projection and hash", async () => {
    await expectGrantMutation(
      mkSingleStep(
        mkAgent([alphaToolPlus, betaTool], baseCapabilities, [OPENAI]),
      ),
    );
  });

  test("declaring a credential changes projection and hash", async () => {
    const alphaWithCredential = defineTool({
      ...toolFactoryMeta(alphaTool),
      credentials: [{ handle: "api-token" }],
      factory: alphaTool,
    });
    await expectGrantMutation(
      mkSingleStep(
        mkAgent([alphaWithCredential, betaTool], baseCapabilities, [OPENAI]),
      ),
    );
  });

  test("an empty credentials list keeps projection and hash", async () => {
    const alphaWithNone = defineTool({
      ...toolFactoryMeta(alphaTool),
      credentials: [],
      factory: alphaTool,
    });
    const unchanged = mkSingleStep(
      mkAgent([alphaWithNone, betaTool], baseCapabilities, [OPENAI]),
    );
    expect(canonicalJsonStringify(projectLiveToInert(unchanged))).toBe(
      baselineBytes,
    );
  });

  test("refuses a hand-built factory with an invalid credential declaration", () => {
    // `defineTool` would refuse the duplicate handle; a factory built by hand
    // skips it, so the projector checks the declaration itself.
    const handBuilt = Object.assign(alphaTool.bind(null), {
      ...toolFactoryMeta(alphaTool),
      credentials: [{ handle: "api-token" }, { handle: "api-token" }],
    });
    expect(() =>
      projectLiveToInert(
        mkSingleStep(
          mkAgent([handBuilt, betaTool], baseCapabilities, [OPENAI]),
        ),
      ),
    ).toThrow(/carries a corrupt credential declaration/);
  });

  test("flipping an approval flag changes projection and hash", async () => {
    await expectGrantMutation(
      mkSingleStep(
        mkAgent([alphaToolNoApproval, betaTool], baseCapabilities, [OPENAI]),
      ),
    );
  });

  test("swapping a factory id changes projection and hash", async () => {
    await expectGrantMutation(
      mkSingleStep(mkAgent([alphaTool, gammaTool], baseCapabilities, [OPENAI])),
    );
  });

  test("a step inference selector projects and changes the hash", async () => {
    const inference = { from: "trigger.payload.inference" };
    const withInference = defineWorkflow({
      id: "wf_main",
      trigger: { type: "mail", to: "wf@acme.test" },
      steps: {
        main: step({
          agent: mkAgent([alphaTool, betaTool], baseCapabilities, [OPENAI]),
          inference,
        }),
      },
    });
    expect(mainStepOf(withInference).inference).toEqual(inference);
    expect(mainStepOf(baseWorkflow())).not.toHaveProperty("inference");
    await expectGrantMutation(withInference);
  });

  test("a step that sets replyByMail projects it and changes the hash", async () => {
    const withReply = defineWorkflow({
      id: "wf_main",
      trigger: { type: "mail", to: "wf@acme.test" },
      steps: {
        main: step({
          agent: mkAgent([alphaTool, betaTool], baseCapabilities, [OPENAI]),
          replyByMail: true,
        }),
      },
    });
    expect(mainStepOf(withReply).replyByMail).toBe(true);
    await expectGrantMutation(withReply);
  });

  // An unset option adds no key to the projection, so a definition that does
  // not set it keeps its definition hash.
  test("a step that does not set replyByMail projects no replyByMail", () => {
    expect(mainStepOf(baselineWorkflow)).not.toHaveProperty("replyByMail");
    expect(baselineBytes).not.toContain("replyByMail");
  });

  test("adding a declared plugin package changes projection and hash", async () => {
    // A plugin package contributes tool grants the operator approves, so a
    // tampered plugin set must move the hashed surface and fail re-verify.
    await expectGrantMutation(mkSingleStep(mkPluginAgent()), LSP_TOOLS);
  });

  test("adding a capability changes projection and hash", async () => {
    await expectGrantMutation(
      mkSingleStep(
        mkAgent(
          [alphaTool, betaTool],
          ["web.fetch:acme.test", "web.fetch:beta.test"],
          [OPENAI],
        ),
      ),
    );
  });

  test("changing provider or model changes projection and hash", async () => {
    await expectGrantMutation(
      mkSingleStep(
        mkAgent([alphaTool, betaTool], baseCapabilities, [
          { provider: "anthropic", model: "claude-3-7-sonnet" },
        ]),
      ),
    );
  });

  test("adding a credential binding changes projection and hash", async () => {
    // A binding names WHICH provider-backed credential the code may request;
    // it is part of the operator-approved surface, so it must move both the
    // projection bytes and the hash. Same agent/steps as the baseline -- only
    // the binding differs -- so the binding is the isolated mover.
    await expectGrantMutation(
      defineWorkflow({
        id: "wf_main",
        trigger: { type: "mail", to: "wf@acme.test" },
        steps: {
          main: step({
            agent: mkAgent([alphaTool, betaTool], baseCapabilities, [OPENAI]),
          }),
        },
        credentialBindings: [
          {
            package: "test/alpha",
            handle: "api_key",
            provider: "openai",
            locator: "tenant",
          },
        ],
      }),
    );
  });
});

// A new plugin version can change its tools while the workflow code, and so
// the declared plugin names, stay the same.
describe("hash binds to each declared plugin's tools", () => {
  const definition = mkSingleStep(mkPluginAgent());

  async function expectPluginToolsMutation(
    tools: readonly ToolDeclaration[],
  ): Promise<void> {
    const mutated: PluginToolDefinitions = new Map([[LSP_PLUGIN, tools]]);
    expect(
      canonicalJsonStringify(projectLiveToInert(definition, mutated)),
    ).not.toBe(
      canonicalJsonStringify(projectLiveToInert(definition, LSP_TOOLS)),
    );
    expect(await computeLiveDefinitionHash(definition, mutated)).not.toBe(
      await computeLiveDefinitionHash(definition, LSP_TOOLS),
    );
  }

  test("a plugin adding a tool changes projection and hash", async () => {
    await expectPluginToolsMutation([{ name: "lsp" }, { name: "lsp_fix" }]);
  });

  test("a plugin dropping a tool changes projection and hash", async () => {
    await expectPluginToolsMutation([]);
  });

  test("a plugin gating a tool behind approval changes projection and hash", async () => {
    await expectPluginToolsMutation([{ name: "lsp", approval: "ask" }]);
  });

  test("the same plugin tools hash identically", async () => {
    const reloaded: PluginToolDefinitions = new Map([
      [LSP_PLUGIN, [{ name: "lsp" }]],
    ]);
    expect(await computeLiveDefinitionHash(definition, reloaded)).toBe(
      await computeLiveDefinitionHash(definition, LSP_TOOLS),
    );
  });
});

// ---------------------------------------------------------------------------
// Wire boundary preserves credentialBindings (the `"+": "delete"` guard)
// ---------------------------------------------------------------------------

describe("wire validator preserves credentialBindings", () => {
  test("a projected binding survives WorkflowProjectionDefinition validation", () => {
    // `WorkflowProjectionDefinition` carries `"+": "delete"`, so any key it
    // does not declare is stripped at the wire boundary. If the projector
    // emitted `credentialBindings` but the schema omitted it, the binding
    // would vanish between the hub-resolved projection and the one the sidecar
    // validates -- silently, with no error. Round-trip a projected definition
    // through the schema and assert the binding survives.
    const binding = {
      package: "test/alpha",
      handle: "api_key",
      provider: "openai",
      locator: "tenant",
    } as const;
    const projection = projectLiveToInert(
      defineWorkflow({
        id: "wf_main",
        trigger: { type: "mail", to: "wf@acme.test" },
        steps: {
          main: step({
            agent: mkAgent([alphaTool], baseCapabilities, [OPENAI]),
          }),
        },
        credentialBindings: [binding],
      }),
    );
    const validated = WorkflowProjectionDefinition(projection);
    if (validated instanceof type.errors) {
      throw new Error(
        `projection failed the wire schema: ${validated.summary}`,
      );
    }
    expect(validated.credentialBindings).toEqual([binding]);
  });

  test("a projected action binding survives WorkflowProjectionDefinition validation", () => {
    const binding = {
      action: "pushRelease",
      handle: "api_key",
      provider: "openai",
      locator: "tenant",
    } as const;
    const projection = projectLiveToInert(
      defineWorkflow({
        id: "wf_main",
        trigger: { type: "mail", to: "wf@acme.test" },
        steps: {
          main: step({
            agent: mkAgent([alphaTool], baseCapabilities, [OPENAI]),
          }),
        },
        credentialBindings: [binding],
      }),
    );
    const validated = WorkflowProjectionDefinition(projection);
    if (validated instanceof type.errors) {
      throw new Error(
        `projection failed the wire schema: ${validated.summary}`,
      );
    }
    expect(validated.credentialBindings).toEqual([binding]);
  });
});

// ---------------------------------------------------------------------------
// Credentials excluded from the hashed preimage
// ---------------------------------------------------------------------------

describe("credential material is excluded", () => {
  test("rotating per-source parameters is a hash no-op", async () => {
    const v1 = mkSingleStep(
      mkAgent([alphaTool], baseCapabilities, [
        {
          provider: "openai",
          model: "gpt-4o",
          parameters: { apiKeyRef: "v1" },
        },
      ]),
    );
    const v2 = mkSingleStep(
      mkAgent([alphaTool], baseCapabilities, [
        {
          provider: "openai",
          model: "gpt-4o",
          parameters: { apiKeyRef: "v2" },
        },
      ]),
    );
    // A credential/parameter rotation must not trip re-verify: the projection
    // keeps only the (provider, model) identity, so the two hash equal.
    expect(await computeLiveDefinitionHash(v1)).toBe(
      await computeLiveDefinitionHash(v2),
    );
    const main = mainStepOf(v1);
    expect(main.agent.modelSources).toEqual([
      { provider: "openai", model: "gpt-4o" },
    ]);
    expect(canonicalJsonStringify(projectLiveToInert(v1))).not.toContain(
      "apiKeyRef",
    );
  });
});

// ---------------------------------------------------------------------------
// No-op mutations do not move the hash
// ---------------------------------------------------------------------------

function reorderKeysDeep(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(reorderKeysDeep);
  }
  if (value !== null && typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value).reverse()) {
      out[k] = reorderKeysDeep(v);
    }
    return out;
  }
  return value;
}

describe("no-op mutations do not move the hash", () => {
  test("key reordering leaves the hash unchanged", async () => {
    const projection = projectLiveToInert(baseWorkflow());
    const reordered = reorderKeysDeep(projection);
    expect(await computeWireDefinitionHash(reordered)).toBe(
      await computeWireDefinitionHash(projection),
    );
  });

  test("whitespace differences leave the hash unchanged", async () => {
    const projection = projectLiveToInert(baseWorkflow());
    const spaced: unknown = JSON.parse(JSON.stringify(projection, null, 4));
    expect(await computeWireDefinitionHash(spaced)).toBe(
      await computeWireDefinitionHash(projection),
    );
  });
});

// ---------------------------------------------------------------------------
// Unreifiable / corrupt shapes fail loud
// ---------------------------------------------------------------------------

describe("unreifiable shapes throw", () => {
  test("an unknown step kind throws rather than projecting to null", () => {
    const raw: unknown = {
      id: "wf_bad",
      triggers: [{ type: "manual" }],
      stepOrder: ["s"],
      steps: { s: { kind: "teleport", id: "s" } },
    };
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- deliberately-invalid input to exercise the fail-loud path
    const bad = raw as WorkflowDefinition;
    expect(() => projectLiveToInert(bad)).toThrow(/unknown kind/);
  });

  test("a tool factory that reified to null throws", () => {
    const raw: unknown = {
      id: "wf_nullfac",
      triggers: [{ type: "manual" }],
      stepOrder: ["s"],
      steps: {
        s: {
          kind: "step",
          id: "s",
          agent: {
            id: "a",
            systemPrompt: "p",
            toolFactories: [null],
            capabilities: [],
            inference: { sources: [] },
          },
        },
      },
    };
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- simulates the JSON-round-tripped toolFactories:[null] grant-loss bug
    const bad = raw as WorkflowDefinition;
    expect(() => projectLiveToInert(bad)).toThrow(/not a function/);
  });
});

describe("a step that carries triggers is refused", () => {
  const agent = mkAgent([], baseCapabilities, [OPENAI]);

  // A deployed bundle carries its own copy of @intx/workflow. This is the
  // primitive that `step({ agent, triggers: "unbounded" })` returned in a
  // version whose step() accepted the key, so the current step() check
  // never sees it.
  function oldBundleStep(): StepPrimitive {
    const drainBehavior: DrainBehavior = "wait";
    const old = { ...step({ agent }), drainBehavior, triggers: "unbounded" };
    return old;
  }

  function refusal(path: string): RegExp {
    return new RegExp(
      `step ${JSON.stringify(path).replace(/[.[\]]/g, "\\$&")} sets triggers, ` +
        `which a step does not accept: a step runs one turn per ` +
        `invocation[.] To answer each mail, put the step in onTrigger\\(\\{ on: mail, body \\}\\) ` +
        `and set replyByMail: true on it, then redeploy`,
    );
  }

  test("a top-level step", () => {
    const definition = defineWorkflow({
      id: "wf_old",
      trigger: { type: "mail", to: "run_x@acme.test" },
      steps: { reply: oldBundleStep() },
    });
    expect(() => projectLiveToInert(definition)).toThrow(refusal("reply"));
  });

  test("a step in an inline onTrigger body", () => {
    const definition = defineWorkflow({
      id: "wf_old_section",
      trigger: { type: "manual" },
      steps: {
        section: onTrigger({
          on: { type: "mail", to: "sect@acme.test" },
          body: defineWorkflow({
            id: "body",
            steps: { reply: oldBundleStep() },
          }),
        }),
      },
    });
    expect(() => projectLiveToInert(definition)).toThrow(
      refusal("section.reply"),
    );
  });

  test("a step in a loop body", () => {
    const definition = defineWorkflow({
      id: "wf_old_loop",
      trigger: { type: "manual" },
      steps: {
        rework: loop({
          body: defineWorkflow({
            id: "body",
            steps: { work: oldBundleStep() },
          }),
          while: "loop.again",
          carry: "loop.carry",
          maxIterations: 3,
          onExhausted: "done",
        }),
        done: step({ agent, after: ["rework"] }),
      },
    });
    expect(() => projectLiveToInert(definition)).toThrow(
      refusal("rework.work"),
    );
  });

  test("a step in an inline childWorkflow definition", () => {
    const definition = defineWorkflow({
      id: "wf_old_child",
      trigger: { type: "manual" },
      steps: {
        spawn: childWorkflow({
          definition: defineWorkflow({
            id: "authored-child",
            steps: { work: oldBundleStep() },
          }),
        }),
      },
    });
    expect(() => projectLiveToInert(definition)).toThrow(refusal("spawn.work"));
  });

  test("the step of a map", () => {
    const definition = defineWorkflow({
      id: "wf_old_map",
      trigger: { type: "manual" },
      steps: {
        plan: step({ agent }),
        fan: map({
          over: { from: "steps.plan.output" },
          step: oldBundleStep(),
          after: ["plan"],
        }),
      },
    });
    expect(() => projectLiveToInert(definition)).toThrow(
      refusal("fan[<index>]"),
    );
  });

  test("the refusal comes before the hash, so no hash approves the step", async () => {
    const definition = defineWorkflow({
      id: "wf_old",
      trigger: { type: "mail", to: "run_x@acme.test" },
      steps: { reply: oldBundleStep() },
    });
    let refused: unknown;
    await computeLiveDefinitionHash(definition).catch((err: unknown) => {
      refused = err;
    });
    expect(refused).toBeInstanceOf(Error);
    expect(String(refused)).toMatch(/sets triggers/);
  });
});

// ---------------------------------------------------------------------------
// Nested grant surfaces (loop body, inline onTrigger body)
// ---------------------------------------------------------------------------

describe("nested grant surfaces are reified", () => {
  const loopWorkflow = defineWorkflow({
    id: "wf_loop",
    trigger: { type: "manual" },
    steps: {
      rework: loop({
        body: defineWorkflow({
          id: "body",
          steps: {
            work: step({
              agent: mkAgent([alphaTool], baseCapabilities, [OPENAI]),
            }),
          },
        }),
        while: "loop.again",
        carry: "loop.carry",
        maxIterations: 3,
        onExhausted: "done",
      }),
      done: step({
        agent: mkAgent([], baseCapabilities, [OPENAI]),
        after: ["rework"],
      }),
    },
  });

  const onTriggerWorkflow = defineWorkflow({
    id: "wf_ontrigger",
    trigger: { type: "manual" },
    steps: {
      sect: onTrigger({
        on: { type: "mail", to: "sect@acme.test" },
        body: defineWorkflow({
          id: "sec",
          steps: {
            handle: step({
              agent: mkAgent([betaTool], baseCapabilities, [OPENAI]),
            }),
          },
        }),
      }),
    },
  });

  test("a loop body's tool names appear in the projection", () => {
    const bytes = canonicalJsonStringify(projectLiveToInert(loopWorkflow));
    expect(bytes).toContain("alpha_read");
    expect(bytes).toContain("alpha_write");
  });

  test("a loop body's plugin tools appear in the projection", () => {
    const pluginLoop = defineWorkflow({
      id: "wf_plugin_loop",
      trigger: { type: "manual" },
      steps: {
        rework: loop({
          body: defineWorkflow({
            id: "body",
            steps: { work: step({ agent: mkPluginAgent() }) },
          }),
          while: "loop.again",
          carry: "loop.carry",
          maxIterations: 3,
          onExhausted: "done",
        }),
        done: step({
          agent: mkAgent([], baseCapabilities, [OPENAI]),
          after: ["rework"],
        }),
      },
    });
    const bytes = canonicalJsonStringify(
      projectLiveToInert(pluginLoop, LSP_TOOLS),
    );
    expect(bytes).toContain(`{"definitions":[{"name":"lsp"}]`);
  });

  test("an inline onTrigger body's tool names appear in the projection", () => {
    const projection = projectLiveToInert(onTriggerWorkflow);
    const sect = projection.steps["sect"];
    if (sect === undefined || sect.kind !== "onTrigger") {
      throw new Error("expected an onTrigger step");
    }
    if (!("inline" in sect.body)) {
      throw new Error("expected an inline onTrigger body");
    }
    const bytes = canonicalJsonStringify(sect.body.inline);
    expect(bytes).toContain("beta_do");
  });

  const childWorkflowParent = defineWorkflow({
    id: "wf_childparent",
    trigger: { type: "manual" },
    steps: {
      spawn: childWorkflow({
        definition: defineWorkflow({
          id: "authored-child",
          steps: {
            work: step({
              agent: mkAgent([betaTool], baseCapabilities, [OPENAI]),
            }),
          },
        }),
      }),
    },
  });

  test("an inline childWorkflow's tool names appear in the projection", () => {
    // The inline child projects recursively, mirroring an onTrigger body, so
    // its grant surface survives the child->hub boundary and rides the parent's
    // hashed projection.
    const projection = projectLiveToInert(childWorkflowParent);
    const spawn = projection.steps["spawn"];
    if (spawn === undefined || spawn.kind !== "childWorkflow") {
      throw new Error("expected a childWorkflow step");
    }
    if (!("inline" in spawn.definition)) {
      throw new Error("expected an inline childWorkflow definition");
    }
    const bytes = canonicalJsonStringify(spawn.definition.inline);
    expect(bytes).toContain("beta_do");
  });

  test("the parent hash folds vendored child content", async () => {
    // A parent whose sole step spawns an inline child differing only in the
    // child step's tool. The operative deploy/approval/re-verify hash
    // (computeLiveDefinitionHash, via projectChildWorkflow recursing into the
    // inline body) must distinguish the two -- otherwise two parents vendoring
    // different children would share an approved hash and one could run the
    // other's child content.
    const withChild = (tool: typeof alphaTool) =>
      defineWorkflow({
        id: "wf_hashparent",
        trigger: { type: "manual" },
        steps: {
          spawn: childWorkflow({
            definition: defineWorkflow({
              id: "authored-child",
              steps: {
                work: step({
                  agent: mkAgent([tool], baseCapabilities, [OPENAI]),
                }),
              },
            }),
          }),
        },
      });
    const alphaParent = withChild(alphaTool);
    const betaParent = withChild(betaTool);
    const alphaParentAgain = withChild(alphaTool);

    expect(await computeLiveDefinitionHash(alphaParent)).not.toBe(
      await computeLiveDefinitionHash(betaParent),
    );
    expect(await computeLiveDefinitionHash(alphaParent)).toBe(
      await computeLiveDefinitionHash(alphaParentAgain),
    );
  });
});

// ---------------------------------------------------------------------------
// Serialize -> round-trip -> recompute hash is byte-identical
// ---------------------------------------------------------------------------

describe("child->hub determinism", () => {
  const stateful = defineWorkflow({
    id: "wf_state",
    trigger: { type: "mail", to: "wf@acme.test" },
    steps: {
      main: step({
        agent: mkAgent([alphaTool, betaTool], baseCapabilities, [OPENAI]),
      }),
    },
    state: { schema: type({ counter: "number" }) },
  });

  test("a JSON round-trip recomputes a byte-identical hash", async () => {
    const projection = projectLiveToInert(stateful);
    const roundTripped: unknown = JSON.parse(JSON.stringify(projection));
    expect(canonicalJsonStringify(roundTripped)).toBe(
      canonicalJsonStringify(projection),
    );
    expect(await computeWireDefinitionHash(roundTripped)).toBe(
      await computeWireDefinitionHash(projection),
    );
  });

  test("the projector output validates against the closed wire schema", () => {
    const projection = projectLiveToInert(stateful);
    expect(
      WorkflowProjectionDefinition(projection) instanceof type.errors,
    ).toBe(false);
  });
});

// ---------------------------------------------------------------------------
// Compatibility guard: the closed schema accepts every real Primitive
// ---------------------------------------------------------------------------

describe("closed step schema accepts every real Primitive variant", () => {
  // Build the corpus with `defineWorkflow` so the step shapes are exactly the
  // ones the existing live-deploy path passes through the wire projection.
  const toolAgent = mkAgent([alphaTool, betaTool], baseCapabilities, [OPENAI]);
  const plainAgent = mkAgent([], baseCapabilities, [OPENAI]);

  const corpus: WorkflowDefinition[] = [
    defineWorkflow({
      id: "wf_stepmap",
      trigger: { type: "mail", to: "sm@acme.test" },
      steps: {
        plan: step({ agent: toolAgent }),
        fan: map({
          over: { from: "steps.plan.output" },
          step: step({ agent: toolAgent }),
          after: ["plan"],
        }),
      },
    }),
    defineWorkflow({
      id: "wf_gate",
      trigger: { type: "manual" },
      steps: {
        decide: gate({
          when: { from: "trigger.payload" },
          then: "yes",
          else: "no",
        }),
        yes: step({ agent: plainAgent, after: ["decide"] }),
        no: step({ agent: plainAgent, after: ["decide"] }),
      },
    }),
    defineWorkflow({
      id: "wf_misc",
      trigger: { type: "manual" },
      steps: {
        act: action({ handler: "do.thing" }),
        wait: awaitSignal({ name: "go", after: ["act"] }),
        nap: sleep({ duration: 1000, after: ["wait"] }),
        child: childWorkflow({
          definition: defineWorkflow({
            id: "wf_child",
            steps: { childStep: step({ agent: plainAgent }) },
          }),
          after: ["nap"],
        }),
        esc: escalation({ to: "ops@acme.test", after: ["child"] }),
      },
    }),
    defineWorkflow({
      id: "wf_loop",
      trigger: { type: "manual" },
      steps: {
        rework: loop({
          body: defineWorkflow({
            id: "body",
            steps: { work: step({ agent: toolAgent }) },
          }),
          while: "loop.again",
          carry: "loop.carry",
          maxIterations: 3,
          onExhausted: "done",
        }),
        done: step({ agent: plainAgent, after: ["rework"] }),
      },
    }),
    defineWorkflow({
      id: "wf_ontrigger",
      trigger: { type: "manual" },
      steps: {
        sect: onTrigger({
          on: { type: "mail", to: "sect@acme.test" },
          body: defineWorkflow({
            id: "sec",
            steps: { handle: step({ agent: toolAgent }) },
          }),
        }),
      },
    }),
  ];

  const seenKinds = new Set<Primitive["kind"]>();
  for (const definition of corpus) {
    for (const [stepId, primitive] of Object.entries(definition.steps)) {
      seenKinds.add(primitive.kind);
      test(`${definition.id}.${stepId} (${primitive.kind}) validates as a live primitive`, () => {
        // The live primitive still carries function-valued tool factories;
        // the closed schema must accept it because the live-deploy path ships
        // exactly this shape (a JSON round-trip nulls the functions later).
        const result = WorkflowStep(primitive);
        // A validation failure here is a STOP-and-report blocker: the fix
        // would require editing the shared producer `toWireWorkflowDefinition`,
        // which this task must not touch.
        expect(result instanceof type.errors).toBe(false);
      });
    }
  }

  test("every projected step validates against the closed schema", () => {
    for (const definition of corpus) {
      const projection = projectLiveToInert(definition);
      for (const [stepId, projected] of Object.entries(projection.steps)) {
        const result = WorkflowStep(projected);
        if (result instanceof type.errors) {
          throw new Error(
            `projected step ${definition.id}.${stepId} failed the closed ` +
              `schema: ${result.summary}`,
          );
        }
      }
      expect(
        WorkflowProjectionDefinition(projection) instanceof type.errors,
      ).toBe(false);
    }
  });

  test("the corpus exercises all ten primitive kinds", () => {
    const expectedKinds: Primitive["kind"][] = [
      "action",
      "awaitSignal",
      "childWorkflow",
      "escalation",
      "gate",
      "loop",
      "map",
      "onTrigger",
      "sleep",
      "step",
    ];
    expect([...seenKinds].sort()).toEqual(expectedKinds.sort());
  });
});

// ---------------------------------------------------------------------------
// The primitive kind set is enumerated twice, and nothing in the type system
// reconciles the two: `Primitive["kind"]` is a TypeScript union in this
// package, while the wire `WorkflowStep.kind` is an arktype string-literal
// union in `@intx/types`, which sits below this package in the dependency
// graph and so cannot name the live union. This test IS the reconciliation.
//
// What it defends: every kind the wire admits has a live primitive behind it,
// and every live primitive can cross the wire. Readers on both sides rely on
// that. `@intx/workflow-deploy`'s inert body reader is the sharpest case -- it
// validates a step's kind against the WIRE enum and dispatches it into a table
// whose compiler-forced keys are the LIVE union, so its exhaustiveness is
// exhaustiveness over what the wire admits only while the two sets agree.
//
// The corpus assertion above also touches the kind set, but incidentally: it
// checks that the fixtures exercise all ten kinds, not that the two
// enumerations agree. A kind added to one side and forgotten on the other
// would leave that assertion passing.
// ---------------------------------------------------------------------------

describe("live and wire primitive kind enumerations", () => {
  // The annotation forces an entry for every live kind and rejects a key that
  // is not one, so the compiler -- not this literal -- decides what the live
  // set contains, and `Object.keys` reads it back at runtime.
  const liveKinds: Record<Primitive["kind"], true> = {
    action: true,
    awaitSignal: true,
    childWorkflow: true,
    escalation: true,
    gate: true,
    loop: true,
    map: true,
    onTrigger: true,
    sleep: true,
    step: true,
  };

  test("name the same set", () => {
    // arktype's introspection renders a string-literal union as one `unit`
    // node per member. Validating that shape keeps the test honest if the
    // introspection form ever changes: it fails on the shape rather than
    // silently comparing against an empty set.
    const UnitNodes = type({ unit: "string" }).array();
    const kindNodes = UnitNodes.assert(WorkflowStep.get("kind").json);
    const wireKinds = kindNodes.map((node) => node.unit).sort();

    expect(wireKinds).toEqual(Object.keys(liveKinds).sort());
  });
});

// ---------------------------------------------------------------------------
// onTrigger onBodyFailure: projection carries the policy through the hash, and
// an absent policy leaves the projection (and hash) unchanged so existing
// deployments never face forced re-approval.
// ---------------------------------------------------------------------------

describe("onTrigger onBodyFailure projection and hash", () => {
  function sectionWorkflow(
    onBodyFailure?: BodyFailurePolicy,
  ): WorkflowDefinition {
    const section: Primitive = {
      kind: "onTrigger",
      id: "",
      on: { type: "mail", to: "run_sec@t.example" },
      body: { ref: "body-ref" },
      drainBehavior: "wait",
      ...(onBodyFailure !== undefined ? { onBodyFailure } : {}),
    };
    return defineWorkflow({ id: "on-trigger-hash", steps: { section } });
  }

  test("a default section omits onBodyFailure from the inert projection", () => {
    const json = canonicalJsonStringify(projectLiveToInert(sectionWorkflow()));
    expect(json).not.toContain("onBodyFailure");
  });

  test("tolerate moves both the projection bytes and the hash", async () => {
    const dflt = sectionWorkflow();
    const tolerate = sectionWorkflow("tolerate");
    expect(canonicalJsonStringify(projectLiveToInert(tolerate))).not.toBe(
      canonicalJsonStringify(projectLiveToInert(dflt)),
    );
    expect(await computeLiveDefinitionHash(tolerate)).not.toBe(
      await computeLiveDefinitionHash(dflt),
    );
  });
});

// ---------------------------------------------------------------------------
// loop onIterationFailure: same absence contract as onBodyFailure. The
// definition hash spreads the live loop, and the approval hash hashes the
// inert projection, so a set value has to move both.
// ---------------------------------------------------------------------------

describe("loop onIterationFailure projection and hash", () => {
  function loopWorkflow(
    onIterationFailure?: BodyFailurePolicy,
  ): WorkflowDefinition {
    return defineWorkflow({
      id: "loop-policy-hash",
      trigger: { type: "manual" },
      steps: {
        rework: loop({
          body: defineWorkflow({
            id: "body",
            trigger: { type: "manual" },
            steps: { work: action({ handler: "work" }) },
          }),
          while: "cont",
          carry: "next",
          maxIterations: 2,
          onExhausted: "done",
          ...(onIterationFailure !== undefined ? { onIterationFailure } : {}),
        }),
        done: action({ handler: "done", after: ["rework"] }),
      },
    });
  }

  test("an absent policy leaves both hashes unchanged and off the projection", async () => {
    const plain = loopWorkflow();
    const declared: BodyFailurePolicy | undefined = undefined;
    const omitted = loopWorkflow(declared);
    const rework = omitted.steps.rework;
    expect(rework?.kind).toBe("loop");
    if (rework?.kind === "loop") {
      expect("onIterationFailure" in rework).toBe(false);
    }
    expect(canonicalJsonStringify(projectLiveToInert(plain))).not.toContain(
      "onIterationFailure",
    );
    expect(hashDefinition(omitted)).toEqual(hashDefinition(plain));
    expect(await computeLiveDefinitionHash(omitted)).toBe(
      await computeLiveDefinitionHash(plain),
    );
  });

  test("tolerate moves both the definition hash and the approval hash", async () => {
    const plain = loopWorkflow();
    const tolerate = loopWorkflow("tolerate");
    expect(hashDefinition(tolerate)).not.toEqual(hashDefinition(plain));
    expect(canonicalJsonStringify(projectLiveToInert(tolerate))).not.toBe(
      canonicalJsonStringify(projectLiveToInert(plain)),
    );
    expect(await computeLiveDefinitionHash(tolerate)).not.toBe(
      await computeLiveDefinitionHash(plain),
    );
  });

  test("an explicit end stays on the object and moves both hashes", async () => {
    const plain = loopWorkflow();
    const explicitEnd = loopWorkflow("end");
    const rework = explicitEnd.steps.rework;
    if (rework?.kind === "loop") {
      expect(rework.onIterationFailure).toBe("end");
    }
    expect(hashDefinition(explicitEnd)).not.toEqual(hashDefinition(plain));
    expect(await computeLiveDefinitionHash(explicitEnd)).not.toBe(
      await computeLiveDefinitionHash(plain),
    );
  });
});

// ---------------------------------------------------------------------------
// onFailure is bound into the projection and the approval hash
// ---------------------------------------------------------------------------

describe("onFailure projection and hash", () => {
  // onFailure names WHICH handler a permanent failure routes to, so it is part
  // of the operator-approved surface: it must move both the projected bytes and
  // the approval hash, or a tampered registry could serve a different handler
  // than was approved. The escape surface is three separate projectors -- step,
  // action, childWorkflow -- so each is pinned independently; the existing
  // suite would stay green if a new field escaped any one of them.
  function handlerAgent(): AgentDefinition {
    return mkAgent([alphaTool], baseCapabilities, [OPENAI]);
  }

  function stepWorkflow(onFailure?: string): WorkflowDefinition {
    return defineWorkflow({
      id: "wf_onfailure_step",
      trigger: { type: "mail", to: "wf@acme.test" },
      steps: {
        unit: step({
          agent: mkAgent([alphaTool, betaTool], baseCapabilities, [OPENAI]),
          ...(onFailure !== undefined ? { onFailure } : {}),
        }),
        handler: step({ agent: handlerAgent(), after: ["unit"] }),
      },
    });
  }

  function actionWorkflow(onFailure?: string): WorkflowDefinition {
    return defineWorkflow({
      id: "wf_onfailure_action",
      trigger: { type: "mail", to: "wf@acme.test" },
      steps: {
        unit: action({
          handler: "do-thing",
          ...(onFailure !== undefined ? { onFailure } : {}),
        }),
        handler: step({ agent: handlerAgent(), after: ["unit"] }),
      },
    });
  }

  function childWorkflowWorkflow(onFailure?: string): WorkflowDefinition {
    const child = defineWorkflow({
      id: "wf_child",
      trigger: { type: "mail", to: "child@acme.test" },
      steps: { inner: step({ agent: handlerAgent() }) },
    });
    return defineWorkflow({
      id: "wf_onfailure_child",
      trigger: { type: "mail", to: "wf@acme.test" },
      steps: {
        unit: childWorkflow({
          definition: child,
          ...(onFailure !== undefined ? { onFailure } : {}),
        }),
        handler: step({ agent: handlerAgent(), after: ["unit"] }),
      },
    });
  }

  test("a default step omits onFailure from the inert projection", () => {
    const json = canonicalJsonStringify(projectLiveToInert(stepWorkflow()));
    expect(json).not.toContain("onFailure");
  });

  test("onFailure on a step moves both the projection bytes and the hash", async () => {
    const dflt = stepWorkflow();
    const routed = stepWorkflow("handler");
    expect(canonicalJsonStringify(projectLiveToInert(routed))).not.toBe(
      canonicalJsonStringify(projectLiveToInert(dflt)),
    );
    expect(await computeLiveDefinitionHash(routed)).not.toBe(
      await computeLiveDefinitionHash(dflt),
    );
  });

  test("a default action omits onFailure from the inert projection", () => {
    const json = canonicalJsonStringify(projectLiveToInert(actionWorkflow()));
    expect(json).not.toContain("onFailure");
  });

  test("onFailure on an action moves both the projection bytes and the hash", async () => {
    const dflt = actionWorkflow();
    const routed = actionWorkflow("handler");
    expect(canonicalJsonStringify(projectLiveToInert(routed))).not.toBe(
      canonicalJsonStringify(projectLiveToInert(dflt)),
    );
    expect(await computeLiveDefinitionHash(routed)).not.toBe(
      await computeLiveDefinitionHash(dflt),
    );
  });

  test("a default childWorkflow omits onFailure from the inert projection", () => {
    const json = canonicalJsonStringify(
      projectLiveToInert(childWorkflowWorkflow()),
    );
    expect(json).not.toContain("onFailure");
  });

  test("onFailure on a childWorkflow moves both the projection bytes and the hash", async () => {
    const dflt = childWorkflowWorkflow();
    const routed = childWorkflowWorkflow("handler");
    expect(canonicalJsonStringify(projectLiveToInert(routed))).not.toBe(
      canonicalJsonStringify(projectLiveToInert(dflt)),
    );
    expect(await computeLiveDefinitionHash(routed)).not.toBe(
      await computeLiveDefinitionHash(dflt),
    );
  });

  test("a projected onFailure survives WorkflowProjectionDefinition validation", () => {
    // `WorkflowProjectionDefinition` carries `"+": "delete"`, but a step's own
    // keys are validated by the open `WorkflowStep` schema, which passes
    // unknown keys through -- onFailure rides that passthrough. If `WorkflowStep`
    // were ever closed, onFailure would vanish at the wire boundary silently and
    // the sidecar's re-verify would diverge from the hub hash. Round-trip a
    // projected step through the schema and assert onFailure survives. One step
    // case locks the invariant for all three primitives (shared passthrough).
    const projection = projectLiveToInert(stepWorkflow("handler"));
    const validated = WorkflowProjectionDefinition(projection);
    if (validated instanceof type.errors) {
      throw new Error(
        `projection failed the wire schema: ${validated.summary}`,
      );
    }
    expect(canonicalJsonStringify(validated)).toContain(
      '"onFailure":"handler"',
    );
  });
});

describe("sidecar capability projection", () => {
  test("folds every inline body into the deployment projection", () => {
    const agent = mkAgent([], [], [OPENAI]);
    const capabilityBody = (
      id: string,
      capability: string,
    ): WorkflowDefinition =>
      defineWorkflow({
        id,
        steps: { run: step({ agent }) },
        sidecarPlacement: {
          capabilities: [{ capability, effect: "require" }],
        },
      });
    const child = capabilityBody("child", "device:simulator");
    const loopBody = capabilityBody("loop-body", "storage:host-local");
    const sectionBody = capabilityBody("section-body", "runtime:browser");
    const parent = defineWorkflow({
      id: "parent",
      steps: {
        repeat: loop({
          body: loopBody,
          while: "continue",
          carry: "carry",
          maxIterations: 1,
          onExhausted: "done",
        }),
        done: step({ agent, after: ["repeat"] }),
        section: onTrigger({ on: { type: "manual" }, body: sectionBody }),
        child: childWorkflow({ definition: child, after: ["done"] }),
      },
      sidecarPlacement: {
        capabilities: [{ capability: "platform:ios", effect: "require" }],
      },
    });

    const projection = projectLiveToInert(parent);
    expect(projection.sidecarPlacement).toEqual({
      capabilities: [
        { capability: "platform:ios", effect: "require" },
        { capability: "storage:host-local", effect: "require" },
        { capability: "runtime:browser", effect: "require" },
        { capability: "device:simulator", effect: "require" },
      ],
    });
    expect(
      WorkflowProjectionDefinition(projection) instanceof type.errors,
    ).toBe(false);
  });

  test("deduplicates identical folded rules while preserving conflicts", () => {
    const agent = mkAgent([], [], [OPENAI]);
    const child = defineWorkflow({
      id: "dedup-child",
      steps: { run: step({ agent }) },
      sidecarPlacement: {
        capabilities: [
          { capability: "runtime:browser", effect: "require" },
          { capability: "runtime:browser", effect: "block" },
        ],
      },
    });
    const parent = defineWorkflow({
      id: "dedup-parent",
      steps: { child: childWorkflow({ definition: child }) },
      sidecarPlacement: {
        capabilities: [{ capability: "runtime:browser", effect: "require" }],
      },
    });

    expect(projectLiveToInert(parent).sidecarPlacement).toEqual({
      capabilities: [
        { capability: "runtime:browser", effect: "require" },
        { capability: "runtime:browser", effect: "block" },
      ],
    });
  });

  test("capability requirements move the wire hash", async () => {
    const agent = mkAgent([], [], [OPENAI]);
    const base = defineWorkflow({
      id: "placement-hash",
      steps: { run: step({ agent }) },
    });
    const required = defineWorkflow({
      id: "placement-hash",
      steps: { run: step({ agent }) },
      sidecarPlacement: {
        capabilities: [{ capability: "runtime:browser", effect: "require" }],
      },
    });

    expect(await computeLiveDefinitionHash(required)).not.toBe(
      await computeLiveDefinitionHash(base),
    );
  });
});

// ---------------------------------------------------------------------------
// Wire boundary preserves inboundMailPolicy (the `"+": "delete"` guard)
// ---------------------------------------------------------------------------

describe("wire validator preserves inboundMailPolicy", () => {
  function policyWorkflow(
    inboundMailPolicy: InboundMailPolicy,
  ): WorkflowDefinition {
    return defineWorkflow({
      id: "wf_main",
      trigger: { type: "mail", to: "wf@acme.test" },
      steps: {
        main: step({
          agent: mkAgent([alphaTool], baseCapabilities, [OPENAI]),
        }),
      },
      inboundMailPolicy,
    });
  }

  test("a projected policy survives WorkflowProjectionDefinition validation with its sparse shape intact", () => {
    // `WorkflowProjectionDefinition` carries `"+": "delete"`, so any key it does
    // not declare is stripped at the wire boundary. If the projector emitted
    // `inboundMailPolicy` but the schema omitted it, the policy would vanish
    // between the hub-resolved projection and the one the sidecar validates --
    // silently, with no error. Round-trip a projected definition through the
    // schema and assert the policy survives with only the declared keys.
    const projection = projectLiveToInert(
      policyWorkflow({ untrustedFrom: "admit", missing: "reject" }),
    );
    expect(projection.inboundMailPolicy).toEqual({
      untrustedFrom: "admit",
      missing: "reject",
    });
    const validated = WorkflowProjectionDefinition(projection);
    if (validated instanceof type.errors) {
      throw new Error(
        `projection failed the wire schema: ${validated.summary}`,
      );
    }
    expect(validated.inboundMailPolicy).toEqual({
      untrustedFrom: "admit",
      missing: "reject",
    });
    // An outcome the author left unset stays absent through the wire boundary
    // rather than being materialized to a default.
    expect(validated.inboundMailPolicy).not.toHaveProperty("invalid");
    expect(validated.inboundMailPolicy).not.toHaveProperty("unknown");
  });

  test("a malformed policy is rejected, not silently stripped, at the wire boundary", () => {
    // `WorkflowProjectionDefinition` carries `"+": "delete"`, which strips
    // undeclared TOP-LEVEL keys. This pins the distinct tamper-evidence
    // property: a malformed `inboundMailPolicy` is REJECTED, because the nested
    // `onUndeclaredKey("reject")` on `InboundMailPolicy` must win over the
    // parent's `"+": "delete"`. Build a valid projection the same way the
    // valid-policy test does, then inject the malformed policy and assert the
    // schema returns an arktype error rather than a stripped-but-valid result.
    const projection = projectLiveToInert(
      policyWorkflow({ untrustedFrom: "admit" }),
    );

    // (a) An unknown outcome key such as `clean` is not one of the declared
    // AuthorControllableOutcome keys, so the nested reject rejects it.
    const unknownKey = WorkflowProjectionDefinition({
      ...projection,
      inboundMailPolicy: { clean: "admit" },
    });
    expect(unknownKey instanceof type.errors).toBe(true);

    // (b) A value outside `reject | admit` on a declared key such as `missing`
    // is out of the union, so the policy schema rejects it.
    const outOfUnion = WorkflowProjectionDefinition({
      ...projection,
      inboundMailPolicy: { missing: "quarantine" },
    });
    expect(outOfUnion instanceof type.errors).toBe(true);
  });

  test("the projection omits the field when no policy is declared", () => {
    const projection = projectLiveToInert(baseWorkflow());
    expect(projection).not.toHaveProperty("inboundMailPolicy");
  });

  test("an absent policy leaves no key in the canonical form", () => {
    // The canonical form omits an absent field, so a definition that declares
    // no policy hashes identically to one built before the field existed -- a
    // deployment's content handle does not move for a field it never declared.
    const projection = projectLiveToInert(baseWorkflow());
    const canonical = canonicalJsonStringify(projection);
    expect(canonical.includes("inboundMailPolicy")).toBe(false);
  });

  test("a declared policy moves the wire hash", async () => {
    expect(
      await computeLiveDefinitionHash(policyWorkflow({ invalid: "reject" })),
    ).not.toBe(await computeLiveDefinitionHash(baseWorkflow()));
  });
});

describe("action credentials projection and hash", () => {
  function actionWorkflow(credentials?: readonly string[]): WorkflowDefinition {
    return defineWorkflow({
      id: "action-credential-hash",
      trigger: { type: "manual" },
      steps: {
        push: action({
          handler: "push",
          effect: { requires: ["call"] },
          ...(credentials !== undefined ? { credentials } : {}),
        }),
      },
    });
  }

  test("an action without credentials keeps both hashes and the projection", async () => {
    const plain = actionWorkflow();
    expect(canonicalJsonStringify(projectLiveToInert(plain))).not.toContain(
      "credentials",
    );
    expect(hashDefinition(actionWorkflow([]))).toEqual(hashDefinition(plain));
    expect(await computeLiveDefinitionHash(actionWorkflow([]))).toBe(
      await computeLiveDefinitionHash(plain),
    );
  });

  test("declared credentials reach the projection and move both hashes", async () => {
    const plain = actionWorkflow();
    const declared = actionWorkflow(["github"]);
    expect(projectLiveToInert(declared).steps["push"]).toMatchObject({
      kind: "action",
      credentials: ["github"],
    });
    expect(hashDefinition(declared)).not.toEqual(hashDefinition(plain));
    expect(await computeLiveDefinitionHash(declared)).not.toBe(
      await computeLiveDefinitionHash(plain),
    );
  });

  test("declared credentials reach a loop body and a childWorkflow body", () => {
    const body = (id: string) =>
      defineWorkflow({
        id,
        trigger: { type: "manual" },
        steps: {
          push: action({
            handler: "push",
            credentials: ["github"],
            effect: { requires: ["call"] },
          }),
        },
      });
    const projection = projectLiveToInert(
      defineWorkflow({
        id: "nested-action-credentials",
        trigger: { type: "manual" },
        steps: {
          rework: loop({
            body: body("loop-body"),
            while: "cont",
            carry: "next",
            maxIterations: 2,
            onExhausted: "done",
          }),
          spawn: childWorkflow({ definition: body("child-body") }),
          done: action({ handler: "done", after: ["rework"] }),
        },
      }),
    );
    const serialized = canonicalJsonStringify(projection);
    expect(serialized).toContain('"loop-body"');
    expect(serialized).toContain('"child-body"');
    expect(serialized.split('"credentials":["github"]')).toHaveLength(3);
  });
});

// ---------------------------------------------------------------------------
// Wire boundary preserves mailAccept (the `"+": "delete"` guard)
// ---------------------------------------------------------------------------

describe("wire validator preserves mailAccept", () => {
  function acceptWorkflow(mailAccept: MailAccept): WorkflowDefinition {
    return defineWorkflow({
      id: "wf_main",
      trigger: { type: "mail", to: "wf@acme.test" },
      steps: {
        main: step({
          agent: mkAgent([alphaTool], baseCapabilities, [OPENAI]),
        }),
      },
      mailAccept,
    });
  }

  test("projected accept-rules survive WorkflowProjectionDefinition validation with their sparse shape intact", () => {
    // `WorkflowProjectionDefinition` carries `"+": "delete"`, so any key it does
    // not declare is stripped at the wire boundary. If the projector emitted
    // `mailAccept` but the schema omitted it, the accept-rules would vanish
    // between the hub-resolved projection and the one the sidecar validates --
    // silently, with no error. Round-trip a projected definition through the
    // schema and assert the accept-rules survive with only the declared keys.
    const projection = projectLiveToInert(
      acceptWorkflow({ invoker: true, tenant: false }),
    );
    expect(projection.mailAccept).toEqual({ invoker: true, tenant: false });
    const validated = WorkflowProjectionDefinition(projection);
    if (validated instanceof type.errors) {
      throw new Error(
        `projection failed the wire schema: ${validated.summary}`,
      );
    }
    expect(validated.mailAccept).toEqual({ invoker: true, tenant: false });
    // A relation the author left unset stays absent through the wire boundary
    // rather than being materialized to a default.
    expect(validated.mailAccept).not.toHaveProperty("self");
    expect(validated.mailAccept).not.toHaveProperty("correspondent");
  });

  test("malformed accept-rules are rejected, not silently stripped, at the wire boundary", () => {
    // `WorkflowProjectionDefinition` carries `"+": "delete"`, which strips
    // undeclared TOP-LEVEL keys. This pins the distinct tamper-evidence
    // property: a malformed `mailAccept` is REJECTED, because the nested
    // `onUndeclaredKey("reject")` on `MailAccept` must win over the parent's
    // `"+": "delete"`. Build a valid projection the same way the valid test
    // does, then inject the malformed rules and assert the schema returns an
    // arktype error rather than a stripped-but-valid result.
    const projection = projectLiveToInert(acceptWorkflow({ invoker: true }));

    // (a) An unknown relation key such as `parrent` is not one of the declared
    // MailAccept keys, so the nested reject rejects it.
    const unknownKey = WorkflowProjectionDefinition({
      ...projection,
      mailAccept: { parrent: true },
    });
    expect(unknownKey instanceof type.errors).toBe(true);

    // (b) A non-boolean on a declared relational toggle such as `invoker` is
    // out of type, so the accept-rule schema rejects it.
    const wrongType = WorkflowProjectionDefinition({
      ...projection,
      mailAccept: { invoker: "yes" },
    });
    expect(wrongType instanceof type.errors).toBe(true);
  });

  test("the projection omits the field when no accept-rules are declared", () => {
    const projection = projectLiveToInert(baseWorkflow());
    expect(projection).not.toHaveProperty("mailAccept");
  });

  test("absent accept-rules leave no key in the canonical form", () => {
    // The canonical form omits an absent field, so a definition that declares
    // no accept-rules hashes identically to one built before the field existed
    // -- a deployment's content handle does not move for a field it never
    // declared.
    const projection = projectLiveToInert(baseWorkflow());
    const canonical = canonicalJsonStringify(projection);
    expect(canonical.includes("mailAccept")).toBe(false);
  });

  test("declared accept-rules move the wire hash", async () => {
    expect(
      await computeLiveDefinitionHash(acceptWorkflow({ invoker: true })),
    ).not.toBe(await computeLiveDefinitionHash(baseWorkflow()));
  });
});
