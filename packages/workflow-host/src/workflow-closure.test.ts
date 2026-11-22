import { describe, expect, test } from "bun:test";

import {
  defineAgent,
  defineDirector,
  definePlugin,
  UnknownDirectorIdError,
} from "@intx/agent";
import { type } from "arktype";
import {
  PackageJSON,
  type WorkflowPackageJSON,
} from "@intx/types/package-json";
import { defineWorkflow, step } from "@intx/workflow/definition";

import {
  loadWorkflowActionHandlersFromClosure,
  loadWorkflowDefinitionFromClosure,
  loadWorkflowDirectorRegistryFromClosure,
  loadWorkflowLoopFnsFromClosure,
  loadWorkflowPluginFactoriesFromClosure,
  projectWorkflowDefinitionFromClosure,
} from "./workflow-definition-loader";
import {
  UnreadableClosureDependencyError,
  type ClosurePackage,
  type WorkflowClosure,
} from "./workflow-closure";

// A closure held entirely in memory: each package's modules are plain
// objects keyed by the canonical entry path that names them. Nothing here
// touches a filesystem, so these tests show the loader needs none.
type MemoryPackage = {
  readonly manifest: WorkflowPackageJSON;
  readonly modules?: Readonly<Record<string, object>>;
};

type MemoryDependency = MemoryPackage | "unreadable";

function memoryPackage(pkg: MemoryPackage): ClosurePackage {
  return {
    key: pkg.manifest.name,
    location: `memory:${pkg.manifest.name}`,
    manifest: pkg.manifest,
    resolveEntry: (entryRel, fieldLabel) => {
      const mod = pkg.modules?.[entryRel];
      if (mod === undefined) {
        return Promise.reject(
          new Error(`${fieldLabel} entry ${entryRel} is not in the closure`),
        );
      }
      return Promise.resolve({ import: () => Promise.resolve(mod) });
    },
  };
}

function memoryClosure(
  root: MemoryPackage,
  dependencies: Readonly<Record<string, MemoryDependency>> = {},
): WorkflowClosure & { readonly looked: string[] } {
  const looked: string[] = [];
  return {
    root: memoryPackage(root),
    looked,
    dependency: (name) => {
      looked.push(name);
      const dep = dependencies[name];
      if (dep === undefined) return Promise.resolve(undefined);
      if (dep === "unreadable") {
        return Promise.reject(
          new UnreadableClosureDependencyError(name, {
            cause: new Error("no access"),
          }),
        );
      }
      return Promise.resolve(memoryPackage(dep));
    },
  };
}

// A manifest the lenient schema accepts, as a host closure may hand it over.
function lenientManifest(raw: Record<string, unknown>): PackageJSON {
  const manifest = PackageJSON(raw);
  if (manifest instanceof type.errors) throw new Error(manifest.summary);
  return manifest;
}

function agentStep(id: string, extra: Record<string, unknown> = {}) {
  return step({
    agent: defineAgent({
      id,
      systemPrompt: "fixture agent",
      tools: [],
      capabilities: [],
      inference: { sources: [{ provider: "anthropic", model: "mock-model" }] },
      ...extra,
    }),
  });
}

function directorFactory(id: string) {
  return defineDirector({
    id,
    configSchema: (config: unknown) => config,
    factory: () => ({
      decide() {
        return Promise.resolve({ type: "wait" as const });
      },
    }),
  }).factory;
}

const SLEEP_WORKFLOW = defineWorkflow({
  id: "memory-workflow",
  steps: { wait: { kind: "sleep", id: "", duration: 5 } },
});

describe("loader on an in-memory closure", () => {
  test("loads the workflow definition from the package's module", async () => {
    const closure = memoryClosure({
      manifest: {
        name: "memory-wf",
        version: "1.0.0",
        interchange: { workflow: "./workflow.js" },
      },
      modules: { "workflow.js": { default: SLEEP_WORKFLOW } },
    });

    const definition = await loadWorkflowDefinitionFromClosure({ closure });

    expect(definition.id).toBe("memory-workflow");
  });

  test("hands the closure the canonical entry path", async () => {
    const closure = memoryClosure({
      manifest: {
        name: "memory-wf",
        version: "1.0.0",
        interchange: { workflow: "./dist/../workflow.js" },
      },
      modules: { "workflow.js": { default: SLEEP_WORKFLOW } },
    });

    const definition = await loadWorkflowDefinitionFromClosure({ closure });

    expect(definition.id).toBe("memory-workflow");
  });

  test("hands the closure an entry whose file name a URL would read differently, as written", async () => {
    const workflow = "./dist/my work#flow 100%.js";
    const closure = memoryClosure({
      manifest: {
        name: "memory-wf",
        version: "1.0.0",
        interchange: { workflow },
      },
      modules: { "dist/my work#flow 100%.js": { default: SLEEP_WORKFLOW } },
    });

    const definition = await loadWorkflowDefinitionFromClosure({ closure });

    expect(definition.id).toBe("memory-workflow");
  });

  test.each(["../outside.js", "/outside.js", "dist/../../outside.js"])(
    "refuses the entry path %p before asking the closure",
    async (workflow) => {
      const closure = memoryClosure({
        manifest: {
          name: "memory-wf",
          version: "1.0.0",
          interchange: { workflow },
        },
        modules: { [workflow]: { default: SLEEP_WORKFLOW } },
      });

      await expect(
        loadWorkflowDefinitionFromClosure({ closure }),
      ).rejects.toThrow(/is not a module path inside package memory-wf at /);
    },
  );

  test("refuses a malformed root manifest before it reads the workflow entry", async () => {
    const asked: string[] = [];
    const held = memoryClosure({
      manifest: lenientManifest({
        name: "memory-wf",
        version: "1.0.0",
        optionalDependencies: ["dep"],
        interchange: { workflow: "./workflow.js" },
      }),
      modules: { "workflow.js": { default: SLEEP_WORKFLOW } },
    });
    const closure: WorkflowClosure = {
      ...held,
      root: {
        ...held.root,
        resolveEntry: (entryRel, fieldLabel) => {
          asked.push(entryRel);
          return held.root.resolveEntry(entryRel, fieldLabel);
        },
      },
    };

    await expect(
      loadWorkflowDefinitionFromClosure({ closure }),
    ).rejects.toThrow(
      /failed validation: optionalDependencies must be an object/,
    );
    expect(asked).toEqual([]);
  });

  test("composes directors from the workflow package and a dependency", async () => {
    const closure = memoryClosure(
      {
        manifest: {
          name: "memory-wf",
          version: "1.0.0",
          dependencies: { "dep-pkg": "1.0.0" },
          interchange: { directors: "./directors.js" },
        },
        modules: {
          "directors.js": { own: directorFactory("memory-wf/own") },
        },
      },
      {
        "dep-pkg": {
          manifest: {
            name: "dep-pkg",
            version: "1.0.0",
            interchange: { directors: "./directors.js" },
          },
          modules: {
            "directors.js": { coding: directorFactory("dep-pkg/coding") },
          },
        },
      },
    );
    const definition = defineWorkflow({
      id: "memory-directors",
      steps: {
        a: agentStep("agent-a", {
          director: { id: "memory-wf/own", config: {} },
        }),
        b: agentStep("agent-b", {
          director: { id: "dep-pkg/coding", config: {} },
        }),
      },
    });

    const registry = await loadWorkflowDirectorRegistryFromClosure({
      closure,
      definition,
    });

    expect(() =>
      registry.resolve({ id: "memory-wf/own", config: {} }),
    ).not.toThrow();
    expect(() =>
      registry.resolve({ id: "dep-pkg/coding", config: {} }),
    ).not.toThrow();
  });

  test("leaves a director unregistered when its package names itself differently or is unreadable", async () => {
    const closure = memoryClosure(
      {
        manifest: {
          name: "memory-wf",
          version: "1.0.0",
          dependencies: { impostor: "1.0.0", locked: "1.0.0" },
        },
      },
      {
        impostor: {
          manifest: {
            name: "someone-else",
            version: "1.0.0",
            interchange: { directors: "./directors.js" },
          },
          modules: {
            "directors.js": { d: directorFactory("someone-else/d") },
          },
        },
        locked: "unreadable",
      },
    );
    const definition = defineWorkflow({
      id: "memory-unresolved",
      steps: {
        a: agentStep("agent-a", { director: { id: "impostor/d", config: {} } }),
        b: agentStep("agent-b", { director: { id: "locked/d", config: {} } }),
      },
    });

    const registry = await loadWorkflowDirectorRegistryFromClosure({
      closure,
      definition,
    });

    expect(() => registry.resolve({ id: "impostor/d", config: {} })).toThrow(
      UnknownDirectorIdError,
    );
    expect(() => registry.resolve({ id: "locked/d", config: {} })).toThrow(
      UnknownDirectorIdError,
    );
  });

  test("loads plugin factories and projects their tools", async () => {
    const plugin = definePlugin({
      id: "@memory/lsp/plugin",
      definitions: [{ name: "lsp" }],
      factory: () => ({}),
    });
    const closure = memoryClosure(
      {
        manifest: {
          name: "memory-wf",
          version: "1.0.0",
          optionalDependencies: { "@memory/lsp": "1.0.0" },
          interchange: { workflow: "./workflow.js" },
        },
      },
      {
        "@memory/lsp": {
          manifest: {
            name: "@memory/lsp",
            version: "1.0.0",
            interchange: { tools: "./tools.js" },
          },
          modules: { "tools.js": { plugin } },
        },
      },
    );
    const definition = defineWorkflow({
      id: "memory-plugins",
      steps: { work: agentStep("agent-work", { plugins: ["@memory/lsp"] }) },
    });

    const factories = await loadWorkflowPluginFactoriesFromClosure({
      closure,
      plugins: ["@memory/lsp"],
    });
    const projection = await projectWorkflowDefinitionFromClosure({
      closure,
      definition,
    });

    expect(factories).toEqual([plugin]);
    expect(JSON.stringify(projection)).toContain('"lsp"');
  });

  test("refuses an illegal plugin name before asking the closure", async () => {
    const closure = memoryClosure({
      manifest: { name: "memory-wf", version: "1.0.0" },
    });

    await expect(
      loadWorkflowPluginFactoriesFromClosure({
        closure,
        plugins: ["../escape"],
      }),
    ).rejects.toThrow(
      'plugin package "../escape" is not a legal npm package name',
    );
    expect(closure.looked).toEqual([]);
  });

  test("names an unreadable plugin package", async () => {
    const closure = memoryClosure(
      {
        manifest: {
          name: "memory-wf",
          version: "1.0.0",
          dependencies: { "@memory/locked": "1.0.0" },
        },
      },
      { "@memory/locked": "unreadable" },
    );

    await expect(
      loadWorkflowPluginFactoriesFromClosure({
        closure,
        plugins: ["@memory/locked"],
      }),
    ).rejects.toThrow(
      'plugin package "@memory/locked" could not be read from the workflow closure',
    );
  });

  test("reaches only the dependencies the workflow package declares", async () => {
    const undeclared = {
      manifest: {
        name: "held-pkg",
        version: "1.0.0",
        interchange: { directors: "directors.js", tools: "tools.js" },
      },
      modules: {
        "directors.js": { d: directorFactory("held-pkg/d") },
        "tools.js": {},
      },
    };
    const closure = memoryClosure(
      { manifest: { name: "memory-wf", version: "1.0.0" } },
      { "held-pkg": undeclared },
    );
    const definition = defineWorkflow({
      id: "memory-undeclared",
      steps: {
        a: agentStep("agent-a", { director: { id: "held-pkg/d", config: {} } }),
      },
    });

    const registry = await loadWorkflowDirectorRegistryFromClosure({
      closure,
      definition,
    });

    expect(() => registry.resolve({ id: "held-pkg/d", config: {} })).toThrow(
      UnknownDirectorIdError,
    );
    await expect(
      loadWorkflowPluginFactoriesFromClosure({
        closure,
        plugins: ["held-pkg"],
      }),
    ).rejects.toThrow(
      'plugin package "held-pkg" is not a direct dependency of the workflow package',
    );
    expect(closure.looked).toEqual([]);
  });

  test("reads null dependency fields as declaring no packages", async () => {
    const closure = memoryClosure(
      {
        manifest: lenientManifest({
          name: "memory-wf",
          version: "1.0.0",
          dependencies: null,
          optionalDependencies: null,
          interchange: { workflow: "./workflow.js" },
        }),
        modules: { "workflow.js": { default: SLEEP_WORKFLOW } },
      },
      {
        "held-pkg": {
          manifest: {
            name: "held-pkg",
            version: "1.0.0",
            interchange: { directors: "directors.js" },
          },
          modules: { "directors.js": { d: directorFactory("held-pkg/d") } },
        },
      },
    );
    const definition = defineWorkflow({
      id: "memory-null-deps",
      steps: {
        a: agentStep("agent-a", { director: { id: "held-pkg/d", config: {} } }),
      },
    });

    expect((await loadWorkflowDefinitionFromClosure({ closure })).id).toBe(
      "memory-workflow",
    );
    const registry = await loadWorkflowDirectorRegistryFromClosure({
      closure,
      definition,
    });
    expect(() => registry.resolve({ id: "held-pkg/d", config: {} })).toThrow(
      UnknownDirectorIdError,
    );
    await expect(
      loadWorkflowPluginFactoriesFromClosure({
        closure,
        plugins: ["held-pkg"],
      }),
    ).rejects.toThrow(
      'plugin package "held-pkg" is not a direct dependency of the workflow package',
    );
    expect(closure.looked).toEqual([]);
  });

  test.each(["length", ["length"]])(
    "refuses dependencies of %p before reaching any dependency",
    async (dependencies) => {
      const closure = memoryClosure({
        manifest: lenientManifest({
          name: "memory-wf",
          version: "1.0.0",
          dependencies,
        }),
      });
      const definition = defineWorkflow({
        id: "memory-malformed-deps",
        steps: {
          a: agentStep("agent-a", {
            director: { id: "length/d", config: {} },
          }),
        },
      });

      await expect(
        loadWorkflowPluginFactoriesFromClosure({
          closure,
          plugins: ["length"],
        }),
      ).rejects.toThrow(/failed validation: dependencies must be an object/);
      await expect(
        loadWorkflowDirectorRegistryFromClosure({ closure, definition }),
      ).rejects.toThrow(/failed validation: dependencies must be an object/);
      expect(closure.looked).toEqual([]);
    },
  );

  test("names a declared plugin the closure holds no package for", async () => {
    const closure = memoryClosure({
      manifest: {
        name: "memory-wf",
        version: "1.0.0",
        dependencies: { "@memory/absent": "1.0.0" },
      },
    });

    await expect(
      loadWorkflowPluginFactoriesFromClosure({
        closure,
        plugins: ["@memory/absent"],
      }),
    ).rejects.toThrow(
      'plugin package "@memory/absent" is a dependency of the workflow package, but the workflow closure at memory:memory-wf holds no package under that name',
    );
    expect(closure.looked).toEqual(["@memory/absent"]);
  });

  test("resolves loop fns and action handlers by export name", async () => {
    const keepGoing = () => true;
    const echo = (input: unknown) => Promise.resolve(input);
    const closure = memoryClosure({
      manifest: {
        name: "memory-wf",
        version: "1.0.0",
        interchange: { loops: "./loops.js", actions: "./actions.js" },
      },
      modules: {
        "loops.js": { keepGoing },
        "actions.js": { echo },
      },
    });

    const loops = await loadWorkflowLoopFnsFromClosure({ closure });
    const actions = await loadWorkflowActionHandlersFromClosure({ closure });

    expect(loops("keepGoing")).toBe(keepGoing);
    expect(actions("echo")).toBe(echo);
    expect(() => loops("missing")).toThrow(/exports no loop fn/);
  });

  test("does not take a plain module object's inherited functions as exports", async () => {
    const closure = memoryClosure({
      manifest: {
        name: "memory-wf",
        version: "1.0.0",
        interchange: { loops: "./loops.js", actions: "./actions.js" },
      },
      modules: { "loops.js": {}, "actions.js": {} },
    });

    const loops = await loadWorkflowLoopFnsFromClosure({ closure });
    const actions = await loadWorkflowActionHandlersFromClosure({ closure });

    expect(() => loops("toString")).toThrow(/exports no loop fn/);
    expect(() => actions("hasOwnProperty")).toThrow(
      /exports no action handler/,
    );
  });
});
