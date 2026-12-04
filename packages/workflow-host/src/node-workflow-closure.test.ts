import { afterEach, describe, expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";

import { openNodeWorkflowClosure } from "./node-workflow-closure";
import {
  loadWorkflowDefinitionFromClosure,
  loadWorkflowPluginFactoriesFromClosure,
} from "./workflow-definition-loader";

const tempDirs: string[] = [];

afterEach(async () => {
  for (const dir of tempDirs.splice(0)) {
    await fs.rm(dir, { recursive: true, force: true });
  }
});

async function tempDir(prefix: string): Promise<string> {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

async function writeJSON(file: string, value: unknown): Promise<void> {
  await fs.writeFile(file, JSON.stringify(value), "utf8");
}

const OUTSIDE_MODULE = `export const outside = true;\n`;

function recordingImports(imported: string[]) {
  return {
    importModule: (url: string) => {
      imported.push(url);
      return Promise.resolve({});
    },
  };
}

describe("on-disk closure entry containment", () => {
  test("refuses a workflow entry that is a symlink to a file outside the package", async () => {
    const base = await tempDir("closure-escape-");
    const packageDir = path.join(base, "wf");
    await fs.mkdir(packageDir);
    await fs.writeFile(path.join(base, "outside.js"), OUTSIDE_MODULE);
    await fs.symlink(
      path.join(base, "outside.js"),
      path.join(packageDir, "workflow.js"),
    );
    await writeJSON(path.join(packageDir, "package.json"), {
      name: "wf",
      version: "1.0.0",
      interchange: { workflow: "./workflow.js" },
    });
    const imported: string[] = [];
    const closure = await openNodeWorkflowClosure(
      packageDir,
      recordingImports(imported),
    );

    await expect(
      loadWorkflowDefinitionFromClosure({ closure }),
    ).rejects.toThrow(/escapes the package directory via a symlink/);
    expect(imported).toEqual([]);
  });

  test("refuses a plugin tools entry that is a symlink out of the plugin package", async () => {
    const base = await tempDir("closure-plugin-escape-");
    const packageDir = path.join(base, "wf");
    const pluginStore = path.join(base, "store", "lsp");
    await fs.mkdir(path.join(packageDir, "node_modules"), { recursive: true });
    await fs.mkdir(pluginStore, { recursive: true });
    await writeJSON(path.join(packageDir, "package.json"), {
      name: "wf",
      version: "1.0.0",
      dependencies: { lsp: "1.0.0" },
    });
    await writeJSON(path.join(pluginStore, "package.json"), {
      name: "lsp",
      version: "1.0.0",
      interchange: { tools: "./tools.js" },
    });
    await fs.writeFile(path.join(base, "outside.js"), OUTSIDE_MODULE);
    await fs.symlink(
      path.join(base, "outside.js"),
      path.join(pluginStore, "tools.js"),
    );
    await fs.symlink(pluginStore, path.join(packageDir, "node_modules", "lsp"));
    const imported: string[] = [];
    const closure = await openNodeWorkflowClosure(
      packageDir,
      recordingImports(imported),
    );

    await expect(
      loadWorkflowPluginFactoriesFromClosure({ closure, plugins: ["lsp"] }),
    ).rejects.toThrow(/escapes the package directory via a symlink/);
    expect(imported).toEqual([]);
  });

  test("refuses a dependency whose package.json links out of its package", async () => {
    const base = await tempDir("closure-manifest-escape-");
    const packageDir = path.join(base, "wf");
    const pluginStore = path.join(base, "store", "lsp");
    const outside = path.join(base, "outside");
    await fs.mkdir(path.join(packageDir, "node_modules"), { recursive: true });
    await fs.mkdir(pluginStore, { recursive: true });
    await fs.mkdir(outside);
    await writeJSON(path.join(packageDir, "package.json"), {
      name: "wf",
      version: "1.0.0",
      dependencies: { lsp: "1.0.0" },
    });
    // With the manifest's directory as the package, `outside.js` would be
    // inside it.
    await writeJSON(path.join(outside, "package.json"), {
      name: "lsp",
      version: "1.0.0",
      interchange: { tools: "./outside.js" },
    });
    await fs.writeFile(path.join(outside, "outside.js"), OUTSIDE_MODULE);
    await fs.symlink(
      path.join(outside, "package.json"),
      path.join(pluginStore, "package.json"),
    );
    await fs.symlink(pluginStore, path.join(packageDir, "node_modules", "lsp"));
    const imported: string[] = [];
    const closure = await openNodeWorkflowClosure(
      packageDir,
      recordingImports(imported),
    );

    await expect(
      loadWorkflowPluginFactoriesFromClosure({ closure, plugins: ["lsp"] }),
    ).rejects.toThrow(/links out of the package directory/);
    expect(imported).toEqual([]);
  });

  test("refuses a workflow package whose package.json links out of it", async () => {
    const base = await tempDir("closure-root-manifest-escape-");
    const packageDir = path.join(base, "wf");
    await fs.mkdir(packageDir);
    await writeJSON(path.join(base, "package.json"), {
      name: "wf",
      version: "1.0.0",
    });
    await fs.symlink(
      path.join(base, "package.json"),
      path.join(packageDir, "package.json"),
    );

    await expect(openNodeWorkflowClosure(packageDir)).rejects.toThrow(
      /links out of the package directory/,
    );
  });

  test("reads a manifest that links to a file inside its package", async () => {
    const packageDir = await tempDir("closure-manifest-inside-");
    await fs.mkdir(path.join(packageDir, "metadata"));
    await writeJSON(path.join(packageDir, "metadata", "package.json"), {
      name: "wf",
      version: "1.0.0",
    });
    await fs.symlink(
      path.join(packageDir, "metadata", "package.json"),
      path.join(packageDir, "package.json"),
    );

    const closure = await openNodeWorkflowClosure(packageDir);

    expect(closure.root.manifest.name).toBe("wf");
  });

  test("names a workflow package directory that does not exist", async () => {
    const missing = path.join(await tempDir("closure-missing-"), "gone");

    await expect(openNodeWorkflowClosure(missing)).rejects.toThrow(
      `workflow package directory ${JSON.stringify(missing)} could not be resolved`,
    );
  });

  test("imports an entry whose file name a URL would read differently", async () => {
    const packageDir = await tempDir("closure-entry-name-");
    await writeJSON(path.join(packageDir, "package.json"), {
      name: "wf",
      version: "1.0.0",
    });
    const entry = "my work#flow 100%.mjs";
    await fs.writeFile(
      path.join(packageDir, entry),
      "export const loaded = true;\n",
    );
    const closure = await openNodeWorkflowClosure(packageDir);

    const module = await (
      await closure.root.resolveEntry(entry, "workflow")
    ).import();

    expect(module).toMatchObject({ loaded: true });
  });

  test("refuses an entry that names a directory, even one with an index", async () => {
    const packageDir = await tempDir("closure-entry-dir-");
    await writeJSON(path.join(packageDir, "package.json"), {
      name: "wf",
      version: "1.0.0",
    });
    await fs.mkdir(path.join(packageDir, "dist"));
    await fs.writeFile(
      path.join(packageDir, "dist", "index.js"),
      "export const loaded = true;\n",
    );
    const closure = await openNodeWorkflowClosure(packageDir);

    await expect(closure.root.resolveEntry("dist", "workflow")).rejects.toThrow(
      /names a directory, not a module file/,
    );
  });

  test("a dependency name that is a path does not leave node_modules", async () => {
    const base = await tempDir("closure-dep-name-");
    const packageDir = path.join(base, "wf");
    await fs.mkdir(path.join(packageDir, "node_modules"), { recursive: true });
    await writeJSON(path.join(packageDir, "package.json"), {
      name: "wf",
      version: "1.0.0",
    });
    // The package `../sibling` would reach if it were joined as a path.
    await fs.mkdir(path.join(packageDir, "sibling"));
    await writeJSON(path.join(packageDir, "sibling", "package.json"), {
      name: "../sibling",
      version: "1.0.0",
    });
    const closure = await openNodeWorkflowClosure(packageDir);

    expect(await closure.dependency("../sibling")).toBeUndefined();
    expect(await closure.dependency("@scope/../../sibling")).toBeUndefined();
  });

  // The materializer links a scoped slot across the scope directory, and a
  // data root may itself be a symlink, so the lexical and real paths differ.
  test("resolves a scoped dependency's entry under a symlinked store root", async () => {
    const realRoot = await tempDir("closure-scoped-real-");
    const linkRoot = path.join(await tempDir("closure-scoped-link-"), "root");
    await fs.symlink(realRoot, linkRoot);
    const wf = path.join(realRoot, "store", "@acme", "wf", "1.0.0");
    const dep = path.join(realRoot, "store", "@acme", "lsp", "2.0.0");
    await fs.mkdir(path.join(wf, "node_modules", "@acme"), { recursive: true });
    await fs.mkdir(dep, { recursive: true });
    await writeJSON(path.join(wf, "package.json"), {
      name: "@acme/wf",
      version: "1.0.0",
      dependencies: { "@acme/lsp": "^2" },
    });
    await writeJSON(path.join(dep, "package.json"), {
      name: "@acme/lsp",
      version: "2.0.0",
      interchange: { tools: "./tools.js" },
    });
    await fs.writeFile(path.join(dep, "tools.js"), "export {};\n");
    const slot = path.join(wf, "node_modules", "@acme", "lsp");
    await fs.symlink(path.relative(path.dirname(slot), dep), slot);

    const closure = await openNodeWorkflowClosure(
      path.join(linkRoot, "store", "@acme", "wf", "1.0.0"),
    );
    const pkg = await closure.dependency("@acme/lsp");
    if (pkg === undefined) throw new Error("dependency missing");
    expect(pkg.manifest.name).toBe("@acme/lsp");
    const entry = await pkg.resolveEntry("./tools.js", "tools");
    expect(await entry.import()).toEqual({});
  });
});
