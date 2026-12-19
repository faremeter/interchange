import { execFile, spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import readline from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

import {
  test,
  expect,
  type APIRequestContext,
  type PlaywrightWorkerArgs,
} from "@playwright/test";
import { type } from "arktype";

import { sidecarLaunch, type SidecarIdentity } from "./harness/sidecar-launch";

// An author's action workflow, from TypeScript source to a run whose action
// visibly did its work, against the production hub with a real sidecar.
//
// The spec takes the steps a workflow author takes, with no browser and no
// stubbed route:
//
//   1. Write a TypeScript workflow package whose action handler is typed
//      against `@intx/workflow`.
//   2. Build it to one ESM module with the `bun build` CLI.
//   3. Create a `workflow` asset, mint a git token, and `git push` the
//      package to the asset's smart-HTTP remote.
//   4. Deploy it through `POST /workflows/deployments`. The hub's local
//      process provisioner starts the sidecar, or the author registers one
//      and starts it from the registration's response.
//   5. Trigger a run through `POST /workflows/:runId/mail`.
//   6. Read the run's events through the hub's run read routes.
//
// The action counts the words of the trigger message and posts the count to
// a webhook through `ctx.perform`. Two independent observations prove the
// handler ran: the webhook server in this process receives the count, and
// the step output the run committed carries the same count.

const HERE = path.dirname(fileURLToPath(import.meta.url));
// admin-ui-e2e/ -> tests/ -> repo root.
const REPO_ROOT = path.resolve(HERE, "..", "..");

const HUB_URL = process.env["E2E_HUB_URL"];
const HUB_DATA_DIR = process.env["E2E_HUB_DATA_DIR"];
const LOGIN_EMAIL = process.env["E2E_LOGIN_EMAIL"];
const LOGIN_PASSWORD = process.env["E2E_LOGIN_PASSWORD"];
const TENANT_ID = process.env["E2E_WORKFLOW_TENANT_ID"];

const PACKAGE_NAME = "@acme/word-report";
const ENTRY = "./dist/workflow.mjs";
const STEP_ID = "report";

const TRIGGER_TEXT = "please count the words in this short message";
const EXPECTED_REPORT = { words: 8, longest: "message" };

const run = promisify(execFile);

function required(name: string, value: string | undefined): string {
  if (value === undefined || value === "") {
    throw new Error(`${name} is not set; global setup did not run`);
  }
  return value;
}

// How the deployment's history on a sidecar differs from the Hub's, or null
// when the Hub holds all of it. The comparison reads the repositories with
// workspace code, which only a Bun process with the source conditions loads.
async function unreceivedHistory(
  hubDataDir: string,
  sidecarsDir: string,
  address: string,
): Promise<string | null> {
  const { stdout } = await run("bun", [
    "--conditions=intx-src",
    path.join(HERE, "harness", "unreceived-history.ts"),
    hubDataDir,
    sidecarsDir,
    address,
  ]);
  const answer = stdout.trim();
  return answer === "" ? null : answer;
}

const WordReport = type({ words: "number", longest: "string" });
const IdResponse = type({ id: "string" });
const OfferingsResponse = type({ data: type({ id: "string" }).array() });
const GitTokenResponse = type({ secret: "string" });
const TriggerResponse = type({ runId: "string", address: "string" });
const RunListResponse = type({ runIds: "string[]" });
const RunEventsResponse = type({
  events: type({
    type: "string",
    body: "Record<string, unknown>",
  }).array(),
});
const StepOutput = type({ ref: "string" });
const SidecarRegistration = type({
  sidecarId: "string",
  token: "string",
  hubWebSocketUrl: "string",
  "adapterManifest?": "unknown[]",
});

// The operator's provisioner starts the first sidecar. The author registers
// the second and runs it as they would on their own machine.
const PLACEMENTS = [
  { sidecar: "a real sidecar", assetName: "word-report", registered: false },
  {
    sidecar: "a sidecar its author registered",
    assetName: "word-report-registered",
    registered: true,
  },
] as const;

// The author's `src/workflow.ts`. A handler receives no host configuration,
// so the webhook URL is part of the source.
function authorWorkflowSource(webhookURL: string): string {
  return `import {
  action,
  defineWorkflow,
  type ActionHandler,
} from "@intx/workflow/definition";

interface WordReport {
  words: number;
  longest: string;
}

function wordReport(text: string): WordReport {
  const words = text.split(/\\s+/).filter((w) => w.length > 0);
  const longest = words.reduce((a, b) => (b.length > a.length ? b : a), "");
  return { words: words.length, longest };
}

export const workflow = defineWorkflow({
  id: "wf_word_report",
  trigger: { type: "mail", to: "word-report@placeholder.invalid" },
  steps: {
    ${STEP_ID}: action({
      handler: "report",
      input: { from: "trigger.payload.parts[0].text" },
      effect: { requires: ["notify"] },
    }),
  },
});

export const report: ActionHandler = async (input, ctx) => {
  if (typeof input !== "string") {
    throw new Error("expected the message text, got " + JSON.stringify(input));
  }
  const result: WordReport = wordReport(input);
  await ctx.perform({
    effectId: "notify-webhook",
    capability: "notify",
    run: async () => {
      const res = await fetch(${JSON.stringify(webhookURL)}, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ report: result }),
      });
      return res.status;
    },
  });
  return result;
};
`;
}

// Lay the author's project out on disk and build it. `@intx/workflow` is the
// project's dependency; the link stands in for `bun install`.
async function buildAuthorPackage(
  projectDir: string,
  webhookURL: string,
): Promise<void> {
  fs.mkdirSync(path.join(projectDir, "src"), { recursive: true });
  fs.mkdirSync(path.join(projectDir, "node_modules", "@intx"), {
    recursive: true,
  });
  fs.symlinkSync(
    path.join(REPO_ROOT, "packages", "workflow"),
    path.join(projectDir, "node_modules", "@intx", "workflow"),
  );
  fs.writeFileSync(
    path.join(projectDir, "src", "workflow.ts"),
    authorWorkflowSource(webhookURL),
  );
  fs.writeFileSync(
    path.join(projectDir, "package.json"),
    `${JSON.stringify(
      {
        name: PACKAGE_NAME,
        version: "1.0.0",
        type: "module",
        interchange: { workflow: ENTRY, actions: ENTRY },
      },
      null,
      2,
    )}\n`,
  );
  fs.writeFileSync(path.join(projectDir, ".gitignore"), "node_modules/\n");
  await run(
    "bun",
    [
      "build",
      "src/workflow.ts",
      "--target=bun",
      "--format=esm",
      "--conditions=intx-src",
      "--outfile=dist/workflow.mjs",
    ],
    { cwd: projectDir },
  );
}

async function gitPush(
  projectDir: string,
  remote: string,
  tokenSecret: string,
): Promise<string> {
  const authRemote = new URL(remote);
  authRemote.username = "x-access-token";
  authRemote.password = tokenSecret;
  const env = {
    ...process.env,
    GIT_TERMINAL_PROMPT: "0",
    GIT_AUTHOR_NAME: "Acme Author",
    GIT_AUTHOR_EMAIL: "author@acme.test",
    GIT_COMMITTER_NAME: "Acme Author",
    GIT_COMMITTER_EMAIL: "author@acme.test",
  };
  const git = (args: string[]) =>
    run("git", ["-c", "credential.helper=", ...args], {
      cwd: projectDir,
      env,
    });
  await git(["init", "--quiet", "--initial-branch=main"]);
  await git(["fetch", "--quiet", authRemote.toString(), "main"]);
  await git(["reset", "--quiet", "--soft", "FETCH_HEAD"]);
  await git(["add", "-A"]);
  await git(["commit", "--quiet", "-m", "Add the word report workflow"]);
  await git(["push", "--quiet", authRemote.toString(), "HEAD:main"]);
  const { stdout } = await git(["rev-parse", "HEAD"]);
  return stdout.trim();
}

// A test that times out never reaches its own cleanup, so `afterEach` stops
// these.
const startedSidecars: ChildProcess[] = [];

// Starts a sidecar from what registering it returned. Resolves once the Hub
// accepted it, and fails if it exits before.
function startSidecar(
  identity: SidecarIdentity,
  dataDir: string,
): Promise<void> {
  const { command, args, cwd, env } = sidecarLaunch(identity, dataDir);
  const child = spawn(command, args, {
    cwd,
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });
  startedSidecars.push(child);
  return new Promise<void>((resolve, reject) => {
    child.once("exit", (code, signal) => {
      reject(
        new Error(
          `the registered sidecar exited (${String(code ?? signal)}) before the Hub accepted it`,
        ),
      );
    });
    for (const output of [child.stdout, child.stderr]) {
      readline.createInterface({ input: output }).on("line", (line) => {
        process.stdout.write(`[registered sidecar] ${line}\n`);
        if (line.includes("The Hub accepted this sidecar")) resolve();
      });
    }
  });
}

async function stopSidecar(child: ChildProcess): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const exited = once(child, "exit");
  child.kill("SIGTERM");
  await exited;
}

async function expectJSON(
  res: Awaited<ReturnType<APIRequestContext["get"]>>,
  status: number,
): Promise<unknown> {
  const body: unknown = await res.json();
  if (res.status() !== status) {
    throw new Error(
      `expected ${String(status)} from ${res.url()}, got ${String(res.status())}: ${JSON.stringify(body)}`,
    );
  }
  return body;
}

async function authorRunsAction(
  playwright: PlaywrightWorkerArgs["playwright"],
  { assetName, registered }: (typeof PLACEMENTS)[number],
): Promise<void> {
  const hubURL = required("E2E_HUB_URL", HUB_URL);
  const hubDataDir = required("E2E_HUB_DATA_DIR", HUB_DATA_DIR);
  const tenantId = required("E2E_WORKFLOW_TENANT_ID", TENANT_ID);
  const sidecarsDir = path.join(
    hubDataDir,
    registered ? "registered-sidecars" : "local-sidecars",
  );

  // The raw bodies, parsed by the assertions, so a malformed one fails the
  // test instead of throwing in the server.
  const webhookBodies: string[] = [];
  const webhook = http.createServer((req, res) => {
    let body = "";
    req.on("data", (chunk: Buffer) => {
      body += chunk.toString("utf-8");
    });
    req.on("end", () => {
      webhookBodies.push(body);
      res.writeHead(204).end();
    });
  });
  await new Promise<void>((resolve) => {
    webhook.listen(0, "127.0.0.1", resolve);
  });
  const address = webhook.address();
  if (address === null || typeof address === "string") {
    throw new Error("webhook server has no port");
  }
  const webhookURL = `http://127.0.0.1:${String(address.port)}/hook`;

  // better-auth refuses a state-changing request whose Origin is not its
  // base URL, so every call carries the hub's own origin.
  const api = await playwright.request.newContext({
    baseURL: hubURL,
    extraHTTPHeaders: { Origin: hubURL },
  });
  const projectDir = fs.mkdtempSync(path.join(os.tmpdir(), `${assetName}-`));
  try {
    await expectJSON(
      await api.post("/api/auth/sign-in/email", {
        data: {
          email: required("E2E_LOGIN_EMAIL", LOGIN_EMAIL),
          password: required("E2E_LOGIN_PASSWORD", LOGIN_PASSWORD),
        },
      }),
      200,
    );
    const tenantAPI = (route: string) => `/api/tenants/${tenantId}${route}`;

    // Publish the author's package to a new workflow asset.
    await buildAuthorPackage(projectDir, webhookURL);
    const asset = IdResponse.assert(
      await expectJSON(
        await api.post(tenantAPI("/assets"), {
          data: { kind: "workflow", name: assetName },
        }),
        201,
      ),
    );
    const token = GitTokenResponse.assert(
      await expectJSON(
        await api.post(tenantAPI("/git-tokens"), {
          data: {
            name: `${assetName}-push`,
            resource: `asset:${asset.id}`,
            refPattern: "**",
            actions: ["can_read", "can_push"],
            expiresAt: new Date(Date.now() + 10 * 60 * 1000).toISOString(),
          },
        }),
        201,
      ),
    );
    const commitSha = await gitPush(
      projectDir,
      `${hubURL}${tenantAPI(`/assets/workflow/${assetName}.git`)}`,
      token.secret,
    );

    // Deploy it on the tenant's inference offering, as the launch form does.
    const offerings = OfferingsResponse.assert(
      await expectJSON(await api.get(tenantAPI("/catalog/offerings")), 200),
    );
    const offeringId = offerings.data[0]?.id;
    if (offeringId === undefined) {
      throw new Error("the seeded tenant has no inference offering");
    }
    let registration: typeof SidecarRegistration.infer | undefined;
    if (registered) {
      registration = SidecarRegistration.assert(
        await expectJSON(
          await api.post(tenantAPI("/sidecars"), {
            data: { custodian: "principal" },
          }),
          201,
        ),
      );
      await startSidecar(
        registration,
        path.join(sidecarsDir, registration.sidecarId),
      );
    }
    const deployment = IdResponse.assert(
      await expectJSON(
        await api.post(tenantAPI("/workflows/deployments"), {
          data: {
            source: {
              kind: "asset",
              assetId: asset.id,
              package: { format: "source", commitSha },
            },
            entry: ENTRY,
            sourceOfferingIds: [offeringId],
            defaultSourceOfferingId: offeringId,
            ...(registered ? { placementHint: "registered" } : {}),
          },
        }),
        201,
      ),
    );

    // The deploy route returns before the sidecar holds the deployment, so
    // the first trigger may be refused as not ready. A timeout reports the
    // last refusal as the received value.
    let deploymentAddress: string | undefined;
    await expect
      .poll(
        async () => {
          const res = await api.post(
            tenantAPI(`/workflows/${deployment.id}/mail`),
            { data: { content: TRIGGER_TEXT } },
          );
          if (res.status() !== 202) {
            return `${String(res.status())} ${await res.text()}`;
          }
          deploymentAddress = TriggerResponse.assert(await res.json()).address;
          return "accepted";
        },
        { timeout: 90_000 },
      )
      .toBe("accepted");

    // Wait for the run to reach a terminal event.
    let events: (typeof RunEventsResponse.infer)["events"] = [];
    await expect
      .poll(
        async () => {
          const { runIds } = RunListResponse.assert(
            await expectJSON(
              await api.get(tenantAPI(`/workflows/${deployment.id}/runs`)),
              200,
            ),
          );
          const runId = runIds[0];
          if (runId === undefined) return undefined;
          events = RunEventsResponse.assert(
            await expectJSON(
              await api.get(
                tenantAPI(`/workflows/${deployment.id}/runs/${runId}/events`),
              ),
              200,
            ),
          ).events;
          return events.find(
            (e) => e.type === "RunCompleted" || e.type === "RunFailed",
          )?.type;
        },
        { timeout: 90_000 },
      )
      .toBeDefined();
    expect(
      events.map((e) => e.type),
      JSON.stringify(events),
    ).toContain("RunCompleted");

    // The effect left the sidecar and reached the webhook.
    expect(webhookBodies).toHaveLength(1);
    const delivered = type({ report: WordReport }).assert(
      JSON.parse(webhookBodies[0] ?? ""),
    );
    expect(delivered.report).toEqual(EXPECTED_REPORT);

    // The run committed the handler's return value as the step output.
    const completed = events.find(
      (e) => e.type === "StepCompleted" && e.body["stepId"] === STEP_ID,
    );
    expect(completed, JSON.stringify(events)).toBeDefined();
    const { ref } = StepOutput.assert(completed?.body["output"]);
    expect(ref.startsWith("inline:")).toBe(true);
    expect(WordReport.assert(JSON.parse(ref.slice("inline:".length)))).toEqual(
      EXPECTED_REPORT,
    );

    // The sidecar goes on committing the run's history after the run ends,
    // and the Hub must take it: the Hub's tips meet the sidecar's.
    const address = required("deployment address", deploymentAddress);
    await expect
      .poll(() => unreceivedHistory(hubDataDir, sidecarsDir, address), {
        timeout: 60_000,
      })
      .toBeNull();

    if (registration !== undefined) {
      const unregistered = await api.delete(
        tenantAPI(`/sidecars/${registration.sidecarId}`),
      );
      expect(unregistered.status(), await unregistered.text()).toBe(204);
    }
  } finally {
    await api.dispose();
    await new Promise<void>((resolve) => {
      webhook.close(() => {
        resolve();
      });
    });
    fs.rmSync(projectDir, { recursive: true, force: true });
  }
}

test.afterEach(async () => {
  for (const child of startedSidecars.splice(0)) await stopSidecar(child);
});

for (const placement of PLACEMENTS) {
  test(`an author's TypeScript action workflow runs its action on ${placement.sidecar}`, async ({
    playwright,
  }) => {
    test.setTimeout(180_000);
    await authorRunsAction(playwright, placement);
  });
}
