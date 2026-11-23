// Phase 4.7 LATENCY GATE benchmark (NOT a CI test).
//
// Measures the per-turn round-trip latency of an interactive mail agent on
// two paths, with the inference TEST PROVIDER so inference cost
// is fixed and near-zero -- the measured delta is the INFRASTRUCTURE the
// unified host adds over the in-process runtime, not inference.
//
// No agent stays live between turns. Every turn builds the agent, restores
// the conversation from the step's store, runs one turn, and closes the
// agent. So each sample is the per-turn build and restore cost, and the
// conversation grows by one turn per message: a late sample pays the
// restore of a long conversation. Both agents have no tools, so a sample
// does not include the start cost of tools or of an LSP server.
//
//   BASELINE (in-process): per turn, a fresh `@intx/agent` agent built
//     over ONE persistent isogit ContextStore (so its reactor restores
//     every earlier turn), driven via `agent.send(text)` and then closed.
//     No IPC, no claim-check substrate, no dispatch loop. The same HTTP
//     mock inference server the unified path uses, in echo mode, so the
//     provider is byte-for-byte identical and inference is ~0.
//
//   UNIFIED (child): an `onTrigger({ on: mail, body })` deployment whose
//     body is one agent step that sets `replyByMail: true`, the shape of an
//     interactive mail agent. A step runs one turn per invocation, so each
//     mail is a new body run on the real spawn-real path -- hub routeMail
//     -> sidecar hub-link -> supervisor inbox claim-check write+read ->
//     dispatch loop -> trigger.fire (the first mail) or signal.deliver
//     (each later mail) IPC -> the section spawns the body run -> step
//     build (agent, conversation restore from the workflow-run substrate)
//     -> agent.send -> the reply mail to the Hub -> settle (commit of the
//     turn) -> close -> body terminal -> the section parks for the next
//     event, which the supervisor sees as the run's park.
//     Timed inside the supervisor (which runs in
//     the sidecar subprocess, so both ends of the IPC round-trip are
//     visible in one process) via the `onDispatchTiming` observability
//     hook, gated by `SIDECAR_LATENCY_BENCH_FILE`. The supervisor appends
//     `<messageId> dispatch-start|reply-produced <perf.now ms>` lines that
//     this harness reads after the run.
//
// Boundary equivalence (documented; kept equivalent across paths):
//   - BASELINE measured interval: from just before `createAgent` to the
//     resolution of `agent.close()` -- the build, the restore, the one
//     `agent.send` (which resolves on the director's `connector.reply`),
//     and the close.
//   - UNIFIED measured interval: `dispatch-start` (the inbox entry is
//     dequeued for dispatch, claim-check read complete, the trigger or
//     signal about to forward) to `reply-produced` (the section's park for
//     the next event lands back at the supervisor). This brackets the SAME
//     build-send-close turn the baseline times, PLUS exactly the infra the
//     unified path adds per event: claim-check read, IPC down, child
//     bytes-read, the body run's spawn and log, step env and durable
//     conversation restore, the send of the reply mail, the settle commit
//     to the substrate, the park IPC up + commit.
//   So DELTA = UNIFIED - BASELINE isolates the unified infra tax.
//
// Both paths measure the SUSTAINED interactive case: back-to-back
// messages to ONE step, message N+1 fired only after reply N (no
// pipelining). The FIRST message is discarded on each path: it pays
// one-time process costs (module load, JIT, the first inference
// connection) that no later turn pays. The agent build is not one of
// them -- every measured turn pays it. The trend (OLS slope) and the
// early/late window rows show how the per-turn cost grows as the
// conversation gets longer. The turn rows give the per-event cost at the
// 1st, 50th and 200th measured turn, when `--messages` reaches them.
//
// Run:
//   bun run tests/workflow-deploy/latency-gate.bench.ts \
//     [--messages N] [--out <dir>]
//
// Writes <out>/raw-baseline.csv, <out>/raw-unified.csv, and
// <out>/results.json. Prints the percentile table to stdout. Not matched
// by `bun test` (it is a `.bench.ts`, not a `.test.ts`), so `make test`
// never runs it; it is type-checked by `make build` via this directory's
// tsconfig.

import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { defineAgent, createDefaultDirectorRegistry } from "@intx/agent";
import { noopAuditStore, permissiveAuthorize } from "@intx/agent/testing";
import { createAgent, type Agent } from "@intx/agent";
import type { BaseEnv } from "@intx/agent";
import { generateKeyPair, createSSHSignature } from "@intx/crypto";
import {
  createIsogitStore,
  type CommitSigner,
} from "@intx/storage-isogit/node";
import type { HarnessConfig, InferenceSource } from "@intx/types/runtime";
import { deriveRunAddress } from "@intx/workflow-deploy";
import { tenant as tenantTable } from "@intx/db/schema";
import {
  createTestDb,
  harnessDbEnvAvailable,
  type TestDb,
} from "@intx/test-harness/db-harness";
import {
  seedAsset,
  seedPrincipal,
  tenantSlugFromId,
} from "@intx/test-harness/seed";

import {
  deployWorkflowSourceForTest,
  fireMailTrigger,
  startDeployFlowEnv,
  startMockInference,
  type DeployFlowEnv,
  type MockInference,
} from "../hub-agent/lib/deploy-flow-env";
import { onTriggerBodyEntry } from "./fixtures/on-trigger-body";

const DEPLOYMENT_DOMAIN = "integration.interchange";
const DEPLOYMENT_ID = "run_latency-gate-bench";
const SECTION_ID = "section";
const STEP_ID = "step1";

// The definition's own tenant, the caller principal that creates the
// deployment's definition asset, and that asset id. The install/approve freeze
// and the anchor `workflow_run` insert write against these, so they must exist
// in the real DB before the unified deploy runs.
const TENANT_ID = "tnt_latency_gate_bench";
const CALLER_PRINCIPAL_ID = "prn_latency_gate_bench";
const DEFINITION_ASSET_ID = "ast_latency_gate_wf";

// One steady-state message body. The echo provider reflects it; content
// is irrelevant to the infra timing as long as it is a small, fixed
// conversation body (so inference stays ~0 and constant across messages).
const BODY = "Latency-gate steady-state probe body 0xC0FFEE.";

type BenchOpts = {
  messages: number;
  outDir: string;
};

function parseArgs(argv: string[]): BenchOpts {
  let messages = 500;
  let outDir = path.resolve(
    import.meta.dir,
    "../../dispatch/workflow-launch-and-converge/p4-7-latency",
  );
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--messages") {
      const next = argv[i + 1];
      if (next === undefined) throw new Error("--messages requires a value");
      const parsed = Number.parseInt(next, 10);
      if (!Number.isFinite(parsed) || parsed <= 0) {
        throw new Error(`--messages must be a positive integer, got ${next}`);
      }
      messages = parsed;
      i += 1;
    } else if (arg === "--out") {
      const next = argv[i + 1];
      if (next === undefined) throw new Error("--out requires a value");
      outDir = path.resolve(next);
      i += 1;
    } else {
      throw new Error(`unknown argument: ${arg}`);
    }
  }
  return { messages, outDir };
}

// --- percentile statistics -------------------------------------------------

type Stats = {
  n: number;
  min: number;
  p50: number;
  p95: number;
  p99: number;
  mean: number;
  max: number;
};

/**
 * Nearest-rank percentile on a copy sorted ascending. `p` in [0,100].
 * Nearest-rank (rather than interpolation) keeps the reported value an
 * actually-observed sample, which is the honest choice for a latency
 * distribution a human will read.
 */
function percentile(sortedAsc: number[], p: number): number {
  if (sortedAsc.length === 0) throw new Error("percentile of empty sample");
  const rank = Math.ceil((p / 100) * sortedAsc.length);
  const idx = Math.min(Math.max(rank, 1), sortedAsc.length) - 1;
  const value = sortedAsc[idx];
  if (value === undefined) throw new Error("percentile index out of range");
  return value;
}

function computeStats(samples: number[]): Stats {
  if (samples.length === 0) throw new Error("computeStats of empty sample");
  const sorted = [...samples].sort((a, b) => a - b);
  const sum = sorted.reduce((acc, v) => acc + v, 0);
  const min = sorted[0];
  const max = sorted[sorted.length - 1];
  if (min === undefined || max === undefined) {
    throw new Error("unreachable: non-empty sample has no min/max");
  }
  return {
    n: sorted.length,
    min,
    p50: percentile(sorted, 50),
    p95: percentile(sorted, 95),
    p99: percentile(sorted, 99),
    mean: sum / sorted.length,
    max,
  };
}

/**
 * The stats of the first and the last `windowFraction` of `samples`: the
 * per-turn cost of a short conversation against that of a long one.
 */
function computeWindows(
  samples: number[],
  windowFraction: number,
): { early: Stats; late: Stats } {
  const size = Math.max(1, Math.floor(samples.length * windowFraction));
  return {
    early: computeStats(samples.slice(0, size)),
    late: computeStats(samples.slice(samples.length - size)),
  };
}

// The share of the samples in each of the early and late windows.
const WINDOW_FRACTION = 0.1;

// The measured turns whose cost the bench reports on its own row.
const TURN_CHECKPOINTS: readonly number[] = [1, 50, 200];

// The samples on each side of a checkpoint that its median covers.
const CHECKPOINT_RADIUS = 2;

type TurnCheckpoint = {
  /** The 1-based measured turn. */
  turn: number;
  sample: number;
  /** The median of the samples within `CHECKPOINT_RADIUS` of the turn. */
  median: number;
};

/**
 * The cost of each checkpoint turn that `samples` reaches. A single sample is
 * noisy, so each row also carries the median of its neighbours.
 */
function computeTurnCheckpoints(samples: number[]): TurnCheckpoint[] {
  const out: TurnCheckpoint[] = [];
  for (const turn of TURN_CHECKPOINTS) {
    const sample = samples[turn - 1];
    if (sample === undefined) continue;
    const near = samples.slice(
      Math.max(0, turn - 1 - CHECKPOINT_RADIUS),
      turn + CHECKPOINT_RADIUS,
    );
    out.push({ turn, sample, median: computeStats(near).p50 });
  }
  return out;
}

function fmt(ms: number): string {
  return ms.toFixed(3);
}

type Trend = {
  firstSample: number;
  lastSample: number;
  /**
   * Ordinary-least-squares slope of round-trip-ms vs message index
   * (ms added per additional sustained message). Each turn restores the
   * whole conversation, so the slope is the cost of one more earlier turn
   * in the restore. A positive slope means the percentiles describe only
   * the measured window, not a stable distribution.
   */
  slopeMsPerMessage: number;
  interceptMs: number;
};

/** OLS linear fit of `samples` against their index 0..n-1. */
function computeTrend(samples: number[]): Trend {
  const n = samples.length;
  if (n === 0) throw new Error("computeTrend of empty sample");
  const first = samples[0];
  const last = samples[n - 1];
  if (first === undefined || last === undefined) {
    throw new Error("unreachable: non-empty sample has no first/last");
  }
  let sumX = 0;
  let sumY = 0;
  let sumXY = 0;
  let sumXX = 0;
  for (let i = 0; i < n; i += 1) {
    const y = samples[i];
    if (y === undefined) throw new Error("unreachable: sample hole");
    sumX += i;
    sumY += y;
    sumXY += i * y;
    sumXX += i * i;
  }
  const denom = n * sumXX - sumX * sumX;
  const slope = denom === 0 ? 0 : (n * sumXY - sumX * sumY) / denom;
  const intercept = (sumY - slope * sumX) / n;
  return {
    firstSample: first,
    lastSample: last,
    slopeMsPerMessage: slope,
    interceptMs: intercept,
  };
}

// --- baseline: one in-process agent built per turn -------------------------

/**
 * Drive `messages + 1` back-to-back turns against the supplied HTTP mock
 * inference URL. Each turn builds a fresh agent over one persistent store,
 * sends one message, and closes the agent, so each turn restores every
 * earlier turn. The first sample is discarded. Returns the per-turn
 * build-send-close round-trip samples in milliseconds.
 */
async function runBaseline(opts: {
  messages: number;
  inferenceURL: string;
}): Promise<number[]> {
  const workDir = fs.mkdtempSync(path.join(os.tmpdir(), "latency-baseline-"));
  const storeDir = path.join(workDir, "store");
  fs.mkdirSync(storeDir, { recursive: true });

  const source: InferenceSource = {
    id: "anthropic:mock-model",
    provider: "anthropic",
    baseURL: opts.inferenceURL,
    credentialId: "sk-mock",
    model: "mock-model",
  };

  // A real isogit ContextStore (the same store kind the unified step
  // agent uses for its conversation) so the baseline pays the same
  // per-turn context-commit and restore cost the in-process runtime pays.
  // Sign each commit's sshsig exactly as `agent-repo.ts` does for the
  // unified path; without a signer the baseline would skip the
  // per-commit signature and undercount its own floor.
  const signingKey = await generateKeyPair();
  const signer: CommitSigner = (payload) =>
    createSSHSignature(payload, signingKey.privateKey, signingKey.publicKey);

  const def = defineAgent({
    id: "latency-baseline-agent",
    systemPrompt: "You are the latency-gate baseline agent.",
    tools: [],
    capabilities: [],
    inference: { sources: [{ provider: "anthropic", model: "mock-model" }] },
  });

  // One turn: open the store, build the agent (its reactor restores every
  // earlier turn), send one message, close. The store is reopened each
  // turn, as the step build reopens its store for each invocation.
  const runTurn = async (): Promise<void> => {
    const env: BaseEnv = {
      sources: [source],
      defaultSource: source.id,
      storage: await createIsogitStore(storeDir, signer),
      workdir: storeDir,
      audit: noopAuditStore(),
      authorize: permissiveAuthorize(),
      directors: createDefaultDirectorRegistry(),
      // The mock inference server ignores the secret, but the harness asks
      // for one before each call.
      readCurrentMaterial: () => ({ secret: "sk-mock" }),
    };
    const agent: Agent = await createAgent(def, env);
    try {
      await agent.send(BODY);
    } finally {
      await agent.close();
    }
  };

  const samples: number[] = [];
  try {
    // First turn (discarded): it pays one-time process costs no later
    // turn pays.
    await runTurn();

    for (let i = 0; i < opts.messages; i += 1) {
      const t0 = performance.now();
      await runTurn();
      const t1 = performance.now();
      samples.push(t1 - t0);
    }
  } finally {
    fs.rmSync(workDir, { recursive: true, force: true });
  }
  return samples;
}

// --- unified: real spawn-real child path, timed in the supervisor ---------

/**
 * Deploy an onTrigger mail agent on the unified child path, fire
 * `messages + 1` back-to-back mails (one body step, sustained), and recover
 * the supervisor's per-event dispatch round-trip from the timing file the
 * `onDispatchTiming` hook appends. Every event is a new body run that
 * builds, restores and runs the step's agent, sends the reply mail, and
 * closes the agent. The first sample is discarded (one-time process costs).
 * Returns per-turn samples in milliseconds.
 */
async function runUnified(opts: {
  messages: number;
  timingFile: string;
  db: TestDb["db"];
}): Promise<number[]> {
  const env: DeployFlowEnv = await startDeployFlowEnv({
    inferenceEchoUserMessage: true,
    sidecarEnv: { SIDECAR_LATENCY_BENCH_FILE: opts.timingFile },
  });

  try {
    const deploymentMailAddress = deriveRunAddress({
      runId: DEPLOYMENT_ID,
      domain: DEPLOYMENT_DOMAIN,
    });

    const inferenceSource: InferenceSource = {
      id: "anthropic:mock-model",
      provider: "anthropic",
      baseURL: `http://localhost:${String(env.inference.server.port)}`,
      credentialId: "sk-mock",
      model: "mock-model",
    };

    const config: HarnessConfig = {
      sessionId: env.identity.sessionId,
      agentAddress: deploymentMailAddress,
      sources: [inferenceSource],
      defaultSource: "anthropic:mock-model",
    };

    const entryModule = onTriggerBodyEntry({
      address: deploymentMailAddress,
      sectionId: SECTION_ID,
      body: {
        variant: "agent",
        stepId: STEP_ID,
        systemPrompt: "You are the latency-gate unified agent.",
        agentId: `agent-${DEPLOYMENT_ID}-${STEP_ID}`,
        replyByMail: true,
      },
      workflowId: `wf_${DEPLOYMENT_ID}`,
      bodyWorkflowId: `wf_${DEPLOYMENT_ID}_body`,
    });

    // Deploy the onTrigger mail agent BY SOURCE-REF, the same code-sourced
    // front production drives. The helper registers the deployment on the
    // env, so the fire loop resolves it by `anchorRunId` with no manual
    // registration.
    const handle = await deployWorkflowSourceForTest(env, {
      entryModule,
      db: opts.db,
      tenantId: TENANT_ID,
      definitionAssetId: DEFINITION_ASSET_ID,
      anchorRunId: DEPLOYMENT_ID,
      deploymentDomain: DEPLOYMENT_DOMAIN,
      agentAddress: deploymentMailAddress,
      approvals: "approve-probed",
      config,
      sources: { [SECTION_ID]: [inferenceSource] },
    });
    if (!handle.publicKey) {
      throw new Error("unified bench: deploy did not return a public key");
    }

    // Confirm the deployment is routable before the first fire so a
    // first-run failure is attributable to the fire, not a half-wired
    // deploy.
    await waitForFirstRoutable(env, deploymentMailAddress);

    // Fire messages+1 mails back-to-back; pace strictly on the
    // supervisor's own `reply-produced` timing mark for the just-fired
    // message (NOT the hub-side workflow-run event poll, whose pack-push
    // pipeline lags as the repo grows and would conflate observation lag
    // with the measured interval). Exactly one message is in flight at a
    // time -- the sustained interactive case, no pipelining. The supervisor
    // keys the timing file on the inbound mail's `Message-Id` verbatim, so
    // the messageId we mint is the timing key. The first message's sample
    // pays one-time process costs and is discarded below.
    const orderedMessageIds: string[] = [];
    for (let i = 0; i < opts.messages + 1; i += 1) {
      const messageId = `<latency-${String(i)}@integration.interchange>`;
      await fireMailTrigger(env, deploymentMailAddress, {
        messageId,
        content: BODY,
      });
      // Wait until BOTH marks for this messageId are present, then proceed
      // to the next fire. The per-message wait scales with the (growing)
      // round-trip, so the timeout is generous.
      await waitForMessageReplyProduced(
        opts.timingFile,
        messageId,
        120_000,
        () => env.sidecarDiagnostics(),
      );
      orderedMessageIds.push(messageId);
    }

    const byMessage = parseTimingFile(opts.timingFile);
    const samples: number[] = [];
    // Discard the first run; the measured turns are the 2nd..Nth.
    for (let i = 1; i < orderedMessageIds.length; i += 1) {
      const messageId = orderedMessageIds[i];
      if (messageId === undefined) continue;
      const pair = byMessage.get(messageId);
      if (pair === undefined) {
        throw new Error(
          `unified bench: no timing pair for messageId ${messageId}; the supervisor's onDispatchTiming hook did not emit both marks`,
        );
      }
      samples.push(pair.replyProduced - pair.dispatchStart);
    }
    if (samples.length === 0) {
      throw new Error("unified bench: zero per-turn samples collected");
    }
    return samples;
  } finally {
    await env.teardown();
  }
}

type TimingPair = { dispatchStart: number; replyProduced: number };

/** Parse `<messageId> <marker> <atMs>` lines into per-message start/stop pairs. */
function parseTimingFile(file: string): Map<string, TimingPair> {
  const text = fs.readFileSync(file, "utf8");
  const starts = new Map<string, number>();
  const stops = new Map<string, number>();
  for (const line of text.split("\n")) {
    const trimmed = line.trim();
    if (trimmed === "") continue;
    const parts = trimmed.split(" ");
    // The supervisor's D2 attribution emits per-leg lines on this same
    // channel, shaped `<messageId> leg <leg> <phase> <atMs> [counters...]`.
    // The 4.7 round-trip gate only consumes the `<messageId> <marker> <atMs>`
    // round-trip lines, so any line whose second field is the `leg`
    // discriminator is skipped here rather than treated as malformed.
    if (parts[1] === "leg") continue;
    if (parts.length !== 3) {
      throw new Error(`malformed timing line: ${JSON.stringify(line)}`);
    }
    const [messageId, marker, atRaw] = parts;
    if (
      messageId === undefined ||
      marker === undefined ||
      atRaw === undefined
    ) {
      throw new Error(`malformed timing line: ${JSON.stringify(line)}`);
    }
    const at = Number.parseFloat(atRaw);
    if (!Number.isFinite(at)) {
      throw new Error(`non-numeric timestamp in line: ${JSON.stringify(line)}`);
    }
    if (marker === "dispatch-start") starts.set(messageId, at);
    else if (marker === "reply-produced") stops.set(messageId, at);
    else throw new Error(`unknown marker in line: ${JSON.stringify(line)}`);
  }
  const out = new Map<string, TimingPair>();
  for (const [messageId, dispatchStart] of starts) {
    const replyProduced = stops.get(messageId);
    if (replyProduced === undefined) continue;
    out.set(messageId, { dispatchStart, replyProduced });
  }
  return out;
}

/**
 * Wait until the deployment's mail address is routable on the hub, so the
 * first `fireMailTrigger` is not racing the deploy's address
 * registration. Bounded; throws with sidecar diagnostics on timeout.
 */
async function waitForFirstRoutable(
  env: DeployFlowEnv,
  address: string,
): Promise<void> {
  const start = Date.now();
  for (;;) {
    if (env.hub.router.getRoutableAddresses().includes(address)) return;
    if (Date.now() - start > 30_000) {
      throw new Error(
        `unified bench: deployment address ${address} never became routable\n${env.sidecarDiagnostics()}`,
      );
    }
    await new Promise((r) => setTimeout(r, 25));
  }
}

/**
 * Wait until the supervisor timing file holds the `reply-produced` mark
 * for `messageId` (paired with its `dispatch-start`). This is the per-message
 * completion signal the bench paces on -- it comes straight from the
 * supervisor (one process, both IPC ends visible) and does not depend on
 * the laggy hub-side workflow-run pack-push pipeline. Throws on timeout
 * with sidecar diagnostics so a wedged run surfaces loudly.
 */
async function waitForMessageReplyProduced(
  file: string,
  messageId: string,
  timeoutMs: number,
  diagnostics: () => string,
): Promise<void> {
  const start = Date.now();
  for (;;) {
    if (fs.existsSync(file)) {
      const pair = parseTimingFile(file).get(messageId);
      if (pair !== undefined) return;
    }
    if (Date.now() - start > timeoutMs) {
      throw new Error(
        `unified bench: timed out after ${String(timeoutMs)}ms waiting for reply-produced mark for messageId ${messageId}\n${diagnostics()}`,
      );
    }
    await new Promise((r) => setTimeout(r, 20));
  }
}

// --- main ------------------------------------------------------------------

function statsRow(label: string, s: Stats): string {
  return [
    label.padEnd(22),
    fmt(s.p50).padStart(10),
    fmt(s.p95).padStart(10),
    fmt(s.p99).padStart(10),
    fmt(s.mean).padStart(10),
    fmt(s.min).padStart(10),
    fmt(s.max).padStart(10),
  ].join("  ");
}

async function main(): Promise<void> {
  if (!harnessDbEnvAvailable()) {
    throw new Error(
      "latency-gate bench: no database env (.env + .env.migrate); the " +
        "code-sourced unified deploy requires a real Postgres schema",
    );
  }

  const opts = parseArgs(process.argv.slice(2));
  fs.mkdirSync(opts.outDir, { recursive: true });

  const loadBefore = os.loadavg();

  // Shared HTTP mock inference server (echo mode) for the BASELINE so the
  // provider is identical to the unified path's in-fixture mock. The
  // unified path starts its own mock inside the fixture; both are the
  // same `startMockInference` echo server, so inference is the same ~0
  // cost on both sides.
  const baselineInference: MockInference = startMockInference({
    echoUserMessage: true,
  });
  let baseline: number[];
  try {
    const port = baselineInference.server.port;
    if (port === undefined) {
      throw new Error("baseline mock inference server has no bound port");
    }
    baseline = await runBaseline({
      messages: opts.messages,
      inferenceURL: `http://localhost:${String(port)}`,
    });
  } finally {
    await baselineInference.server.stop(true);
  }

  // The unified deploy is BY SOURCE-REF, so it needs a real migrated schema:
  // the install/approve freeze and the anchor `workflow_run` insert write
  // through it. Seed the definition's tenant, the caller principal, and the
  // `workflow`-kind definition asset before the deploy runs.
  const h = await createTestDb();
  await h.db.insert(tenantTable).values({
    id: TENANT_ID,
    name: TENANT_ID,
    slug: tenantSlugFromId(TENANT_ID),
    domain: DEPLOYMENT_DOMAIN,
    parentId: null,
  });
  await seedPrincipal(h.db, {
    id: CALLER_PRINCIPAL_ID,
    tenantId: TENANT_ID,
    kind: "user",
  });
  await seedAsset(h.db, {
    id: DEFINITION_ASSET_ID,
    tenantId: TENANT_ID,
    kind: "workflow",
    name: "latency-gate-wf",
    creatorPrincipalId: CALLER_PRINCIPAL_ID,
  });

  const timingFile = path.join(opts.outDir, "supervisor-timing.log");
  if (fs.existsSync(timingFile)) fs.rmSync(timingFile);
  let unified: number[];
  try {
    unified = await runUnified({
      messages: opts.messages,
      timingFile,
      db: h.db,
    });
  } finally {
    await h.close();
  }

  const loadAfter = os.loadavg();

  const baselineStats = computeStats(baseline);
  const unifiedStats = computeStats(unified);
  const baselineTrend = computeTrend(baseline);
  const unifiedTrend = computeTrend(unified);
  const baselineWindows = computeWindows(baseline, WINDOW_FRACTION);
  const unifiedWindows = computeWindows(unified, WINDOW_FRACTION);
  const baselineTurns = computeTurnCheckpoints(baseline);
  const unifiedTurns = computeTurnCheckpoints(unified);

  const delta: Stats = {
    n: Math.min(baselineStats.n, unifiedStats.n),
    min: unifiedStats.min - baselineStats.min,
    p50: unifiedStats.p50 - baselineStats.p50,
    p95: unifiedStats.p95 - baselineStats.p95,
    p99: unifiedStats.p99 - baselineStats.p99,
    mean: unifiedStats.mean - baselineStats.mean,
    max: unifiedStats.max - baselineStats.max,
  };

  // Raw samples (one ms value per line) so the numbers are auditable.
  fs.writeFileSync(
    path.join(opts.outDir, "raw-baseline.csv"),
    "round_trip_ms\n" + baseline.map((v) => v.toFixed(6)).join("\n") + "\n",
  );
  fs.writeFileSync(
    path.join(opts.outDir, "raw-unified.csv"),
    "round_trip_ms\n" + unified.map((v) => v.toFixed(6)).join("\n") + "\n",
  );

  const results = {
    generatedAt: new Date().toISOString(),
    messagesPerPath: opts.messages,
    sampleNote:
      "first message discarded on each path; samples are the 2nd..Nth back-to-back turns of one step, each of which builds, restores, runs and closes the agent",
    inference: "HTTP mock (echo mode); inference cost fixed/~0 on both paths",
    machine: {
      platform: `${os.type()} ${os.release()} ${os.arch()}`,
      cpus: os.cpus().length,
      loadavgBefore: loadBefore,
      loadavgAfter: loadAfter,
    },
    units: "milliseconds",
    baseline: baselineStats,
    unified: unifiedStats,
    delta_unified_minus_baseline: delta,
    trend: {
      note: "OLS fit of per-turn round-trip vs message index over the measured window; each turn restores the whole conversation, so a positive slope is the cost of a longer conversation",
      baseline: baselineTrend,
      unified: unifiedTrend,
    },
    conversationLength: {
      note: `stats of the first and the last ${String(WINDOW_FRACTION * 100)}% of the samples: the per-turn cost of a short conversation against that of a long one`,
      baseline: baselineWindows,
      unified: unifiedWindows,
    },
    turns: {
      note: `per-event cost at measured turns ${TURN_CHECKPOINTS.join(", ")}: the sample and the median of the ${String(CHECKPOINT_RADIUS)} samples on each side`,
      baseline: baselineTurns,
      unified: unifiedTurns,
    },
  };
  fs.writeFileSync(
    path.join(opts.outDir, "results.json"),
    JSON.stringify(results, null, 2) + "\n",
  );

  const header = [
    "path".padEnd(22),
    "p50".padStart(10),
    "p95".padStart(10),
    "p99".padStart(10),
    "mean".padStart(10),
    "min".padStart(10),
    "max".padStart(10),
  ].join("  ");
  process.stdout.write(
    `\nPer-turn round-trip latency (ms); every turn builds, restores, runs and closes the agent\n`,
  );
  process.stdout.write(
    `messages/path=${String(opts.messages)} (first message discarded)\n`,
  );
  process.stdout.write(
    `loadavg before=${loadBefore.map((v) => v.toFixed(2)).join(",")} after=${loadAfter.map((v) => v.toFixed(2)).join(",")}\n\n`,
  );
  process.stdout.write(header + "\n");
  process.stdout.write(statsRow("baseline (in-process)", baselineStats) + "\n");
  process.stdout.write(statsRow("unified (child)", unifiedStats) + "\n");
  process.stdout.write(statsRow("DELTA (unified-base)", delta) + "\n\n");
  process.stdout.write(
    `conversation length (first vs last ${String(WINDOW_FRACTION * 100)}% of turns):\n`,
  );
  process.stdout.write(header + "\n");
  process.stdout.write(
    statsRow("baseline early", baselineWindows.early) + "\n",
  );
  process.stdout.write(statsRow("baseline late", baselineWindows.late) + "\n");
  process.stdout.write(statsRow("unified early", unifiedWindows.early) + "\n");
  process.stdout.write(statsRow("unified late", unifiedWindows.late) + "\n\n");
  process.stdout.write(`per-event cost at measured turns (sample / median):\n`);
  const turnRows: [string, TurnCheckpoint[]][] = [
    ["baseline", baselineTurns],
    ["unified", unifiedTurns],
  ];
  for (const [label, rows] of turnRows) {
    for (const row of rows) {
      process.stdout.write(
        `  ${label.padEnd(9)} turn ${String(row.turn).padStart(3)}  ${fmt(row.sample)} / ${fmt(row.median)}\n`,
      );
    }
  }
  process.stdout.write("\n");
  process.stdout.write(
    `growth (OLS slope, ms added per earlier turn in the conversation):\n` +
      `  baseline  first=${fmt(baselineTrend.firstSample)} last=${fmt(baselineTrend.lastSample)} slope=${fmt(baselineTrend.slopeMsPerMessage)}\n` +
      `  unified   first=${fmt(unifiedTrend.firstSample)} last=${fmt(unifiedTrend.lastSample)} slope=${fmt(unifiedTrend.slopeMsPerMessage)}\n\n`,
  );
  process.stdout.write(`results.json + raw CSVs written to ${opts.outDir}\n`);
}

if (import.meta.main) {
  await main();
  // Exit explicitly instead of letting the event loop drain. A source-ref
  // deploy makes the sidecar spawn a child that outlives the sidecar kill in
  // `env.teardown()`; the child keeps the sidecar's inherited stdout/stderr
  // pipe open, so the fixture's pipe-reader loops never see EOF and the loop
  // never drains. `main()` has already torn down the hub, sidecar, and
  // database, so this exit only bypasses that orphaned pipe handle. A failure
  // in `main()` rejects this top-level await, which exits non-zero with the
  // stack, so the error still surfaces.
  process.exit(0);
}
