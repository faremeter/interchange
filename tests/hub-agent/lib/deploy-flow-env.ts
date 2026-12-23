// Integration-test fixture for the hub-agent deploy-flow surface.
//
// Spins up a real hub WebSocket server, a mock inference HTTP server, and
// a real sidecar subprocess wired to the hub. The fixture owns the full
// lifecycle: tempdir allocation, hub initialization, mock-inference boot,
// sidecar process spawn, stderr drain, and teardown of every resource.
//
// Tests use the fixture as:
//
//   let env: DeployFlowEnv;
//
//   beforeAll(async () => {
//     env = await startDeployFlowEnv({ db: h.db });
//   });
//
//   afterAll(async () => {
//     await env.teardown();
//   });
//
// The fixture exposes the hub handle, the inference request capture, the
// sidecar process handle, and a `sidecarDiagnostics()` callback that
// surfaces sidecar stderr and hub pack receive failures. A wait helper
// given a `timeoutMs` renders it when that bound lapses; `teardown()` renders
// it when a wait is still in flight, which is what a wedged test leaves
// behind, and then stops that wait so it does not poll on into the env
// teardown is dismantling (see the in-flight wait registry below).
//
// Identity
// --------
// Each env carries its own `FixtureIdentity` (`env.identity`): the sidecar
// credentials, session id and allocation ids its hub and sidecars use.

import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import git from "isomorphic-git";
import { Hono } from "hono";
import { upgradeWebSocket, websocket } from "hono/bun";
import type { Subprocess } from "bun";

import { permitAllMailSend } from "@intx/hub-sessions/testing";
import {
  AgentDeployAckFrame,
  type PackRejectReason,
} from "@intx/types/sidecar";
import { deriveDeliveryKey } from "@intx/types/message-id";
import {
  assembleSignedContent,
  assembleMessage,
  createDetachedSignatureFromProvider,
  type MessageHeaders,
} from "@intx/mime";
import {
  committedReadsToSourceTree,
  createAgentRepoStore,
  createHubSessionLookups,
  createSessionService,
  createSidecarRouter,
  createWorkflowHistoryReceiveTracker,
  describeUnreceivedWorkflowHistory,
  createWorkflowDispatchRuntime,
  createWorkflowRunReader,
  dequeueToProcessing,
  enqueueInbox,
  installAndApproveWorkflowDefinition,
  DEFAULT_ASSET_REF,
  readWorkflowRunRefTips,
  type AgentRepoStore,
  type InstallAndApproveResult,
  type NewlyTerminalRun,
  type PackCommitResult,
  type RepoId,
  type SidecarCredentialIdentity,
  type SidecarLookups,
  type SessionService,
  type WorkflowRunEvent,
  type WorkflowDispatchRuntime,
  type WorkflowRunHubPrincipal,
  type WsHandle,
  DEFAULT_WORKFLOW_CONNECT_TIMEOUT_MS,
  persistWorkflowDeployment,
  type ApprovedWorkflowDefinition,
  type DeployWorkflowDefinitionResult,
  type PreparedWorkflowDeployer,
  WorkflowControlHistoryPendingError,
  WorkflowControlTimeoutError,
} from "@intx/hub-sessions";
import {
  adapterManifestDigest,
  base64Encode,
  deriveWorkflowRunId,
  hasCode,
  hexEncode,
} from "@intx/types";
import {
  DEFAULT_WORKFLOW_LIFECYCLE_POLICY,
  type CredentialCipher,
} from "@intx/types";
import type { WorkflowDefinitionSource } from "@intx/types/workflow-sources";
import type { WireGrantRule } from "@intx/types/grant-wire";
import {
  createEd25519Crypto,
  createNoopCredentialCipher,
  generateKeyPair,
} from "@intx/crypto";
import { buildInertProjectionStepSources } from "@intx/workflow-deploy";
import { decodeToolName } from "@intx/inference";
import type {
  HarnessConfig,
  InferenceSource,
} from "@intx/types/inference-config";
import type { MessageAttachment } from "@intx/types/mail-transport";
import type { WorkflowDefinitionAssetSource } from "@intx/types/workflow-sources";
import type { ApprovalSet } from "@intx/workflow-deploy";
import type { WorkflowDefinition } from "@intx/workflow";
import { classifyTerminalEvent } from "@intx/workflow/state-machine";
import {
  createPrincipalKeyStore,
  createSidecarAllocationStore,
  createWorkflowRunLaunchSpecStore,
  resolveFrameSenderKey,
  resolveSenderKey,
  resolveSenderPrincipal,
  type DBExecutor,
  type PrincipalKeyStore,
} from "@intx/db";
import {
  credential,
  principal,
  provider,
  sidecar as sidecarTable,
  sidecarAllocation,
  workflowRun,
  isLiveWorkflowRunStatus,
} from "@intx/db/schema";
import { eq } from "drizzle-orm";
import { stopServerBounded } from "@intx/test-harness/bun-server";
import type { TestDb } from "@intx/test-harness/db-harness";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";
import { formatRunAddress } from "@intx/types/agent-address";

import { bundleWorkflowEntry } from "./bundle-workflow-entry";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";
import { createWorkflowRunLocalRepoStore } from "@intx/hub-sessions/substrate";

/** What a sidecar presents to the hub, plus the key it seals data with. */
export type SidecarCredentials = {
  sidecarId: string;
  token: string;
  credentialKey: string;
};

/**
 * The ids and credentials one deploy-flow env uses. The env's hub accepts
 * only these two sidecar credentials. A restart of a role presents that
 * role's credentials again, `credentialKey` included, so the replacement can
 * open what the crashed process sealed in its data dir.
 */
export type FixtureIdentity = {
  readonly primary: Readonly<SidecarCredentials>;
  readonly second: Readonly<SidecarCredentials>;
  readonly sessionId: string;
  readonly tenantId: string;
  /**
   * The allocation the primary sidecar is bound to, at the generation the
   * env fences.
   */
  readonly primaryAllocationTarget: AllocationTargetIds;
  readonly secondAllocationTarget: AllocationTargetIds;
};

type AllocationTargetIds = {
  readonly allocationId: string;
  readonly generation: number;
};

function randomHex(bytes: number): string {
  return Array.from(crypto.getRandomValues(new Uint8Array(bytes)), (byte) =>
    byte.toString(16).padStart(2, "0"),
  ).join("");
}

/**
 * A fresh identity of random values, which another call repeats only by
 * chance (64 random bits on every id, 128 on every token). A sidecar holding
 * one env's credentials is therefore refused by another env's hub, in this
 * worker, another worker, or another checkout running the suites.
 */
export function createFixtureIdentity(): FixtureIdentity {
  const suffix = randomHex(8);
  // The sidecar parses its credential key as 32 bytes of hex.
  const credentials = (ordinal: number): SidecarCredentials => ({
    sidecarId: `sc-integration-${String(ordinal)}-${suffix}`,
    token: randomHex(16),
    credentialKey: randomHex(32),
  });
  return {
    primary: credentials(1),
    second: credentials(2),
    sessionId: `ses_integration-${suffix}`,
    tenantId: `tenant-integration-${suffix}`,
    primaryAllocationTarget: {
      allocationId: `allocation-integration-1-${suffix}`,
      generation: 1,
    },
    secondAllocationTarget: {
      allocationId: `allocation-integration-2-${suffix}`,
      generation: 1,
    },
  };
}

// The production hub-link reconnect backoff (see `DEFAULT_RECONNECT_DELAY_MS`
// in `@intx/hub-agent`'s hub-link). The fixture's default sidecar env replaces
// it with a short test delay (see `startSidecarSubprocess`), so a test whose
// recovery must run through the real delayed-reconnect cycle rather than the
// shortened one pins it back via
// `sidecarEnv: { SIDECAR_RECONNECT_DELAY_MS: PRODUCTION_RECONNECT_DELAY_MS }`.
export const PRODUCTION_RECONNECT_DELAY_MS = "3000";

// The fixture's default reconnect backoff for spawned sidecars: short enough
// that the reconnect-survival suite does not burn 3s of wall clock per dropped
// link, long enough that a drop still lands as a genuine disconnect before the
// reconnect cycle starts. Tests that pin the production delay override it via
// `sidecarEnv` (see `PRODUCTION_RECONNECT_DELAY_MS`).
const TEST_RECONNECT_DELAY_MS = "250";

const SIDECAR_ENTRY = path.resolve(import.meta.dir, "sidecar-entry.ts");

// Grace period for each stage of the teardown's sidecar reap (SIGTERM, then
// SIGKILL). Bounds the wait so a sidecar that is slow to reap under contention
// cannot wedge the afterAll hook.
const SIDECAR_REAP_GRACE_MS = 10_000;
// Grace period for the sidecar's *descendants* after the reap SIGKILLs them
// during `terminateSidecarSubprocess`. SIGKILL cannot be caught or ignored, so
// a descendant still alive this long after is stuck in an uninterruptible
// kernel state; failing loudly surfaces it instead of leaking a ~300MB
// process (the full @intx module graph) into the next test file.
const CHILD_REAP_GRACE_MS = 2_000;

// ---- In-flight harness waits ----
//
// Every wait helper below, and every `retrying` block, registers on entry and
// deregisters in a `finally`. `startDeployFlowEnv`'s `teardown()` dumps the
// sidecar output when anything is still registered, then stops what it found.
//
// An outstanding wait at teardown IS a wedge, not a proxy for one. When the
// runner's per-test budget lapses, bun abandons the test body's promise, but
// nothing aborts the poll loop the body was suspended in: the loop keeps
// polling and never reaches its `finally`. Every other way out of a helper --
// returning, throwing, a guarded `timeoutMs` expiring -- runs the `finally`,
// so a clean finish leaves the registry empty.
//
// That abandoned loop is the reason teardown stops what it reports. Left
// running, it polls on into an env whose deployments, sidecar, servers and
// tempdirs teardown has already dismantled, and the fault it eventually hits
// is a fault of the dismantling, not of the test: a read through
// `requireDeployment` after `deployments.clear()` reports that a test forgot
// to register its deployment. Bun charges that rejection to whichever test is
// running when it settles, so the report names an innocent test or no test at
// all. `stopOutstandingWaits` ends the loop at its next iteration instead,
// with an error that says what actually happened.
//
// The registry is module-scoped because `waitFor` takes no env, so an
// abandoned record outlives the file that made it (`--no-isolate` keeps one
// module registry per worker across that worker's files). `currentWaitMark`
// fences that off: an env reports and stops only registrations at or after
// its creation.

type InFlightWait = { seq: number; label: string; envTornDown: boolean };

let nextWaitSeq = 0;
const inFlightWaits = new Set<InFlightWait>();

/**
 * A marker for "every wait registered from here on". Pass it to
 * `renderOutstandingWaitReport` to report only those, or to
 * `stopOutstandingWaits` to report and stop them.
 */
export function currentWaitMark(): number {
  return nextWaitSeq;
}

function registerWait(label: string): InFlightWait {
  const record = { seq: nextWaitSeq, label, envTornDown: false };
  nextWaitSeq += 1;
  inFlightWaits.add(record);
  return record;
}

function deregisterWait(record: InFlightWait): void {
  inFlightWaits.delete(record);
}

/**
 * Throw when the env a wait belongs to was torn down while the wait was still
 * in flight. Every poll loop below calls this at the top of each iteration,
 * ahead of the read or predicate that iteration would perform, so a stopped
 * loop neither reads dismantled fixture state nor returns a result the
 * dismantling produced -- a quiescence wait, for one, goes quiet precisely
 * because teardown killed the sidecar.
 */
function throwIfEnvTornDown(record: InFlightWait): void {
  if (!record.envTornDown) return;
  throw new Error(
    `deploy-flow env: torn down while ${record.label} was still in flight; ` +
      `the wait was stopped instead of polling on against a dismantled env`,
  );
}

// Cap on the predicate source a `waitFor` label carries. Long enough to tell
// one predicate in a test file from another, short enough that a handful of
// outstanding labels stay readable above the sidecar output they precede.
const PREDICATE_LABEL_MAX_CHARS = 140;

/**
 * Render a `waitFor` predicate for its label. `waitFor` receives a closure and
 * no other distinguishing argument, so the source text is the only thing that
 * tells one of a file's several bare `waitFor` calls from the next.
 */
function describePredicate(
  predicate: () => boolean | Promise<boolean>,
): string {
  const source = String(predicate).replace(/\s+/gu, " ").trim();
  return source.length > PREDICATE_LABEL_MAX_CHARS
    ? `${source.slice(0, PREDICATE_LABEL_MAX_CHARS)}...`
    : source;
}

/**
 * The harness waits registered at or after `mark` that have not deregistered,
 * rendered one per line, or `null` when there are none.
 */
export function renderOutstandingWaitReport(mark: number): string | null {
  const outstanding = [...inFlightWaits].filter((wait) => wait.seq >= mark);
  if (outstanding.length === 0) return null;
  const lines = outstanding.map((wait) => `  ${wait.label}`).join("\n");
  return (
    `deploy-flow env torn down with ${String(outstanding.length)} harness ` +
    `wait(s) still in flight:\n${lines}`
  );
}

/**
 * Stop every harness wait registered at or after `mark`: each one's poll loop
 * throws at its next iteration rather than polling on into an env teardown is
 * dismantling. Returns the report `renderOutstandingWaitReport` renders for
 * the same mark, taken before the waits were stopped, so the caller reports
 * the wedge it is about to end. Reporting and stopping are one call because
 * the report is the only record of what was stopped.
 *
 * A wait that returned or threw deregistered on its way out, so it is not in
 * the registry and nothing here can reach it. What is still registered when
 * an env tears down was abandoned rather than awaited, which is why stopping
 * it cannot disturb a test that passed.
 */
export function stopOutstandingWaits(mark: number): string | null {
  const report = renderOutstandingWaitReport(mark);
  for (const wait of inFlightWaits) {
    if (wait.seq >= mark) wait.envTornDown = true;
  }
  return report;
}

/**
 * Run `fn` registered under `label`, so a wedge inside it reaches the teardown
 * report the way a wedge inside `waitFor` does. For the retry loops `waitFor`
 * cannot express: one that performs an action each iteration (inject a signal,
 * then read) rather than reading a predicate, and one whose exit is an elapsed
 * window rather than a state.
 *
 * Callers reach it as `env.retrying`. It is exported so an env assembled by
 * hand wires this registration rather than a stub that registers nothing.
 *
 * `fn` is opaque to the registry, so teardown cannot reach inside it on its
 * own. Two things let it in. A loop `fn` runs through one of the helpers here
 * is stopped through that helper. A loop that polls on its own gets
 * `checkTornDown`, the same check `waitFor` runs at the top of each of its
 * iterations, bound to this registration: calling it first thing in the loop
 * body throws there instead of performing that pass's read against an env
 * teardown is dismantling.
 *
 * A loop that does neither is not interrupted, and the guarantee that remains
 * is on the way out: `fn` completing after the env was torn down throws
 * instead of returning a value read out of a dismantled env.
 */
export async function retrying<T>(
  label: string,
  fn: (checkTornDown: () => void) => Promise<T>,
): Promise<T> {
  const registration = registerWait(`retrying(${label})`);
  const checkTornDown = (): void => {
    throwIfEnvTornDown(registration);
  };
  try {
    const result = await fn(checkTornDown);
    checkTornDown();
    return result;
  } finally {
    deregisterWait(registration);
  }
}

/**
 * Poll `predicate` until it is true. Carries no deadline unless the caller
 * supplies `timeoutMs`, so a slow machine makes the wait slower and never
 * makes it fail; a hang is failed by the lane budget in the `Makefile` target.
 *
 * Pass `timeoutMs` only where expiry is the behavior under test -- a wait that
 * must prove an address never becomes routable needs the bound, because the
 * expiry is its pass condition.
 */
export async function waitFor(
  predicate: () => boolean | Promise<boolean>,
  opts: { timeoutMs?: number; diagnostics?: () => string } = {},
): Promise<void> {
  const { timeoutMs, diagnostics } = opts;
  const registration = registerWait(`waitFor(${describePredicate(predicate)})`);
  try {
    const start = Date.now();
    for (;;) {
      throwIfEnvTornDown(registration);
      if (await predicate()) return;
      if (timeoutMs !== undefined && Date.now() - start > timeoutMs) {
        const diag = diagnostics?.();
        const ctx = diag ? `\n${diag}` : "";
        throw new Error(`waitFor timed out after ${timeoutMs}ms${ctx}`);
      }
      await new Promise((r) => setTimeout(r, 50));
    }
  } finally {
    deregisterWait(registration);
  }
}

export type InferenceTool = {
  name: string;
  description?: string;
  input_schema?: Record<string, unknown>;
};

export type InferenceMessageBlock = {
  type?: string;
  text?: string;
  // Present on assistant `tool_use` blocks (the id the model minted) and on
  // user `tool_result` blocks (`tool_use_id`, the id being answered). The mock
  // reads these to detect whether a request already carries the tool's result.
  id?: string;
  tool_use_id?: string;
  // A `tool_result` block's payload. The Anthropic adapter serializes it as an
  // array of `{ type: "text", text }` blocks; the mock flattens their text so a
  // test can assert the resumed reply reflects the real tool output.
  content?: string | InferenceMessageBlock[];
};

export type InferenceMessage = {
  role?: string;
  content?: string | InferenceMessageBlock[];
};

export type InferenceRequest = {
  tools?: InferenceTool[];
  messages?: InferenceMessage[];
};

export type MockInference = {
  server: ReturnType<typeof Bun.serve>;
  requests: InferenceRequest[];
};

/**
 * Opt-in tool-call behavior for the mock inference server. When set, the
 * FIRST request whose `tools` array contains a tool named `toolName`
 * yields a `tool_use` turn (stop_reason `tool_use`) calling that tool
 * with `input`; every later request (the one carrying the tool_result)
 * yields the ordinary `I see these tools: ...` text turn. This drives a
 * real tool execution + tool_result round-trip through the spawned
 * child so a test can assert the tool ran in-child (e.g. by its
 * filesystem side effect).
 */
export type MockToolCall = {
  toolName: string;
  input: Record<string, unknown>;
};

/**
 * One scripted assistant turn for the mock inference server: either a plain
 * text reply or a single tool call with a fixed input. See `scriptedTurns`.
 */
export type ScriptedTurn =
  | { text: string }
  | { toolUse: { name: string; input: Record<string, unknown> } };

export type StartMockInferenceOpts = {
  toolCall?: MockToolCall;
  /**
   * When true, `toolCall` is emitted on the FIRST turn of EVERY run (any
   * request whose history carries no tool_result yet) rather than only once
   * across the mock's lifetime. A run that drives the same tool then completes
   * with a text turn once its result lands. Lets a single env exercise the
   * tool across several runs (e.g. re-running a credential tool before and
   * after a rotation) without the default one-shot latch swallowing the
   * later runs.
   */
  toolCallEachRun?: boolean;
  /**
   * When true, the assistant reply echoes the last user message's text
   * as `echo:<text>` instead of the tool-names text turn. This lets a
   * test assert the agent's `agent.send` actually received the inbound
   * mail body (the body reaches inference as the user turn, so the echo
   * reflects it). Mutually exclusive in spirit with `toolCall`, which
   * drives a different reply shape.
   */
  echoUserMessage?: boolean;
  /**
   * Persistent tool-call behavior for the approval capstone. Unlike
   * `toolCall`, which emits its `tool_use` once and then falls back to a
   * text turn, this re-issues the `tool_use` on EVERY request whose history
   * does not yet carry a `tool_result` answering the named tool, and only
   * replies once it sees that result -- the reply being `${resultPrefix}<the
   * tool_result content>` so a test can assert the resumed reply reflects the
   * real tool output.
   *
   * This distinguishes the fixed re-dispatch rail from the old broken one. On
   * the broken rail the approval decision arrives as a bare user turn (no
   * tool_result) and re-inference re-issues the call -> re-suspends on the ask
   * grant -> loops forever. On the fixed rail the approved call is
   * re-dispatched and RUNS, appending a real tool_result, so the next
   * inference sees it and the mock replies -> the run completes.
   */
  approvalToolCall?: {
    toolName: string;
    input: Record<string, unknown>;
    resultPrefix: string;
  };
  /**
   * A fixed, ordered script of assistant turns, dispatched by how many tool
   * results the request's history already carries: the Nth turn is returned
   * once N tool results are present (turn 0 on the first inference, turn 1
   * after the first tool ran, and so on). This drives a deterministic
   * multi-tool agent conversation -- e.g. `mail_send` a reply, `mail_wait` for
   * the next inbound, `mail_send` the next reply -- through the spawned child.
   * Every turn's tool input is static, so the caller scripts only inputs it
   * knows up front (the message-ids it fired). Once the script is exhausted,
   * the mock falls back to the ordinary tool-names text turn.
   *
   * Mutually exclusive with `toolCall`/`approvalToolCall`; when set it takes
   * precedence over the other reply shapes.
   */
  scriptedTurns?: ScriptedTurn[];
};

/**
 * Recover the last user message's plain text from an Anthropic-style
 * request body. The agent sends the inbound conversation content as a
 * user turn whose `content` is either a bare string or an array of
 * `{ type: "text", text }` blocks; both shapes are flattened here.
 */
function lastUserText(req: InferenceRequest): string {
  const messages = req.messages ?? [];
  for (let i = messages.length - 1; i >= 0; i -= 1) {
    const message = messages[i];
    if (message === undefined || message.role !== "user") continue;
    const content = message.content;
    if (typeof content === "string") return content;
    if (Array.isArray(content)) {
      return content
        .filter((block) => block.type === "text" && block.text !== undefined)
        .map((block) => block.text ?? "")
        .join("");
    }
  }
  return "";
}

/**
 * Find the text of the first `tool_result` block in the request's history, or
 * `null` if none is present. The Anthropic adapter serializes a tool result as
 * a user-turn content block `{ type: "tool_result", tool_use_id, content: [{
 * type: "text", text }] }`; the mock flattens that inner text and uses the
 * block's presence to decide it has already seen the tool run and may now reply.
 */
function firstToolResultText(req: InferenceRequest): string | null {
  for (const message of req.messages ?? []) {
    const content = message.content;
    if (!Array.isArray(content)) continue;
    for (const block of content) {
      if (block.type !== "tool_result") continue;
      const inner = block.content;
      if (typeof inner === "string") return inner;
      if (Array.isArray(inner)) {
        return inner
          .filter((b) => b.type === "text" && b.text !== undefined)
          .map((b) => b.text ?? "")
          .join("");
      }
      return "";
    }
  }
  return null;
}

/**
 * Count the `tool_result` blocks across a request's message history. The mock
 * uses this to index its scripted turns: each completed tool call appends
 * exactly one `tool_result`, so the count is the number of scripted turns
 * already consumed.
 */
function countToolResults(req: InferenceRequest): number {
  let count = 0;
  for (const message of req.messages ?? []) {
    const content = message.content;
    if (!Array.isArray(content)) continue;
    for (const block of content) {
      if (block.type === "tool_result") count += 1;
    }
  }
  return count;
}

// Mock inference server
//
// Returns a canned Anthropic-style SSE assistant response that includes the
// tool names it was given in the request. This lets tests assert that the
// harness passed the step's tools through to inference.
//
// With `opts.toolCall`, the first request that exposes the named tool
// instead returns a `tool_use` turn so the agent executes the tool and
// loops back with a tool_result, on which the server returns the text
// turn. This is how the Phase 2 posix-tool test drives a real tool run
// inside the spawned child.
export function startMockInference(
  opts: StartMockInferenceOpts = {},
): MockInference {
  const requests: InferenceRequest[] = [];
  let toolCallEmitted = false;

  const textTurn = (toolNames: string[]): string[] =>
    textTurnText(`I see these tools: ${toolNames.join(", ")}`);

  const textTurnText = (text: string): string[] => {
    return [
      sse("message_start", {
        type: "message_start",
        message: {
          id: "msg_mock",
          type: "message",
          role: "assistant",
          content: [],
          model: "mock-model",
          stop_reason: null,
          usage: { input_tokens: 10, output_tokens: 0 },
        },
      }),
      sse("content_block_start", {
        type: "content_block_start",
        index: 0,
        content_block: { type: "text", text: "" },
      }),
      sse("content_block_delta", {
        type: "content_block_delta",
        index: 0,
        delta: { type: "text_delta", text },
      }),
      sse("content_block_stop", { type: "content_block_stop", index: 0 }),
      sse("message_delta", {
        type: "message_delta",
        delta: { stop_reason: "end_turn" },
        usage: { output_tokens: 20 },
      }),
      sse("message_stop", { type: "message_stop" }),
    ];
  };

  const toolUseTurn = (
    call: MockToolCall,
    toolUseId = "toolu_mock_1",
  ): string[] => [
    sse("message_start", {
      type: "message_start",
      message: {
        id: "msg_mock_tooluse",
        type: "message",
        role: "assistant",
        content: [],
        model: "mock-model",
        stop_reason: null,
        usage: { input_tokens: 10, output_tokens: 0 },
      },
    }),
    sse("content_block_start", {
      type: "content_block_start",
      index: 0,
      content_block: {
        type: "tool_use",
        id: toolUseId,
        name: call.toolName,
        input: {},
      },
    }),
    sse("content_block_delta", {
      type: "content_block_delta",
      index: 0,
      delta: {
        type: "input_json_delta",
        partial_json: JSON.stringify(call.input),
      },
    }),
    sse("content_block_stop", { type: "content_block_stop", index: 0 }),
    sse("message_delta", {
      type: "message_delta",
      delta: { stop_reason: "tool_use" },
      usage: { output_tokens: 20 },
    }),
    sse("message_stop", { type: "message_stop" }),
  ];

  const server = Bun.serve({
    port: 0,
    async fetch(req) {
      // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- this is a test mock server that only receives requests from the sidecar under test; the shape is known
      const body = (await req.json()) as InferenceRequest;
      // The adapter encodes tool names for the provider wire charset. Decode
      // them back to the qualified names the rest of the mock — and the tests
      // asserting on `requests` — reason about, so this double stays in terms
      // of the logical tool identity rather than the on-wire form.
      for (const tool of body.tools ?? []) {
        tool.name = decodeToolName(tool.name);
      }
      requests.push(body);

      const toolNames = (body.tools ?? []).map((t) => t.name);
      const wantsToolCall =
        opts.toolCall !== undefined &&
        toolNames.includes(opts.toolCall.toolName) &&
        // Default: emit once across the mock's lifetime. `toolCallEachRun`:
        // emit on any request whose history has no tool_result yet, so each
        // fresh run drives the tool and then completes once its result lands.
        (opts.toolCallEachRun === true
          ? firstToolResultText(body) === null
          : !toolCallEmitted);

      let events: string[];
      const approval = opts.approvalToolCall;
      if (opts.scriptedTurns !== undefined) {
        // Dispatch the scripted turn by how many tool results the history
        // already carries. Each tool_use gets a distinct id so the child's
        // reactor correlates each result to its own call across turns.
        const step = countToolResults(body);
        const turn = opts.scriptedTurns[step];
        if (turn === undefined) {
          events = textTurn(toolNames);
        } else if ("text" in turn) {
          events = textTurnText(turn.text);
        } else {
          events = toolUseTurn(
            { toolName: turn.toolUse.name, input: turn.toolUse.input },
            `toolu_mock_${String(step)}`,
          );
        }
      } else if (
        approval !== undefined &&
        toolNames.includes(approval.toolName)
      ) {
        // Re-issue the call until the history carries its result; then reply
        // with the result content. Persistent (no latch): under the broken
        // resume rail no result ever arrives and this loops (the test times
        // out); under the fixed re-dispatch rail the approved call runs, its
        // result lands in history, and this reply completes the run.
        const result = firstToolResultText(body);
        events =
          result === null
            ? toolUseTurn({
                toolName: approval.toolName,
                input: approval.input,
              })
            : textTurnText(`${approval.resultPrefix}${result}`);
      } else if (wantsToolCall && opts.toolCall !== undefined) {
        toolCallEmitted = true;
        events = toolUseTurn(opts.toolCall);
      } else if (opts.echoUserMessage === true) {
        events = textTurnText(`echo:${lastUserText(body)}`);
      } else {
        events = textTurn(toolNames);
      }

      const stream = new ReadableStream({
        start(controller) {
          for (const event of events) {
            controller.enqueue(new TextEncoder().encode(event));
          }
          controller.close();
        },
      });

      return new Response(stream, {
        headers: { "content-type": "text/event-stream" },
      });
    },
  });

  return { server, requests };
}

function sse(event: string, data: unknown): string {
  return `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
}

/**
 * Prepare and commit a workflow-run pack in one call, for a test that
 * only needs the pack applied. Returns the runs the pack drove terminal.
 * The pack names the ref's current tip as its old tip, as a sender that
 * saw that tip does. So a ref already at the pack tip passes with old and
 * new tips equal and drives no run, and a ref that moves before the
 * commit fails it with `IncorrectOldValueError`.
 *
 * Duplicated in packages/hub-sessions/src/agent-repo.test-helpers.ts:
 * the composite tsconfig boundary between packages/hub-sessions and
 * tests/ stops either tree from importing the other's test helpers.
 * Change both.
 */
export async function applyWorkflowRunPack(
  store: Pick<AgentRepoStore, "prepareWorkflowRunPack" | "repoStore">,
  repoId: RepoId,
  pack: Uint8Array,
  ref: string,
  commitSha: string,
): Promise<NewlyTerminalRun[]> {
  const result = await commitWorkflowRunPack(
    store,
    repoId,
    pack,
    ref,
    commitSha,
    await store.repoStore.resolveRef({ kind: "hub" }, repoId, ref),
  );
  return result.newlyTerminalRuns;
}

async function commitWorkflowRunPack(
  store: Pick<AgentRepoStore, "prepareWorkflowRunPack">,
  repoId: RepoId,
  pack: Uint8Array,
  ref: string,
  commitSha: string,
  oldSha: string | null,
): Promise<PackCommitResult> {
  const prepared = await store.prepareWorkflowRunPack(
    repoId,
    pack,
    ref,
    commitSha,
    oldSha,
  );
  return prepared.commit();
}

function unreceivedHistoryError(unreceived: readonly string[]): Error {
  return new Error(
    `deploy-flow env: the Hub does not hold the history its sidecars committed:\n${unreceived.join("\n")}`,
  );
}

// How long teardown waits, for all deployments together, for the Hub's tips
// to meet the sidecars'.
const HISTORY_SETTLE_MS = 10_000;

// How long one terminal stop waits for the sidecar's answer before the
// history close sends it again.
const HISTORY_CLOSE_CONTROL_MS = 10_000;

// The refusals a sender settles by adopting the Hub's tip.
const OLD_TIP_REFUSALS: ReadonlySet<string> = new Set([
  "incorrect_old_value",
  "reference_already_exists",
  "reference_does_not_exist",
]);

export type HubEnv = {
  server: ReturnType<typeof Bun.serve>;
  router: ReturnType<typeof createSidecarRouter>;
  /**
   * The receives the Hub's pack ingestion has in flight. A lifecycle service
   * a test builds shares it, as production's does, so recovery never claims
   * a projection a receive can still move.
   */
  historyReceives: ReturnType<typeof createWorkflowHistoryReceiveTracker>;
  probeRouter: {
    sendProbe(
      args: Parameters<
        ReturnType<typeof createSidecarRouter>["sendProbeToAllocation"]
      >[1],
    ): ReturnType<
      ReturnType<typeof createSidecarRouter>["sendProbeToAllocation"]
    >;
  };
  /**
   * Bind a deployment to its own allocation on a sidecar, as production
   * places each deployment on its own allocation, and settle once the
   * sidecar holds the binding. A later call for the same deployment returns
   * the binding it already has, on whichever sidecar holds it.
   */
  prepareAllocationIdentity(
    anchorRunId: string,
    address: string,
    sidecarId?: string,
  ): Promise<{ allocationId: string; generation: number }>;
  /** The sidecar an allocation from `prepareAllocationIdentity` lives on. */
  allocationSidecar(allocationId: string): string;
  sessionService: SessionService;
  agentRepoStore: AgentRepoStore;
  agentEvents: { addr: string; sid: string; event: unknown }[];
  deployAcks: Map<string, string>;
  workflowRunPackReceiveFailures: { agentAddress: string; error: string }[];
  /**
   * Every token a sidecar presented on its handshake and the hub refused. A
   * refused sidecar redials, so a set keeps one entry per token. A sidecar
   * from another env can also dial this hub's port, so a reader checks for a
   * specific token rather than for any refusal.
   */
  refusedSidecarTokens: Set<string>;
  /**
   * Every delivered `mail.outbound` frame the sidecar forwarded to the hub
   * for persistence, keyed by the signing sender. A frame reaches here only
   * after the sidecar signed and delivered the send, so its presence proves
   * the sender's identity was registered on the host transport.
   *
   * `raw` is the full signed outbound MIME the sidecar delivered on the wire
   * (the `persistMail` lookup's own `raw` argument, which the wire layer
   * base64-decodes from the `mail.outbound` frame before calling the lookup).
   * Retaining it lets a test read the delivered message's actual headers --
   * `In-Reply-To`, `Message-ID`, `To`, `Cc`, `References` -- via
   * `parseHeaderSection`, the only faithful way to observe an outbound reply's
   * threading on the wire (the hub mints no durable mail row here).
   */
  outboundMail: {
    senderAddress: string;
    recipients: string[];
    raw: Uint8Array;
  }[];
  /**
   * Relayed mail the hub routed to no local address, in arrival order. It
   * holds only the recipients the relay's send check allowed. The hub checks
   * the sidecar's audit copy in `outboundMail` apart from this relay.
   */
  undeliveredMail: { rawMessage: string; recipients: string[] }[];
  hubDataDir: string;
  /**
   * Every server-side `WsHandle` currently open against this hub. Added on
   * `onOpen`, removed on `onClose`. The sidecar holds exactly one hub link
   * at a time, so this set carries a single handle in steady state; the
   * reconnect helpers force-close every handle in it to sever the link.
   */
  liveHandles: Set<WsHandle>;
  /**
   * Monotonic count of workflow-run packs the hub has accepted from the
   * sidecar, held in a mutable box so the router callback that bumps it and
   * the settle helper that reads it share one reference. Bumped on every
   * successful `receiveWorkflowRunPack`. The settle helper watches this
   * count for a quiet window so it drops the hub link only once no
   * workflow-run pack push is mid-flight.
   */
  workflowRunPackReceipts: { count: number };
  /**
   * Opt-in, arm-once mid-pack interrupt for the workflow-run push. Off by
   * default (`armed: false`), so ordinary tests are unaffected. When a test
   * sets `armed = true`, the FIRST `refs/heads/main` workflow-run pack the
   * hub receives is applied DURABLY (the commit lands on the hub), then
   * every live hub link is dropped BEFORE the ack is returned, and `armed`
   * flips back to `false`. `handleClose` then rejects the sidecar's pending
   * pack transfer, so the sidecar's push rejects and latches "Connection
   * lost" -- the deterministic interrupted-pack failure mode, provoked
   * without a bespoke hub. The recorded fields let a test observe that the
   * interrupt fired and on which ref/commit.
   */
  interrupt: {
    armed: boolean;
    interruptedRef: string | null;
    interruptedCommitSha: string | null;
  };
  /**
   * Opt-in rejection of every workflow-run pack. Off by default
   * (`reason: null`). While a test sets `reason`, the hub rejects each pack
   * with it before applying anything, so no receipt is counted, and records
   * the rejected push in `rejected`. Setting `reason` back to `null` makes
   * later packs flow again.
   */
  rejectPushes: {
    reason: PackRejectReason | null;
    rejected: { ref: string; commitSha: string; reason: PackRejectReason }[];
  };
};

// Hub WebSocket server (in-process) wired against a real AgentRepoStore
// and SessionService. It wires no tool-package registry surface; the DB stub
// below explains why.
export async function startHub(
  registerTempDir: (dir: string) => void,
  identity: FixtureIdentity,
  db: TestDb["db"],
  opts: {
    registerSignalCorrelation?: SidecarLookups["registerSignalCorrelation"];
    materializeMailTriggeredRunGrants?: SidecarLookups["materializeMailTriggeredRunGrants"];
    loadRunCredentials?: SidecarLookups["loadRunCredentials"];
    loadRunGrants?: SidecarLookups["loadRunGrants"];
    authorizeMailSend?: SidecarLookups["authorizeMailSend"];
    senderKeyResolution?: {
      db: DBExecutor;
      principalKeyStore: PrincipalKeyStore;
    };
  } = {},
): Promise<HubEnv> {
  const agentEvents: HubEnv["agentEvents"] = [];
  const deployAcks = new Map<string, string>();
  const workflowRunPackReceiveFailures: HubEnv["workflowRunPackReceiveFailures"] =
    [];
  const outboundMail: HubEnv["outboundMail"] = [];
  const refusedSidecarTokens: HubEnv["refusedSidecarTokens"] = new Set();
  // Every live server-side WsHandle, so the reconnect helpers can force-close
  // the sidecar's hub link. Populated by the upgrade callback's onOpen/onClose.
  const liveHandles = new Set<WsHandle>();
  // Mutable box: the router callback below bumps `.count`; the settle helper
  // reads it. A bare number field on the returned env would not reflect the
  // bumps, so the count lives behind a stable object reference.
  const workflowRunPackReceipts = { count: 0 };

  // Held in a local so the sender-key lookup closures below narrow away the
  // `undefined` case once and capture the concrete resolution channel.
  const senderKeyResolution = opts.senderKeyResolution;

  // Arm-once mid-pack interrupt state, off by default. A test flips
  // `armed = true` to make the FIRST refs/heads/main workflow-run pack drop
  // every live link before its ack. Shared by reference between the
  // `receiveWorkflowRunPack` lookup below and the returned env so the test
  // can arm it and observe that it fired.
  const interrupt: HubEnv["interrupt"] = {
    armed: false,
    interruptedRef: null,
    interruptedCommitSha: null,
  };
  // Off by default; shared by reference with the returned env so a test can
  // arm it and read what the hub rejected.
  const rejectPushes: HubEnv["rejectPushes"] = { reason: null, rejected: [] };

  function dropAllHandles(): void {
    for (const handle of [...liveHandles]) {
      handle.close();
    }
  }

  const hubDataDir = await fs.promises.mkdtemp(
    path.join(os.tmpdir(), "hub-data-"),
  );
  registerTempDir(hubDataDir);

  const hubSigningKey = await generateKeyPair();
  const agentRepoStore = createAgentRepoStore({
    runtime: createNodeStorageRuntime(),
    dataDir: hubDataDir,
    signingKey: hubSigningKey,
  });
  // The production Hub's receive and history close, over this env's DB.
  const historyReceives = createWorkflowHistoryReceiveTracker();
  const hubLookups = createHubSessionLookups({
    db,
    agentRepoStore,
    historyReceives,
  });

  const primaryIdentity: SidecarCredentialIdentity = {
    kind: "allocated",
    sidecarId: identity.primary.sidecarId,
    allocationId: identity.primaryAllocationTarget.allocationId,
    tenantId: identity.tenantId,
    anchorRunId: "run-integration-1",
    workflowRunAddress: "workflow-integration-1@example.test",
    generation: identity.primaryAllocationTarget.generation,
  };
  const secondaryIdentity: SidecarCredentialIdentity = {
    kind: "allocated",
    sidecarId: identity.second.sidecarId,
    allocationId: identity.secondAllocationTarget.allocationId,
    tenantId: identity.tenantId,
    anchorRunId: "run-integration-2",
    workflowRunAddress: "workflow-integration-2@example.test",
    generation: identity.secondAllocationTarget.generation,
  };
  // The allocations deployments were placed on, per sidecar, after its fixed
  // identity.
  const bindingsBySidecar = new Map<
    string,
    (SidecarCredentialIdentity & { kind: "allocated" })[]
  >();
  const deploymentBindings = (sidecarId: string) => {
    let bindings = bindingsBySidecar.get(sidecarId);
    if (bindings === undefined) {
      bindings = [];
      bindingsBySidecar.set(sidecarId, bindings);
    }
    return bindings;
  };
  const primarySidecarId = identity.primary.sidecarId;
  const secondSidecarId = identity.second.sidecarId;
  const router = createSidecarRouter({
    withExecutableWorkflowRun: async (_target, send) => send(),
    requestTimeoutMs: 10_000,
    // A spawned sidecar presents one of this env's tokens on its handshake;
    // verify it and resolve to that role's sidecar id, exercising the
    // real token-authenticated handshake rather than accepting any token.
    authenticateSidecar: async ({ token }) => {
      if (token === identity.primary.token) {
        return { sidecarId: primarySidecarId };
      }
      if (token === identity.second.token) {
        return { sidecarId: secondSidecarId };
      }
      refusedSidecarTokens.add(token);
      return null;
    },
    resolveSidecarBindings: async (sidecarId) => {
      if (sidecarId === primarySidecarId)
        return [primaryIdentity, ...deploymentBindings(primarySidecarId)];
      if (sidecarId === secondSidecarId)
        return [secondaryIdentity, ...deploymentBindings(secondSidecarId)];
      return [];
    },
    validateSidecarIdentity: async () => true,
    lookups: {
      async receiveWorkflowRunPack(
        repoId,
        pack,
        ref,
        commitSha,
        oldSha,
        source,
      ) {
        if (repoId.kind !== "workflow-run") {
          throw new Error(
            `deploy-flow test mock received unsupported workflow-run repo kind ${JSON.stringify(repoId.kind)}`,
          );
        }
        const rejectReason = rejectPushes.reason;
        if (rejectReason !== null) {
          rejectPushes.rejected.push({
            ref,
            commitSha,
            reason: rejectReason,
          });
          return { accepted: false, reason: rejectReason };
        }
        const received = await hubLookups.receiveWorkflowRunPack(
          repoId,
          pack,
          ref,
          commitSha,
          oldSha,
          source,
        );
        if (!received.accepted) {
          // A refusal over the sender's old tip is the push protocol's own
          // race, which the sender settles by adopting the Hub's tip. Every
          // other refusal loses history the deployment committed.
          if (!OLD_TIP_REFUSALS.has(received.reason))
            workflowRunPackReceiveFailures.push({
              agentAddress: repoId.id,
              error: `workflow-run pack refused: ${received.reason}`,
            });
          return received;
        }
        // Record the accepted receipt so the settle helper can watch for a
        // quiet window with no in-flight pack push before dropping the link.
        workflowRunPackReceipts.count += 1;
        // Arm-once mid-pack interrupt: the Hub holds the commit, then every
        // live link drops BEFORE the ack. `handleClose` rejects the sidecar's
        // pending transfer, so the sidecar's push rejects and latches
        // "Connection lost" even though the hub durably holds the commit --
        // the interrupted-pack failure mode. Restricted to the run-events ref
        // so the claim-check ref (refs/heads/events) keeps flowing.
        if (interrupt.armed && ref === "refs/heads/main") {
          interrupt.armed = false;
          interrupt.interruptedRef = ref;
          interrupt.interruptedCommitSha = commitSha;
          dropAllHandles();
        }
        return received;
      },
      closeWorkflowRunHistory: (source, workerTips) =>
        hubLookups.closeWorkflowRunHistory(source, workerTips),
      // Capture delivered outbound mail the sidecar forwards for
      // persistence. Recording the signing sender, recipients, and the raw
      // signed MIME the wire layer decoded lets a test read the delivered
      // reply's threading headers directly; no durable row is minted, so this
      // returns an empty result set.
      persistMail({ senderAddress, recipients, raw }) {
        outboundMail.push({ senderAddress, recipients, raw });
        return Promise.resolve([]);
      },
      // The Hub's own history tips, so a stop is confirmed against the
      // commits this Hub actually received, and a welcome reports them, as
      // in production.
      readWorkflowRunRefTips: (agentAddress, opts) =>
        readWorkflowRunRefTips(agentRepoStore.repoStore, agentAddress, opts),
      // Co-write the signal_correlation + approval rows when a suspending
      // agent step's `signal.correlation.register` frame arrives. Only the
      // approval capstone wires this (against a real DB); every other test
      // omits it, and the wire handler drops the frame with a warning when
      // it is absent. Threaded through so the capstone can drive the real
      // hub co-write without standing up a second hub.
      ...(opts.registerSignalCorrelation !== undefined
        ? { registerSignalCorrelation: opts.registerSignalCorrelation }
        : {}),
      // Materialize a mail-triggered run's grants for a workflow-derived
      // recipient. Only the federated-mail capstone supplies it (the real
      // `createMailTriggeredRunGrantsMaterializer` backed by a test DB);
      // every other test leaves it unset, so `deliverMailToRecipient`
      // routes inbound mail without materializing a run's grants.
      ...(opts.materializeMailTriggeredRunGrants !== undefined
        ? {
            materializeMailTriggeredRunGrants:
              opts.materializeMailTriggeredRunGrants,
          }
        : {}),
      // Only the hub-access test supplies it (the real loader over a test
      // DB); every other test leaves it unset, so no run.grants frame
      // carries a credential delivery.
      ...(opts.loadRunCredentials !== undefined
        ? { loadRunCredentials: opts.loadRunCredentials }
        : {}),
      // Unset unless a test supplies a loader: a signal then goes out with no
      // run.grants frame ahead of it.
      ...(opts.loadRunGrants !== undefined
        ? { loadRunGrants: opts.loadRunGrants }
        : {}),
      // The relay refuses every recipient without a send authorizer. Most of
      // these tests run no database to hold send grants and are not about the
      // send check, so they allow every recipient; a test about the check
      // supplies its own authorizer.
      authorizeMailSend: opts.authorizeMailSend ?? permitAllMailSend,
      // Resolve a signed mail sender's durable public key so the materializer
      // path co-delivers it on the recipient run's grants barrier, exactly as
      // production wires it (apps/hub/src/server.ts). Without this, the
      // materializer-path mail resolves `unknown` and strict enforcement drops
      // it. The best-effort `resolveSenderKey` degrades a fault to null
      // (`resolveFrameSenderKey`); the strict sibling for reconnect
      // reconciliation preserves the throw and unwraps to the hex key. Only
      // wired when a test supplies its db + principal key store.
      ...(senderKeyResolution !== undefined
        ? {
            resolveSenderKey: (address: string) =>
              resolveFrameSenderKey(
                senderKeyResolution.db,
                senderKeyResolution.principalKeyStore,
                address,
              ),
            resolveSenderKeyStrict: async (address: string) =>
              (
                await resolveSenderKey(
                  senderKeyResolution.db,
                  senderKeyResolution.principalKeyStore,
                  address,
                )
              )?.publicKey ?? null,
            // The strict, coordinate-carrying resolution the mail-triggered
            // run's admission needs, wired exactly as production
            // (apps/hub/src/server.ts) through the shared `resolveSenderPrincipal`
            // so the harness exercises the real resolution rather than a copy.
            resolveSenderPrincipal: (address: string) =>
              resolveSenderPrincipal(
                senderKeyResolution.db,
                senderKeyResolution.principalKeyStore,
                address,
              ),
          }
        : {}),
    },
  });
  router.fenceAllocation(
    primaryIdentity.allocationId,
    identity.primaryAllocationTarget.generation,
  );
  router.fenceAllocation(
    secondaryIdentity.allocationId,
    identity.secondAllocationTarget.generation,
  );
  // The hub stamps the hub-approved wire hash onto every source-ref workflow
  // deploy frame before it reaches the sidecar (production does this in
  // `sendMultiStepDeployFrame`), so a frame reaching the sidecar always carries
  // one -- no harness-side stamping is needed.
  router.events.on("agent.event", ({ agentAddress, sessionId, event }) => {
    agentEvents.push({ addr: agentAddress, sid: sessionId, event });
  });
  const undeliveredMail: HubEnv["undeliveredMail"] = [];
  router.events.on(
    "mail.outbound.undelivered",
    ({ rawMessage, recipients }) => {
      undeliveredMail.push({ rawMessage, recipients });
    },
  );
  // Record each deployment's key as its sidecar's deploy acknowledgement
  // reports it.
  function recordDeployAck(data: string): void {
    const frame: unknown = JSON.parse(data);
    if (AgentDeployAckFrame.allows(frame)) {
      deployAcks.set(frame.agentAddress, frame.publicKey);
    }
  }

  const sessionService = createSessionService({
    loadRunCredentials: opts.loadRunCredentials ?? (async () => null),
    sidecarRouter: router,
    sidecarAllocationRouter: router,
    agentRepoStore,
  });

  const app = new Hono();
  app.get(
    "/ws",
    upgradeWebSocket((_c) => {
      let handle: WsHandle;
      return {
        onOpen(_evt, ws) {
          handle = {
            send(data: string) {
              ws.send(data);
            },
            close() {
              ws.close();
            },
          };
          liveHandles.add(handle);
          router.handleOpen(handle);
        },
        onMessage(evt, _ws) {
          if (typeof evt.data === "string") {
            router.handleMessage(handle, evt.data);
            recordDeployAck(evt.data);
          }
        },
        onClose(_evt, _ws) {
          liveHandles.delete(handle);
          router.handleClose(handle);
        },
      };
    }),
  );

  const server = Bun.serve({
    fetch: app.fetch,
    websocket,
    port: 0,
  });

  return {
    server,
    router,
    historyReceives,
    probeRouter: {
      sendProbe: (args) =>
        router.sendProbeToAllocation(identity.primaryAllocationTarget, args),
    },
    allocationSidecar(allocationId) {
      const binding = [primarySidecarId, secondSidecarId]
        .flatMap(deploymentBindings)
        .find((candidate) => candidate.allocationId === allocationId);
      if (binding === undefined)
        throw new Error(
          `deploy-flow env: no sidecar holds allocation ${allocationId}`,
        );
      return binding.sidecarId;
    },
    async prepareAllocationIdentity(anchorRunId, address, sidecarId) {
      const held = [primarySidecarId, secondSidecarId]
        .flatMap(deploymentBindings)
        .find(
          (binding) =>
            binding.anchorRunId === anchorRunId &&
            binding.workflowRunAddress === address,
        );
      if (held !== undefined) {
        const target = {
          allocationId: held.allocationId,
          generation: held.generation,
        };
        await router.waitForAllocatedSidecar(target, 10_000);
        return target;
      }
      // A caller that runs two sidecars must say which one it means. The
      // fallback below infers it from whether the primary is connected, which
      // is a fact about timing rather than intent, so a deployment meant for
      // the secondary can land on the primary.
      const selected =
        sidecarId ??
        (router.getConnectedSidecars().includes(primarySidecarId)
          ? primarySidecarId
          : secondSidecarId);
      if (selected !== primarySidecarId && selected !== secondSidecarId)
        throw new Error(
          `deploy-flow env: no allocation identity for sidecar ${selected}; expected ${primarySidecarId} or ${secondSidecarId}`,
        );
      const binding: SidecarCredentialIdentity & { kind: "allocated" } = {
        kind: "allocated",
        sidecarId: selected,
        allocationId: `allocation-${anchorRunId}-${randomHex(4)}`,
        tenantId: identity.tenantId,
        anchorRunId,
        workflowRunAddress: address,
        generation: 1,
      };
      // The router keeps each binding it attaches, so each deployment gets a
      // new binding object and the list only grows.
      deploymentBindings(selected).push(binding);
      const target = {
        allocationId: binding.allocationId,
        generation: binding.generation,
      };
      router.fenceAllocation(target.allocationId, target.generation);
      await router.syncSidecar(selected);
      await router.waitForAllocatedSidecar(target, 10_000);
      return target;
    },
    sessionService,
    agentRepoStore,
    agentEvents,
    deployAcks,
    workflowRunPackReceiveFailures,
    refusedSidecarTokens,
    outboundMail,
    undeliveredMail,
    hubDataDir,
    liveHandles,
    workflowRunPackReceipts,
    interrupt,
    rejectPushes,
  };
}

export type SidecarHandle = {
  proc: Subprocess<"pipe", "pipe", "pipe">;
  dataDir: string;
  /** Rolling stderr buffer; capped at 500 chunks. */
  stderr: readonly string[];
  /**
   * The env this subprocess was spawned with -- the object handed to
   * `Bun.spawn`, not a re-derivation of it. `assertPinnedSidecarEnvReached`
   * reads it to check a caller's pin against what the process actually got,
   * which is only sound because this is the spawned value.
   */
  env: Readonly<Record<string, string | undefined>>;
};

// The env the fixture hands a spawned sidecar. Separated from the spawn so a
// test can read the variables the fixture would pass without paying for a
// subprocess -- `SIDECAR_RECONNECT_DELAY_MS` is the one whose value a
// reconnect test's behavior depends on, and nothing else in this fixture
// reports which of the two delays is in effect.
//
// `extraEnv` is written last and may override any key the fixture sets.
// Callers use it to inject opt-in flags, but the override contract is
// uniform across every fixture-owned key so a future caller can also point
// the sidecar at a different hub or data directory without the fixture
// silently winning.
export function buildSidecarSubprocessEnv(opts: {
  hubPort: number;
  dataDir: string;
  credentials: SidecarCredentials;
  extraEnv?: Record<string, string>;
}): Record<string, string | undefined> {
  return {
    PATH: process.env["PATH"],
    HOME: process.env["HOME"],
    TMPDIR: process.env["TMPDIR"],
    HUB_WS_URL: `ws://localhost:${String(opts.hubPort)}/ws`,
    SIDECAR_ID: opts.credentials.sidecarId,
    SIDECAR_TOKEN: opts.credentials.token,
    SIDECAR_DATA_DIR: opts.dataDir,
    // A real key so the spawned sidecar boots with a REAL cipher and every
    // deployed e2e exercises the at-rest credential sealing, rather than a
    // noop that would let a plaintext-sealing regression pass green.
    SIDECAR_CREDENTIAL_ENCRYPTION_KEY: opts.credentials.credentialKey,
    // Fast reconnect backoff for tests that do not assert the delay itself
    // (recovery semantics are independent of the backoff duration); a test
    // that pins the production 3s delay passes
    // `sidecarEnv: { SIDECAR_RECONNECT_DELAY_MS: PRODUCTION_RECONNECT_DELAY_MS }`.
    SIDECAR_RECONNECT_DELAY_MS: TEST_RECONNECT_DELAY_MS,
    ...(opts.extraEnv ?? {}),
  };
}

// Spawn a real sidecar subprocess pointed at the supplied hub. The
// caller passes the hub's port so the sidecar reaches the hub over
// `ws://localhost:<port>/ws`. The `extraEnv` argument is merged into the
// sidecar's process env after the standard variables; callers use it to
// inject opt-in flags (for example, the `SIDECAR_WORKFLOW_RUN_SHADOW`
// gate that opts the sidecar into emitting a shadow audit-event log).
export async function startSidecarSubprocess(opts: {
  hubPort: number;
  credentials: SidecarCredentials;
  registerTempDir: (dir: string) => void;
  /**
   * An existing data dir to run on, such as a crashed sidecar's. When
   * absent, the sidecar gets a fresh dir registered through
   * `registerTempDir`; a supplied dir stays the caller's to remove.
   */
  dataDir?: string;
  extraEnv?: Record<string, string>;
}): Promise<SidecarHandle> {
  const { hubPort, registerTempDir } = opts;
  let dataDir = opts.dataDir;
  if (dataDir === undefined) {
    dataDir = await fs.promises.mkdtemp(
      path.join(os.tmpdir(), "sidecar-data-"),
    );
    registerTempDir(dataDir);
  }

  const stderr: string[] = [];

  const env = buildSidecarSubprocessEnv({
    hubPort,
    dataDir,
    credentials: opts.credentials,
    ...(opts.extraEnv !== undefined ? { extraEnv: opts.extraEnv } : {}),
  });

  // --conditions=intx-src resolves @intx/* to source; the spawned sidecar
  // runs from the workspace, where the dev loop builds no dist. The entry
  // ends the sidecar when this process dies, which it detects through the
  // stdin pipe; see `sidecar-entry.ts`.
  const proc = Bun.spawn(
    ["bun", "run", "--conditions=intx-src", SIDECAR_ENTRY],
    {
      cwd: path.resolve(import.meta.dir, "../../.."),
      env,
      stdin: "pipe",
      stdout: "pipe",
      stderr: "pipe",
    },
  );

  // Drain stderr into a rolling buffer for diagnostics on timeout.
  void (async () => {
    const reader = proc.stderr.getReader();
    const decoder = new TextDecoder();
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      stderr.push(decoder.decode(value));
      if (stderr.length > 500) stderr.shift();
    }
  })();
  void (async () => {
    const reader = proc.stdout.getReader();
    const decoder = new TextDecoder();
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      stderr.push(decoder.decode(value));
      if (stderr.length > 500) stderr.shift();
    }
  })();

  return { proc, dataDir, stderr, env };
}

/**
 * Throw unless every variable `pinned` names carries that exact value in
 * `spawned`, the env a sidecar subprocess was actually started with.
 *
 * A caller that passes `sidecarEnv` is claiming the subprocess runs with those
 * variables. Nothing downstream re-states the claim: the fixture's own
 * defaults are the same shape as an override, so a break anywhere in the
 * `sidecarEnv` -> `extraEnv` -> spawned-env chain leaves the subprocess
 * running on a fixture default that looks deliberate. A reconnect test pinning
 * `SIDECAR_RECONNECT_DELAY_MS` to the production delay is the case that
 * motivates this -- it would silently run at the short test delay, and its
 * recovery assertions hold at either delay, so nothing would fail.
 *
 * Keyed off the caller's own variables rather than any particular one, so it
 * covers a pin of any value of any variable. A caller that passes no
 * `sidecarEnv` makes no claim and has no keys here, so there is nothing for
 * this to check and it cannot fire on that path.
 */
export function assertPinnedSidecarEnvReached(
  pinned: Record<string, string>,
  spawned: Readonly<Record<string, string | undefined>>,
): void {
  const mismatches = Object.entries(pinned)
    .filter(([key, value]) => spawned[key] !== value)
    .map(
      ([key, value]) =>
        `${key}: pinned ${value}, subprocess env has ${spawned[key] === undefined ? "no value" : spawned[key]}`,
    );
  if (mismatches.length > 0) {
    throw new Error(
      `deploy-flow env: sidecarEnv did not reach the sidecar subprocess -- ${mismatches.join("; ")}`,
    );
  }
}

export function pidAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

/**
 * Live PIDs in the process subtree rooted at `rootPid`, excluding the root
 * itself. Walked transitively over `ps -A -o pid=,ppid=` (the same table
 * shape `listWorkflowHostChildren` reads), so no depth is assumed and no argv
 * match is needed: every descendant of the sidecar is a process the test
 * owns (its workflow-process children and any tools they spawn).
 */
export function listProcessSubtree(rootPid: number): number[] {
  const result = Bun.spawnSync(["ps", "-A", "-o", "pid=,ppid="]);
  const childrenOf = new Map<number, number[]>();
  for (const line of new TextDecoder().decode(result.stdout).split("\n")) {
    const match = /^\s*(\d+)\s+(\d+)\s*$/.exec(line);
    if (match === null || match[1] === undefined || match[2] === undefined) {
      continue;
    }
    const pid = Number.parseInt(match[1], 10);
    const ppid = Number.parseInt(match[2], 10);
    const siblings = childrenOf.get(ppid) ?? [];
    siblings.push(pid);
    childrenOf.set(ppid, siblings);
  }
  const found: number[] = [];
  const seen = new Set<number>([rootPid]);
  const queue: number[] = [rootPid];
  while (queue.length > 0) {
    const current = queue.shift();
    if (current === undefined) continue;
    for (const child of childrenOf.get(current) ?? []) {
      if (!seen.has(child)) {
        seen.add(child);
        queue.push(child);
        found.push(child);
      }
    }
  }
  return found;
}

/**
 * Terminate a sidecar subprocess (bounded SIGTERM -> SIGKILL escalation) and
 * then reap its process subtree.
 *
 * The escalation mirrors the production sidecar provisioner and the previous
 * inline teardown logic: the sidecar installs no graceful-shutdown SIGTERM
 * handler, so under contention a plain SIGTERM can leave `proc.exited`
 * unresolved; an unbounded wait there wedged the afterAll hook until the whole
 * suite was torn down. Waiting for the exit before the caller removes the
 * data directory keeps the earlier fix intact: removing `sidecar-data-*` while
 * a subprocess still holds file handles raced EBUSY/EACCES on slow hosts, so
 * errors must surface from the rm rather than be shrouded.
 *
 * The subtree reap closes the second half of the sidecar leak: killing the
 * sidecar orphans its workflow-process children. They normally notice the dead
 * host through their broken IPC channel and exit on their own, but under load
 * that has been observed to take tens of seconds, and each straggler holds
 * ~300MB of RSS plus its OS file handles into the next test file's boot,
 * inflating the pass's peak RSS. The descendants are snapshotted *before* the
 * kill: once the sidecar exits, the kernel re-parents its children to init
 * and they can no longer be attributed to it.
 *
 * Safe to call twice on the same handle (crash tests terminate the sidecar
 * mid-test, then `teardown()` terminates it again): a sidecar that already
 * exited returns at once. Bun reaps the pid when it records the exit, and
 * from then on the OS can give the pid to an unrelated process, so a subtree
 * walk from it would kill that process's children. The return skips no
 * descendant of this sidecar: an earlier call already reaped them, and the
 * kernel re-parents the children of a sidecar that exited by itself to init.
 */
export async function terminateSidecarSubprocess(
  handle: SidecarHandle,
): Promise<void> {
  if (hasExited(handle)) return;
  const pid = handle.proc.pid;
  const subtree = pid !== undefined ? listProcessSubtree(pid) : [];
  handle.proc.kill();
  const exitedWithin = (ms: number) =>
    Promise.race([
      handle.proc.exited.then(() => true),
      new Promise<boolean>((resolve) => setTimeout(() => resolve(false), ms)),
    ]);
  if (!(await exitedWithin(SIDECAR_REAP_GRACE_MS))) {
    handle.proc.kill(9);
    if (!(await exitedWithin(SIDECAR_REAP_GRACE_MS))) {
      throw new Error(
        `sidecar pid ${String(pid)} did not exit after SIGKILL within ${String(SIDECAR_REAP_GRACE_MS)}ms`,
      );
    }
  }
  for (const descendant of subtree) {
    if (descendant === pid || !pidAlive(descendant)) continue;
    try {
      process.kill(descendant, "SIGKILL");
    } catch {
      // Exited between the liveness check and the signal.
    }
  }
  const deadline = Date.now() + CHILD_REAP_GRACE_MS;
  for (;;) {
    const lingering = subtree.filter((d) => d !== pid && pidAlive(d));
    if (lingering.length === 0) return;
    if (Date.now() >= deadline) {
      throw new Error(
        `sidecar pid ${String(pid)} descendant(s) ${lingering.join(",")} did not exit after SIGKILL within ${String(CHILD_REAP_GRACE_MS)}ms`,
      );
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
}

/**
 * Per-deployment handle tracked by the env. Populated by
 * `deployWorkflowSourceForTest`; consulted by `readWorkflowRunEvents`,
 * `waitForWorkflowRunComplete`, `injectSignal`, and
 * `simulateProcessingCrash` so the Phase I integration tests never
 * thread the workflow-run repo identity themselves.
 */
export type DeploymentHandle = {
  anchorRunId: string;
  workflowDefinition: WorkflowDefinition;
  workflowRunRepoId: RepoId;
  workflowRunRef: string;
  mailAddress: string;
};

export type DeployFlowEnv = {
  identity: FixtureIdentity;
  hub: HubEnv;
  inference: MockInference;
  sidecar: SidecarHandle;
  /**
   * Sidecar stderr plus hub pack receive failures, rendered for a
   * failing wait. Reports every sidecar registered on the env, so a restart
   * test's replacement process is covered by every wait that already passes
   * this function -- including `waitForReconnect`, which wires it itself.
   */
  sidecarDiagnostics: () => string;
  /** The file's test DB, which the env's deploys write through. */
  db: TestDb["db"];
  /**
   * The Hub's durable workflow dispatch, running until teardown. A test that
   * builds its own Hub app passes it to `createApp`.
   */
  workflowDispatch: WorkflowDispatchRuntime;
  /**
   * Close the history of every deployment the Hub allocated, then throw when
   * the Hub refused a pack or does not hold what a sidecar committed. The
   * close waits until the Hub records the end of each deployment's anchor
   * run, then stops the copy with the terminal stop production sends, which
   * the Hub confirms only once it holds the copy's tips. After it returns, no
   * deployment's copy pushes again, so a test that removes the Hub's rows
   * mid-file, as a database reset does, runs it first. A run that does not
   * end holds it until the runner's budget fails the test, so a test that
   * leaves a run parked ends it before it resets.
   */
  assertHistoryReceived(): Promise<void>;
  /**
   * Close one deployment's history as `assertHistoryReceived` does: wait
   * until the Hub records the end of its anchor run, then send the terminal
   * stop, which the Hub confirms only once it holds the copy's tips. Returns
   * at once for a deployment the Hub did not allocate or whose history is
   * already closed, and, with `waitForEnd: false`, for one whose anchor run
   * is still live.
   */
  closeDeploymentHistory(
    anchorRunId: string,
    opts?: { waitForEnd?: boolean },
  ): Promise<void>;
  /**
   * The Hub's deploy of a prepared deployment, which writes through `db` as
   * the production session service does.
   */
  preparedDeployer: PreparedWorkflowDeployer;
  /** Per-deployment handles populated by `deployWorkflowSourceForTest`. */
  deployments: Map<string, DeploymentHandle>;
  /**
   * Register an externally-constructed deployment handle on the env.
   * Tests call this when the deployment was driven outside
   * `deployWorkflowSourceForTest` (e.g. a pre-staged repo state) so the env's
   * helpers can resolve the handle by `anchorRunId`.
   */
  registerDeployment(handle: DeploymentHandle): void;
  /**
   * Start another sidecar against this env's hub. A restart test starts a
   * replacement on the crashed process's `dataDir`; a test that needs two
   * sidecars on one hub starts the second as `role: "second"`.
   *
   * The env owns the process: `sidecarDiagnostics` reports its output and
   * `teardown()` terminates it before the hub stops. It runs with the env's
   * `sidecarEnv`, which must not set what this start selects: the data dir
   * when `dataDir` is given or the role is "second", and the credentials
   * when the role is "second". Only one sidecar per role may run at a time,
   * so a restart terminates the old process first.
   */
  startSidecar(opts?: {
    dataDir?: string;
    role?: SidecarRole;
  }): Promise<SidecarHandle>;
  /**
   * Run a retry loop that `waitFor` cannot express under the in-flight wait
   * registry, so a wedge inside it reaches this env's teardown report. See
   * `retrying`.
   */
  retrying: typeof retrying;
  teardown: () => Promise<void>;
};

export type StartDeployFlowEnvOpts = {
  /** The file's test DB, which the env's deploys write through. */
  db: TestDb["db"];
  /**
   * Extra env vars written last into the sidecar subprocess env. Wins
   * over every fixture-owned key, including `HUB_WS_URL`,
   * `SIDECAR_ID`, `SIDECAR_TOKEN`, `SIDECAR_DATA_DIR`, and the
   * inherited `PATH`/`HOME`/`TMPDIR`, so callers can both inject new
   * flags and override any fixture default. A pin of the data dir or the
   * credentials makes `DeployFlowEnv.startSidecar` refuse the starts that
   * select their own; see there.
   *
   * Every variable named here is verified against the env the subprocess was
   * spawned with; a value that does not arrive throws rather than letting the
   * test run on the fixture default. See `assertPinnedSidecarEnvReached`.
   */
  sidecarEnv?: Record<string, string>;
  /**
   * Opt-in tool-call behavior for the mock inference server. When set,
   * the first request exposing the named tool returns a `tool_use`
   * turn so the spawned child's agent actually runs the tool. See
   * `MockToolCall`.
   */
  inferenceToolCall?: MockToolCall;
  /**
   * When true, `inferenceToolCall` drives the tool on every run rather than
   * once across the env's lifetime. See `StartMockInferenceOpts.
   * toolCallEachRun`; used to re-run a credential tool across a rotation.
   */
  inferenceToolCallEachRun?: boolean;
  /**
   * Persistent tool-call behavior for the approval capstone: the mock
   * re-issues the named tool until the history carries its result, then
   * replies with `${resultPrefix}<result>`. See
   * `StartMockInferenceOpts.approvalToolCall` for why this loops under the
   * broken resume rail and completes under the fixed one.
   */
  inferenceApprovalToolCall?: StartMockInferenceOpts["approvalToolCall"];
  /**
   * A fixed, ordered script of assistant turns for the mock inference server,
   * dispatched by how many tool results the history carries. Drives a
   * deterministic multi-tool agent conversation (e.g. reply, wait, reply)
   * through the spawned child. See `StartMockInferenceOpts.scriptedTurns`.
   */
  inferenceScriptedTurns?: ScriptedTurn[];
  /**
   * When true, the mock inference server echoes the last user message's
   * text as `echo:<text>` so a test can assert the inbound mail body
   * reached the agent's `agent.send` as the step input. See
   * `StartMockInferenceOpts.echoUserMessage`.
   */
  inferenceEchoUserMessage?: boolean;
  /**
   * Co-write hook for the `signal.correlation.register` frame a suspending
   * agent step emits. When set, the mock hub's sidecar router wires it as
   * the `registerSignalCorrelation` lookup, so a parked run's correlation +
   * approval rows are written through the same wire handler production runs.
   * Only the approval capstone supplies it (backed by a real DB); every
   * other test leaves it unset and the frame is dropped with a warning.
   */
  registerSignalCorrelation?: SidecarLookups["registerSignalCorrelation"];
  /**
   * Materializer for a mail-triggered run's grants, wired into the mock
   * hub's sidecar router as the `materializeMailTriggeredRunGrants` lookup.
   * When a `mail.outbound` frame names a workflow-derived recipient, the
   * router's `deliverMailToRecipient` calls this to stage the receiving
   * run's grants before forwarding the mail. Only the federated-mail
   * capstone supplies it (the real `createMailTriggeredRunGrantsMaterializer`
   * backed by a test DB); every other test leaves it unset and the
   * mail is routed without materialization.
   */
  materializeMailTriggeredRunGrants?: SidecarLookups["materializeMailTriggeredRunGrants"];
  /**
   * Loader for a run's hub credential delivery, wired into the mock hub's
   * sidecar router as the `loadRunCredentials` lookup. The router attaches
   * the delivery to each run.grants frame it sends, so a consumer that
   * declares the reserved hub handle can call the hub REST API as the run.
   */
  loadRunCredentials?: SidecarLookups["loadRunCredentials"];
  /**
   * Loader for a run's committed grants, wired into the mock hub's sidecar
   * router as the `loadRunGrants` lookup. The router sends the loaded grants
   * in a run.grants frame ahead of each signal it delivers, so a signal that
   * resumes a parked run reaches the sidecar after the grants a decision
   * committed.
   */
  loadRunGrants?: SidecarLookups["loadRunGrants"];
  /**
   * The relay's send check, wired into the mock hub's sidecar router as the
   * `authorizeMailSend` lookup. Unset, the hub allows every recipient.
   */
  authorizeMailSend?: SidecarLookups["authorizeMailSend"];
  /**
   * A db + principal key store the mock hub uses to resolve a signed mail
   * sender's durable public key, wired into the sidecar router as the
   * `resolveSenderKey` / `resolveSenderKeyStrict` lookups exactly as production
   * does (apps/hub/src/server.ts), so a same-hub sender with a resolvable key
   * verifies `clean`. Default: the env's `db` with an unencrypted key store.
   */
  senderKeyResolution?: {
    db: DBExecutor;
    principalKeyStore: PrincipalKeyStore;
  };
};

// Compose the full deploy-flow env: hub server, mock inference, sidecar
// subprocess. Owns every tempdir these subsystems open and tears them
// all down in `teardown()`.
//
// Returns once the sidecar has registered with the hub.
export async function startDeployFlowEnv(
  opts: StartDeployFlowEnvOpts,
): Promise<DeployFlowEnv> {
  // Every harness wait registered from here on belongs to this env; see the
  // in-flight wait registry above for why the mark is needed at all.
  const waitMark = currentWaitMark();
  const tempDirs: string[] = [];
  const registerTempDir = (dir: string): void => {
    tempDirs.push(dir);
  };

  const identity = createFixtureIdentity();
  const hub = await startHub(registerTempDir, identity, opts.db, {
    ...(opts.registerSignalCorrelation !== undefined
      ? { registerSignalCorrelation: opts.registerSignalCorrelation }
      : {}),
    ...(opts.materializeMailTriggeredRunGrants !== undefined
      ? {
          materializeMailTriggeredRunGrants:
            opts.materializeMailTriggeredRunGrants,
        }
      : {}),
    ...(opts.loadRunCredentials !== undefined
      ? { loadRunCredentials: opts.loadRunCredentials }
      : {}),
    ...(opts.loadRunGrants !== undefined
      ? { loadRunGrants: opts.loadRunGrants }
      : {}),
    ...(opts.authorizeMailSend !== undefined
      ? { authorizeMailSend: opts.authorizeMailSend }
      : {}),
    senderKeyResolution: opts.senderKeyResolution ?? {
      db: opts.db,
      principalKeyStore: createPrincipalKeyStore({
        db: opts.db,
        cipher: createNoopCredentialCipher(),
      }),
    },
  });

  const workflowDispatch = createWorkflowDispatchRuntime({
    db: opts.db,
    repoStore: hub.agentRepoStore.repoStore,
    allocationStore: createSidecarAllocationStore(opts.db, {
      getSidecarInventory: hub.router.getSidecarInventory,
    }),
    router: hub.router,
    events: hub.router.events,
  });
  workflowDispatch.start();
  // A throw from here on reaches a caller that holds no env and so cannot
  // tear it down, so this layer stops whatever had started before it
  // rethrows.
  const started: StartedOnHub = { sidecars: [], workflowDispatch };
  try {
    return await startDeployFlowEnvOnHub({
      opts,
      identity,
      waitMark,
      tempDirs,
      registerTempDir,
      hub,
      started,
    });
  } catch (cause) {
    const failures = await releaseEnv(hub, started, tempDirs);
    if (failures.length === 0) throw cause;
    throw new AggregateError(
      [cause, ...failures],
      `${describeError(cause)}; cleanup also failed: ${failures.map(describeError).join("; ")}`,
    );
  }
}

/**
 * Which of the env's two sidecar credentials a spawned sidecar presents.
 * The primary is the one the env starts; a test that needs a second sidecar
 * on the same hub starts it as `"second"`.
 */
export type SidecarRole = "primary" | "second";

type StartedSidecar = { handle: SidecarHandle; role: SidecarRole };

type StartedOnHub = {
  workflowDispatch: WorkflowDispatchRuntime;
  inference?: MockInference;
  /** Every sidecar the env spawned, in spawn order. */
  sidecars: StartedSidecar[];
};

export function hasExited(handle: SidecarHandle): boolean {
  return handle.proc.exitCode !== null || handle.proc.signalCode !== null;
}

function describeError(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

// Stop what the env started and return the failures. Every step runs even
// when an earlier one throws, so a sidecar that will not die does not also
// leave the hub listening on a port another server can take.
//
// The live hub-side WebSocket handles close first, so no live link lingers.
// The sidecars stop next, newest first, each with its process subtree
// (`terminateSidecarSubprocess`), so none outlives the hub and redials its
// freed port. The temp dirs go only when every sidecar stop succeeded:
// removing `sidecar-data-*` while a subprocess still holds file handles
// raced EBUSY/EACCES on slow hosts, so a failed stop leaves the dirs behind
// rather than racing a live process. The server stops are bounded
// (`stopServerBounded`) because a test that dropped the hub link leaves Bun
// with a phantom connection its `server.stop` would wait on forever.
async function releaseEnv(
  hub: HubEnv,
  started: StartedOnHub,
  tempDirs: string[],
): Promise<unknown[]> {
  const failures: unknown[] = [];
  const attempt = async (step: () => unknown): Promise<void> => {
    try {
      await step();
    } catch (err) {
      failures.push(err);
    }
  };
  for (const handle of hub.liveHandles) {
    await attempt(() => {
      handle.close();
    });
  }
  hub.liveHandles.clear();
  const failuresBeforeSidecars = failures.length;
  for (const { handle } of [...started.sidecars].reverse()) {
    await attempt(() => terminateSidecarSubprocess(handle));
  }
  const sidecarsStopped = failures.length === failuresBeforeSidecars;
  await attempt(() => started.workflowDispatch.close());
  await attempt(() => stopServerBounded(hub.server));
  const { inference } = started;
  if (inference !== undefined) {
    await attempt(() => stopServerBounded(inference.server));
  }
  if (sidecarsStopped) {
    for (const d of tempDirs.splice(0)) {
      await attempt(() => fs.promises.rm(d, { recursive: true, force: true }));
    }
  }
  return failures;
}

async function startDeployFlowEnvOnHub(args: {
  opts: StartDeployFlowEnvOpts;
  identity: FixtureIdentity;
  waitMark: number;
  tempDirs: string[];
  registerTempDir: (dir: string) => void;
  hub: HubEnv;
  started: StartedOnHub;
}): Promise<DeployFlowEnv> {
  const { opts, identity, waitMark, tempDirs, registerTempDir, hub, started } =
    args;
  const inference = startMockInference({
    ...(opts.inferenceToolCall !== undefined
      ? { toolCall: opts.inferenceToolCall }
      : {}),
    ...(opts.inferenceToolCallEachRun === true
      ? { toolCallEachRun: true }
      : {}),
    ...(opts.inferenceApprovalToolCall !== undefined
      ? { approvalToolCall: opts.inferenceApprovalToolCall }
      : {}),
    ...(opts.inferenceScriptedTurns !== undefined
      ? { scriptedTurns: opts.inferenceScriptedTurns }
      : {}),
    ...(opts.inferenceEchoUserMessage === true
      ? { echoUserMessage: true }
      : {}),
  });
  started.inference = inference;

  const hubPort = hub.server.port;
  if (hubPort === undefined) {
    throw new Error(
      "hub.server.port is undefined; expected a bound port from Bun.serve({ port: 0 })",
    );
  }

  // Set when teardown starts. A sidecar spawned after it would miss the
  // sidecar stops and redial a hub port that is about to be freed.
  let tornDown = false;
  // Spawns still in flight. Teardown waits for them, so a spawn that races
  // teardown is recorded before the sidecar stops run, and teardown stops it.
  const spawning = new Map<Promise<unknown>, SidecarRole>();
  const startSidecar: DeployFlowEnv["startSidecar"] = async (
    sidecarOpts = {},
  ) => {
    const role = sidecarOpts.role ?? "primary";
    // `sidecarEnv` is written last into every sidecar's env, so it would
    // replace the data dir or the credentials that this start selects, and
    // the process would run on values the caller did not ask for.
    const selected = [
      ...(sidecarOpts.dataDir !== undefined || role === "second"
        ? ["SIDECAR_DATA_DIR"]
        : []),
      ...(role === "second"
        ? ["SIDECAR_ID", "SIDECAR_TOKEN", "SIDECAR_CREDENTIAL_ENCRYPTION_KEY"]
        : []),
    ];
    const overridden = selected.filter(
      (key) => opts.sidecarEnv?.[key] !== undefined,
    );
    if (overridden.length > 0) {
      throw new Error(
        `deploy-flow env: the env's sidecarEnv sets ${overridden.join(", ")}, which this ${role} sidecar start selects itself`,
      );
    }
    if (tornDown) {
      throw new Error("deploy-flow env: cannot start a sidecar after teardown");
    }
    if ([...spawning.values()].includes(role)) {
      throw new Error(
        `deploy-flow env: a ${role} sidecar is still starting; await that start before starting another`,
      );
    }
    if (started.sidecars.some((s) => s.role === role && !hasExited(s.handle))) {
      throw new Error(
        `deploy-flow env: a ${role} sidecar is still running; terminate it before starting another`,
      );
    }
    // Recorded in the same step as the spawn, before anything else can
    // throw or wait, so teardown reaches this process even if its caller
    // never gets the handle.
    const spawn = (async () => {
      const spawned = await startSidecarSubprocess({
        hubPort,
        credentials: identity[role],
        registerTempDir,
        ...(sidecarOpts.dataDir !== undefined
          ? { dataDir: sidecarOpts.dataDir }
          : {}),
        ...(opts.sidecarEnv !== undefined ? { extraEnv: opts.sidecarEnv } : {}),
      });
      started.sidecars.push({ handle: spawned, role });
      return spawned;
    })();
    spawning.set(spawn, role);
    let handle: SidecarHandle;
    try {
      handle = await spawn;
    } finally {
      spawning.delete(spawn);
    }
    if (tornDown) {
      throw new Error(
        "deploy-flow env: teardown started during a sidecar spawn; teardown stops this sidecar",
      );
    }
    // This layer owns the `sidecarEnv` -> `extraEnv` -> spawned-env wiring,
    // so it is the one that can check the caller's pin against what the
    // process got. Checked after the spawn and against `handle.env` rather
    // than before and against a rebuilt map, so a break at either hop is
    // caught instead of being reproduced by the check.
    if (opts.sidecarEnv !== undefined) {
      assertPinnedSidecarEnvReached(opts.sidecarEnv, handle.env);
    }
    return handle;
  };

  const sidecar = await startSidecar();

  // `sidecarDiagnostics` reports every sidecar the env started, so a restart
  // test's replacement process rides every wait the primary already rode.
  const sidecarDiagnostics = (): string => {
    const parts: string[] = [];
    for (const [index, { handle }] of started.sidecars.entries()) {
      const label = index === 0 ? "sidecar" : `sidecar #${String(index)}`;
      // Checked per sidecar, because the set also holds the tokens of
      // other envs' sidecars that dialed this hub's port.
      const token = handle.env["SIDECAR_TOKEN"];
      if (token !== undefined && hub.refusedSidecarTokens.has(token)) {
        parts.push(`${label}: the hub refused its token`);
      }
      if (handle.stderr.length === 0) continue;
      parts.push(`${label} stderr:\n${handle.stderr.slice(-300).join("")}`);
    }
    const failures = hub.workflowRunPackReceiveFailures;
    if (failures.length > 0) {
      parts.push(
        `pack receive failures (last ${String(Math.min(failures.length, 10))}):\n` +
          failures
            .slice(-10)
            .map((f) => `  ${f.agentAddress}: ${f.error}`)
            .join("\n"),
      );
    }
    return parts.join("\n\n");
  };

  // Wait for the primary sidecar's identity, not for any connected sidecar.
  // A sidecar that exits before it connects, for example on a bad boot
  // config, fails setup here instead of leaving the wait to the runner's
  // budget. So does a sidecar whose token the hub refuses: it stays alive
  // and redials, so without this check the wait never ends and the runner
  // abandons the setup before its cleanup stops the sidecar. The token is
  // read from the env the process got, so a `sidecarEnv` override counts.
  await waitFor(
    () => {
      if (
        hub.router.getConnectedSidecars().includes(identity.primary.sidecarId)
      ) {
        return true;
      }
      const token = sidecar.env["SIDECAR_TOKEN"];
      if (token !== undefined && hub.refusedSidecarTokens.has(token)) {
        throw new Error(
          `deploy-flow env: the hub refused the sidecar's token before it connected\n${sidecarDiagnostics()}`,
        );
      }
      if (hasExited(sidecar)) {
        throw new Error(
          `deploy-flow env: sidecar exited (code ${String(sidecar.proc.exitCode)}, signal ${String(sidecar.proc.signalCode)}) before it connected\n${sidecarDiagnostics()}`,
        );
      }
      return false;
    },
    { diagnostics: sidecarDiagnostics },
  );

  const deployments = new Map<string, DeploymentHandle>();
  const registerDeployment = (handle: DeploymentHandle): void => {
    if (deployments.has(handle.anchorRunId)) {
      throw new Error(
        `deploy-flow env: deployment ${handle.anchorRunId} is already registered`,
      );
    }
    deployments.set(handle.anchorRunId, handle);
  };

  // Every pack the Hub refused, other than the old-tip race the sender
  // settles, and every deployment whose history a sidecar holds past the
  // Hub's tips. A sidecar pushes after each commit, so the tips get a while
  // to meet.
  const unreceivedHistory = async (): Promise<string[]> => {
    const signingKey = await generateKeyPair();
    const sidecarStores = started.sidecars.map(({ handle }) =>
      createWorkflowRunLocalRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir: handle.dataDir,
        signingKey,
      }),
    );
    const behind = async (address: string): Promise<string | null> => {
      const hubTips = await readWorkflowRunRefTips(
        hub.agentRepoStore.repoStore,
        address,
        { durable: true },
      );
      for (const store of sidecarStores) {
        const workerTips = await readWorkflowRunRefTips(store, address, {
          durable: false,
        });
        // A sidecar that never held the deployment, or removed it on
        // undeploy, has no tips to compare.
        if (Object.values(workerTips).every((tip) => tip === null)) continue;
        const unreceived = describeUnreceivedWorkflowHistory(
          hubTips,
          workerTips,
        );
        if (unreceived !== null) return unreceived;
      }
      return null;
    };
    const problems = hub.workflowRunPackReceiveFailures.map(
      (failure) => `${failure.agentAddress}: ${failure.error}`,
    );
    const deadline = Date.now() + HISTORY_SETTLE_MS;
    for (const { mailAddress } of deployments.values()) {
      let unreceived = await behind(mailAddress);
      while (unreceived !== null && Date.now() < deadline) {
        await Bun.sleep(100);
        unreceived = await behind(mailAddress);
      }
      if (unreceived !== null) problems.push(`${mailAddress}: ${unreceived}`);
    }
    return problems;
  };

  // Close a deployment's history, so its copy can push nothing after this
  // returns. The anchor run's end, once the Hub records it, starts a drain in
  // which the copy can still push what it commits after the end. The terminal
  // stop that production's lifecycle sends then stops the copy and closes the
  // history once the Hub holds the copy's tips. A deployment the Hub did not
  // allocate, or whose history is closed, has nothing to close. Without
  // `waitForEnd`, a deployment whose anchor run is still live is left open.
  const closeDeploymentHistory = async (
    anchorRunId: string,
    { waitForEnd = true }: { waitForEnd?: boolean } = {},
  ): Promise<void> => {
    const [allocation] = await opts.db
      .select({
        id: sidecarAllocation.id,
        status: sidecarAllocation.status,
        generation: sidecarAllocation.generation,
        historyClosedGeneration: sidecarAllocation.historyClosedGeneration,
      })
      .from(sidecarAllocation)
      .where(eq(sidecarAllocation.anchorRunId, anchorRunId));
    if (
      allocation?.status !== "allocated" ||
      allocation.historyClosedGeneration === allocation.generation
    )
      return;
    // No signal reports the end's projection, so this reads the anchor row
    // the terminal stop checks. A run that never ends holds the wait until
    // the runner's budget fails it, and the teardown report names it.
    const anchorEnded = async (): Promise<boolean> => {
      const [anchor] = await opts.db
        .select({ status: workflowRun.status })
        .from(workflowRun)
        .where(eq(workflowRun.id, anchorRunId));
      return anchor !== undefined && !isLiveWorkflowRunStatus(anchor.status);
    };
    if (waitForEnd) {
      await waitFor(anchorEnded, { diagnostics: sidecarDiagnostics });
    } else if (!(await anchorEnded())) {
      return;
    }
    const target = {
      allocationId: allocation.id,
      generation: allocation.generation,
    };
    await retrying(
      `close the history of ${anchorRunId}`,
      async (checkTornDown) => {
        for (;;) {
          checkTornDown();
          try {
            await hub.router.stopTerminalAllocation(
              target,
              HISTORY_CLOSE_CONTROL_MS,
            );
            return;
          } catch (err) {
            // The copy's last pushes have not landed yet, or the sidecar
            // did not answer in time; production's lifecycle retries both.
            if (
              !(err instanceof WorkflowControlHistoryPendingError) &&
              !(err instanceof WorkflowControlTimeoutError)
            )
              throw err;
          }
          await Bun.sleep(100);
        }
      },
    );
  };

  // A copy the reap undeployed pushes nothing more, so its history needs no
  // close here. Waiting for the reap keeps this close from asking a copy the
  // reap is removing.
  const closeDeploymentHistories = async (): Promise<void> => {
    for (const handle of deployments.values()) {
      if (await reaps.get(handle)) continue;
      await closeDeploymentHistory(handle.anchorRunId);
    }
  };

  const assertHistoryReceived = async (): Promise<void> => {
    await closeDeploymentHistories();
    const unreceived = await unreceivedHistory();
    if (unreceived.length > 0) throw unreceivedHistoryError(unreceived);
  };

  const teardown = async (): Promise<void> => {
    // No sidecar starts from here on, and a start already in flight is
    // recorded before the sidecar stops below run.
    tornDown = true;
    await Promise.allSettled([...spawning.keys()]);

    // A wait helper renders its `diagnostics` only when its own `timeoutMs`
    // lapses, and almost every caller supplies none, so a test that hangs
    // inside a deadline-free poll loop is ended by the runner's per-test budget
    // with nothing printed. Bun runs `afterAll` after that budget lapses, and
    // this hook is what `afterAll` calls, so it is the remaining place that can
    // report what the sidecar said.
    //
    // The in-flight wait registry is the gate: a wedged test leaves the helper
    // it was suspended in registered, and a test that returned or threw leaves
    // nothing registered, so a clean run prints nothing. A test that passed
    // while one of these waits was still in flight also trips it. That is not
    // a false positive: CONVENTIONS.md requires a test to own every async
    // operation it starts, and this is the gate that can see the violation.
    //
    // Reporting and stopping are the same call, so the waits the rest of this
    // hook is about to dismantle the env underneath are always the ones the
    // report named. Each stopped wait throws at its next iteration; nothing
    // here awaits that, because the promise it rejects was already abandoned.
    const outstanding = stopOutstandingWaits(waitMark);
    if (outstanding !== null) {
      const diagnostics = sidecarDiagnostics();
      process.stderr.write(
        `\n${outstanding}\n${diagnostics.length > 0 ? `${diagnostics}\n` : ""}`,
      );
    }
    // A failed check must not keep the env from stopping.
    const unreceived =
      outstanding === null
        ? await unreceivedHistory().catch((err: unknown) => [
            `the history check failed: ${describeError(err)}`,
          ])
        : [];
    deployments.clear();
    const failures = await releaseEnv(hub, started, tempDirs);
    if (unreceived.length > 0)
      failures.push(unreceivedHistoryError(unreceived));
    if (failures.length === 1) throw failures[0];
    if (failures.length > 1) {
      throw new AggregateError(
        failures,
        `deploy-flow env: teardown failed: ${failures.map(describeError).join("; ")}`,
      );
    }
  };

  return {
    identity,
    hub,
    inference,
    sidecar,
    sidecarDiagnostics,
    db: opts.db,
    workflowDispatch: started.workflowDispatch,
    assertHistoryReceived,
    closeDeploymentHistory,
    preparedDeployer: createSessionService({
      loadRunCredentials: opts.loadRunCredentials ?? (async () => null),
      sidecarRouter: hub.router,
      sidecarAllocationRouter: hub.router,
      agentRepoStore: hub.agentRepoStore,
      db: opts.db,
    }),
    deployments,
    registerDeployment,
    startSidecar,
    retrying,
    teardown,
  };
}

// =========================================================================
// Phase I helpers
// =========================================================================
//
// Helpers shared by the Phase I end-to-end tests. Pre-landing them in
// one fixture commit avoids the file-touch conflict that would result
// from five parallel test commits each extending the fixture
// independently.
//
// Each helper composes against the actual production paths in
// `@intx/workflow-deploy`, `@intx/workflow-host`, and the workflow-run
// kind handler in `@intx/hub-sessions`. None of the helpers reach into
// stubs; the `injectSignal` path commits a real `SignalReceived` blob
// via `createWorkflowHostSignalChannel`, the `simulateProcessingCrash`
// path drives the workflow-run kind handler's exported claim-check
// primitives, and so on.

const DEFAULT_DEPLOYMENT_DOMAIN = "integration.interchange";
const DEFAULT_WORKFLOW_RUN_REF = "refs/heads/main";

/**
 * Handle carrying a deployment's anchor id plus the workflow-run repo
 * identity the other helpers consult. Returned (extended) by
 * `deployWorkflowSourceForTest`.
 */
export type DeployWorkflowHandle = {
  anchorRunId: string;
  workflowRunRepoId: RepoId;
  workflowRunRef: string;
  mailAddress: string;
};

const SOURCE_FIXTURE_PACKAGE_NAME = "@wf/source-fixture";
const SOURCE_FIXTURE_PACKAGE_VERSION = "1.0.0";
const DEFAULT_WORKFLOW_ENTRY = "./workflow.mjs";

export type DeployWorkflowSourceForTestOpts = {
  /**
   * Which sidecar's allocation identity this deployment binds to. Required
   * when a test runs two sidecars and needs them on separate transports;
   * omitted, the identity is inferred from which sidecar is connected, which
   * races a reconnect.
   */
  sidecarId?: string;
  /**
   * The source entry module text to bundle. A fixture builder (e.g.
   * `singleStepAgentEntry`) produces this; the helper bundles it to a
   * self-contained `.mjs`, writes it as a `workflow`-kind source asset, and
   * deploys the definition BY SOURCE-REF.
   */
  entryModule: string;
  /**
   * The path inside the source package that exports `workflow`. Defaults to
   * `./workflow.mjs`, the path the bundle is written to.
   */
  entry?: string;
  /**
   * The `interchange.loops` module path, set on the package.json when the
   * fixture ships loop `while`/`carry` functions. Point it at the same bundled
   * entry (`./workflow.mjs`) when the entry module exports both `workflow` and
   * the loop fns. Omit for a workflow with no loop primitive.
   */
  loops?: string;
  /**
   * The `interchange.actions` module path, set when the fixture ships `action`
   * handlers. Point it at the same bundled entry when the entry module exports
   * both `workflow` and the handlers. Omit for a workflow with no action.
   */
  actions?: string;
  /**
   * Extra source files seeded alongside the bundle under the source asset
   * (e.g. an inline tool module the entry imports).
   */
  extraSourceFiles?: Record<string, string>;

  /** The definition's OWN tenant. */
  tenantId: string;
  /** The `workflow`-kind definition asset the frozen definition projects over. */
  definitionAssetId: string;

  /** The deployment's anchor run id. */
  anchorRunId: string;
  /**
   * The principal the deployment's launch spec and creator grant name. Set
   * when the test triggers through the real trigger route or mail
   * materializer. Default: a deployer principal for the tenant.
   */
  sourceAuthorityPrincipalId?: string;
  /** The mail domain the run address lives under. Default `integration.interchange`. */
  deploymentDomain?: string;
  /** The deployment's mail address. Default `formatRunAddress(runId, domain)`. */
  agentAddress?: string;
  /** Optional `workflow-run` ref override. Default `refs/heads/main`. */
  workflowRunRef?: string;

  /**
   * The approval policy: an operator `ApprovalSet` the gate holds the probed
   * surface to, or `"approve-probed"` to approve exactly the probed surface.
   */
  approvals: ApprovalSet | "approve-probed";

  /** The deploy harness config. */
  config: HarnessConfig;
  /** Credential delivery for a credential-consuming fixture. */
  credentialCipher?: CredentialCipher;
};

/**
 * Handle returned by `deployWorkflowSourceForTest`. Carries the same fields as
 * `DeployWorkflowHandle` (so per-test assertion helpers are unchanged) plus the
 * frozen approve result and the deploy's public key.
 */
export type DeployWorkflowSourceForTestHandle = DeployWorkflowHandle & {
  approved: InstallAndApproveResult;
  publicKey: string;
};

/**
 * Deploy a workflow BY SOURCE-REF against the env's hub, mirroring
 * `source-workflow.e2e.test.ts`: bundle the entry module, seed it as a
 * `workflow`-kind source asset, install + probe + gate + freeze it against the
 * real DB, then emit the source-ref deploy frame and write the anchor
 * `workflow_run` row. Registers the resulting handle on the env so the Phase I
 * assertion helpers resolve it by `anchorRunId`.
 *
 * The caller owns the DB lifecycle (`createTestDb`) and seeds the
 * tenant/principal/definition asset in its own `beforeAll`, matching the e2e
 * pattern; this helper does not own the DB.
 */
// A single tool-provider row per tenant that the seeded inference credentials
// reference; `credential.providerId` needs a real provider row.
const TEST_INFERENCE_PROVIDER_PREFIX = "prov-test-inference-";

/**
 * Seed a tenant-owned credential for each distinct inference-source
 * `credentialId` referenced by the deploy (top-level `sources` and the deploy
 * `config`'s pool, which the hub also pins body sources from). The unified
 * pre-register deploy resolves each `credentialId` to material through the
 * credential table; a fixture source that references an unseeded id would fail
 * the deploy closed. The mock inference server ignores the secret, so a stable
 * per-id placeholder suffices. Idempotent (`onConflictDoNothing`) so a test that
 * deploys repeatedly does not double-insert.
 */
export async function seedInferenceCredentials(
  db: TestDb["db"],
  tenantId: string,
  sources: Record<string, InferenceSource[]>,
  config: HarnessConfig,
): Promise<void> {
  const credentialIds = new Set<string>();
  for (const chain of Object.values(sources)) {
    for (const source of chain) credentialIds.add(source.credentialId);
  }
  for (const source of config.sources) credentialIds.add(source.credentialId);
  if (credentialIds.size === 0) return;

  const providerId = `${TEST_INFERENCE_PROVIDER_PREFIX}${tenantId}`;
  await db
    .insert(provider)
    .values({
      id: providerId,
      tenantId,
      name: "test-inference-provider",
      plugin: "anthropic",
      // Material resolution pins each credential's origin to its provider's
      // API base URL and fails closed on a null one, so seed a concrete origin.
      apiBaseUrl: "https://api.anthropic.com",
    })
    .onConflictDoNothing();
  for (const credentialId of credentialIds) {
    await db
      .insert(credential)
      .values({
        id: credentialId,
        tenantId,
        providerId,
        name: credentialId,
        type: "api_key",
        secret: `${credentialId}-secret`,
        status: "active",
        principalId: null,
      })
      .onConflictDoNothing();
  }
}

/**
 * Deploy an approved definition the way the Hub's provisioned path does.
 * Write the deployment's rows, place its allocation on the sidecar that holds
 * `allocationTarget` through the allocation store, as the Hub adopts a probed
 * sidecar, and claim it under a reconciliation lease. Then deploy the frozen
 * bundle with `deployPreparedCodeSourcedWorkflow`. A deploy that succeeds is
 * marked ready and its queued dispatches requeued, as the reconciler does. The
 * harness writes the sidecar row itself, where a provisioner registers it,
 * takes the lease directly, where the reconciler claims the next due row, and
 * passes the in-memory approval and `config` where the reconciler rebuilds
 * them from the launch spec and the catalog, which the harness does not keep.
 */
export async function deployProvisionedForTest(
  env: DeployFlowEnv,
  args: {
    tenantId: string;
    anchorRunId: string;
    deploymentDomain: string;
    agentAddress: string;
    source: WorkflowDefinitionSource;
    entry: string;
    approved: InstallAndApproveResult;
    config: HarnessConfig;
    allocationTarget: { allocationId: string; generation: number };
    sourceAuthorityPrincipalId?: string;
    credentialCipher: CredentialCipher;
  },
): Promise<DeployWorkflowDefinitionResult> {
  const { approved, allocationTarget } = args;
  if (!approved.approval.ok) {
    throw new Error(
      `deployProvisionedForTest: ${args.anchorRunId} is not approved`,
    );
  }
  const approvedDefinition: ApprovedWorkflowDefinition = {
    ...approved,
    approval: approved.approval,
  };
  const sidecarId = env.hub.allocationSidecar(allocationTarget.allocationId);
  const sidecarToken =
    sidecarId === env.identity.primary.sidecarId
      ? env.identity.primary.token
      : env.identity.second.token;
  const principalId =
    args.sourceAuthorityPrincipalId ?? `prn_deployer-${args.tenantId}`;
  const leaseId = `lease-${args.anchorRunId}`;
  const allocationStore = createSidecarAllocationStore(env.db, {
    getSidecarInventory: env.hub.router.getSidecarInventory,
  });
  await env.db.transaction(async (tx) => {
    if (args.sourceAuthorityPrincipalId === undefined) {
      await tx
        .insert(principal)
        .values({
          id: principalId,
          tenantId: args.tenantId,
          kind: "user",
          refId: principalId,
          status: "active",
        })
        .onConflictDoNothing();
    }
    const createdAt = new Date();
    const connectDeadline = new Date(
      createdAt.getTime() + DEFAULT_WORKFLOW_CONNECT_TIMEOUT_MS,
    );
    const { maxDisconnectedMs } = await persistWorkflowDeployment(tx, {
      request: {
        tenantId: args.tenantId,
        anchorRunId: args.anchorRunId,
        deploymentDomain: args.deploymentDomain,
        source: args.source,
        entry: args.entry,
        sessionId: args.config.sessionId,
        sourceAuthorityPrincipalId: principalId,
        // The harness deploys `config` as given and keeps no catalog, so the
        // spec records its source ids in place of offering ids.
        sourceOfferingIds: args.config.sources.map((source) => source.id),
        defaultSourceOfferingId: args.config.defaultSource,
      },
      approved: approvedDefinition,
      deploymentAddress: args.agentAddress,
      defaultLifecyclePolicy: DEFAULT_WORKFLOW_LIFECYCLE_POLICY,
      launchSpecStore: createWorkflowRunLaunchSpecStore(env.db),
      createdAt,
      actingFor: null,
    });
    await tx
      .insert(sidecarTable)
      .values({
        id: sidecarId,
        tokenHashSha256: new Uint8Array(
          new Bun.CryptoHasher("sha256").update(sidecarToken).digest(),
        ),
        provisionerId: HARNESS_PROVISIONER_ID,
        provisionerApiVersion: 2,
        provisionerBindingFingerprint: HARNESS_PROVISIONER_FINGERPRINT,
        adapterManifestDigest: HARNESS_ADAPTER_MANIFEST_DIGEST,
      })
      .onConflictDoNothing();
    await allocationStore.createAdopted(
      {
        id: allocationTarget.allocationId,
        anchorRunId: args.anchorRunId,
        tenantId: args.tenantId,
        provisionerId: HARNESS_PROVISIONER_ID,
        provisionerApiVersion: 2,
        provisionerBindingFingerprint: HARNESS_PROVISIONER_FINGERPRINT,
        sidecarId,
        adapterManifestDigest: HARNESS_ADAPTER_MANIFEST_DIGEST,
        generation: allocationTarget.generation,
        connectDeadline,
        maxDisconnectedMs,
        now: createdAt,
      },
      tx,
    );
    // Stands in for the reconciler's claim, which writes the same lease
    // columns. `claimNextReconcilable` takes the next due row and cannot
    // target one allocation, so the harness takes the lease directly.
    await tx
      .update(sidecarAllocation)
      .set({
        reconciliationLeaseId: leaseId,
        reconciliationLeaseExpiresAt: new Date(createdAt.getTime() + 3_600_000),
      })
      .where(eq(sidecarAllocation.id, allocationTarget.allocationId));
  });
  let deployed: DeployWorkflowDefinitionResult;
  try {
    deployed = await env.preparedDeployer.deployPreparedCodeSourcedWorkflow({
      reconciliation: { leaseId, signal: new AbortController().signal },
      tenantId: args.tenantId,
      anchorRunId: args.anchorRunId,
      deploymentDomain: args.deploymentDomain,
      agentAddress: args.agentAddress,
      source: args.source,
      approved: approvedDefinition,
      config: args.config,
      allocationTarget,
      credentialCipher: args.credentialCipher,
    });
  } catch (error) {
    // The reconciler would retry or replace the copy; a test that expects
    // the deploy to fail only needs the lease gone.
    await env.db
      .update(sidecarAllocation)
      .set({ reconciliationLeaseId: null, reconciliationLeaseExpiresAt: null })
      .where(eq(sidecarAllocation.id, allocationTarget.allocationId));
    throw error;
  }
  const ready = await allocationStore.markConnectionReady({
    allocationId: allocationTarget.allocationId,
    generation: allocationTarget.generation,
    expectedLeaseId: leaseId,
    now: new Date(),
  });
  if (ready === null) {
    throw new Error(
      `deployProvisionedForTest: ${args.anchorRunId} lost its lease or left its initialization open`,
    );
  }
  await env.workflowDispatch.service.requeueForReadyAllocation(
    args.anchorRunId,
  );
  return deployed;
}

const HARNESS_PROVISIONER_ID = "deploy-flow-env";
const HARNESS_PROVISIONER_FINGERPRINT = "deploy-flow-env:1";
// The harness's sidecars load no adapter manifest, so they report the empty
// manifest's digest.
const HARNESS_ADAPTER_MANIFEST_DIGEST = await adapterManifestDigest(undefined);

export async function deployWorkflowSourceForTest(
  env: DeployFlowEnv,
  opts: DeployWorkflowSourceForTestOpts,
): Promise<DeployWorkflowSourceForTestHandle> {
  // Reap every tracked deployment whose run is already terminal before
  // standing up the new one: the new deploy proves the previous test is
  // done with those deployments, so their parked workflow-process children
  // (~330MB each) are dead weight. Fire-and-forget; see
  // `reapTerminalDeployments`.
  reapTerminalDeployments(env);

  const deploymentDomain = opts.deploymentDomain ?? DEFAULT_DEPLOYMENT_DOMAIN;
  const workflowRunRef = opts.workflowRunRef ?? DEFAULT_WORKFLOW_RUN_REF;
  const entry = opts.entry ?? DEFAULT_WORKFLOW_ENTRY;
  const agentAddress =
    opts.agentAddress ?? formatRunAddress(opts.anchorRunId, deploymentDomain);

  const hubPrincipal: WorkflowRunHubPrincipal = { kind: "hub" };
  const sourceAssetId = `ast_${opts.anchorRunId.replace(/[^a-zA-Z0-9]/g, "_")}_src`;
  const sourceRepoId: RepoId = { kind: "workflow", id: sourceAssetId };

  // Bundle the entry module to a self-contained `.mjs` in a throwaway scratch
  // dir, then seed it as raw source under the source asset. The scratch dir is
  // only needed for the Bun.build input, so it is removed once the bundle is in
  // hand.
  const scratchDir = await fs.promises.mkdtemp(
    path.join(os.tmpdir(), "source-fixture-"),
  );
  let workflowJs: string;
  try {
    workflowJs = await bundleWorkflowEntry(scratchDir, opts.entryModule);
  } finally {
    await fs.promises.rm(scratchDir, { recursive: true, force: true });
  }

  await env.hub.agentRepoStore.repoStore.initRepo(sourceRepoId);
  const writeResult = await env.hub.agentRepoStore.repoStore.writeTree(
    hubPrincipal,
    sourceRepoId,
    DEFAULT_ASSET_REF,
    {
      files: {
        "package.json": JSON.stringify({
          name: SOURCE_FIXTURE_PACKAGE_NAME,
          version: SOURCE_FIXTURE_PACKAGE_VERSION,
          interchange: {
            workflow: entry,
            ...(opts.loops !== undefined ? { loops: opts.loops } : {}),
            ...(opts.actions !== undefined ? { actions: opts.actions } : {}),
          },
        }),
        "workflow.mjs": workflowJs,
        ...opts.extraSourceFiles,
      },
      message: `deployWorkflowSourceForTest: seed source package for ${opts.anchorRunId}`,
    },
  );
  const commitSha = writeResult.commitSha;

  const source: WorkflowDefinitionAssetSource = {
    kind: "asset",
    assetId: sourceAssetId,
    package: { format: "source", commitSha },
  };

  // Deliver the source asset's git pack on the probe: the sidecar indexes it
  // and checks the pinned subtree out of it. The deploy resolves its own.
  const resolveAttachment = async (
    assetId: string,
  ): Promise<{ pack: Uint8Array; ref: string; commitSha: string }> => {
    if (assetId !== sourceAssetId) {
      throw new Error(
        `deployWorkflowSourceForTest: unexpected attachment request ${assetId}`,
      );
    }
    const tipSha = await env.hub.agentRepoStore.repoStore.resolveRef(
      hubPrincipal,
      sourceRepoId,
      DEFAULT_ASSET_REF,
    );
    if (tipSha === null) {
      throw new Error(
        "deployWorkflowSourceForTest: source asset has no commit",
      );
    }
    const { pack, ref } = await env.hub.agentRepoStore.repoStore.createPack(
      hubPrincipal,
      sourceRepoId,
      DEFAULT_ASSET_REF,
    );
    return { pack, ref, commitSha: tipSha };
  };

  const committed =
    await env.hub.agentRepoStore.repoStore.openCommittedReadsAtCommit(
      hubPrincipal,
      sourceRepoId,
      commitSha,
    );
  if (committed === null) {
    throw new Error(
      "deployWorkflowSourceForTest: could not open committed reads at commit",
    );
  }
  const reads = committedReadsToSourceTree(committed);

  const approvals =
    opts.approvals === "approve-probed"
      ? ({ kind: "approve-probed" } as const)
      : opts.approvals;

  const allocationTarget = await env.hub.prepareAllocationIdentity(
    opts.anchorRunId,
    agentAddress,
    opts.sidecarId,
  );
  const approved = await installAndApproveWorkflowDefinition({
    source,
    entry,
    assetId: opts.definitionAssetId,
    approvals,
    router: {
      sendProbe: (args) =>
        env.hub.router.sendProbeToAllocation(allocationTarget, args),
    },
    db: env.db,
    reads,
    registryName: "npmjs",
    registryConfig: { url: "https://registry.test" },
    resolveAttachment,
  });
  if (!approved.approval.ok) {
    throw new Error(
      `deployWorkflowSourceForTest: install/approve gate did not approve ` +
        `(reason: ${approved.approval.reason}): ${JSON.stringify(approved.approval)}\n` +
        env.sidecarDiagnostics(),
    );
  }

  const sources = buildInertProjectionStepSources({
    projection: approved.projection,
    config: opts.config,
    operatorApprovals: approved.approval.approvedSurface,
  });

  // Pre-register: every inference source references a registered credential by
  // id. Seed a tenant-owned credential per referenced credentialId so the deploy
  // resolves them into the unified material cell (the mock inference server
  // ignores the secret value). Idempotent across a test's repeated deploys.
  await seedInferenceCredentials(env.db, opts.tenantId, sources, opts.config);

  const deployResult = await deployProvisionedForTest(env, {
    tenantId: opts.tenantId,
    anchorRunId: opts.anchorRunId,
    deploymentDomain,
    agentAddress,
    source,
    entry,
    approved,
    config: opts.config,
    allocationTarget,
    ...(opts.sourceAuthorityPrincipalId !== undefined
      ? { sourceAuthorityPrincipalId: opts.sourceAuthorityPrincipalId }
      : {}),
    // The deploy resolves each pinned source's credentialId to material; the
    // seeded secrets are plaintext, so default to the noop cipher unless a test
    // supplies its own.
    credentialCipher: opts.credentialCipher ?? createNoopCredentialCipher(),
  });

  const workflowRunRepoId: RepoId = workflowRunRepoIdForAddress(agentAddress);
  const handle: DeploymentHandle = {
    anchorRunId: opts.anchorRunId,
    workflowDefinition: {
      id: approved.projection.id,
      triggers: [{ type: "mail", to: agentAddress }],
      steps: {},
      stepOrder: [...approved.projection.stepOrder],
    },
    workflowRunRepoId,
    workflowRunRef,
    mailAddress: agentAddress,
  };
  env.registerDeployment(handle);

  return {
    anchorRunId: opts.anchorRunId,
    workflowRunRepoId,
    workflowRunRef,
    mailAddress: agentAddress,
    approved,
    publicKey: deployResult.publicKey,
  };
}

/**
 * Resolve a deployment handle by id. Throws if no deployment has been
 * registered under that id so a typo or stale id surfaces as a loud
 * failure rather than a silent no-op.
 */
function requireDeployment(
  env: DeployFlowEnv,
  anchorRunId: string,
): DeploymentHandle {
  const handle = env.deployments.get(anchorRunId);
  if (handle === undefined) {
    throw new Error(
      `deploy-flow env: no deployment registered for ${anchorRunId}; call deployWorkflowSourceForTest or registerDeployment first`,
    );
  }
  return handle;
}

export type { WorkflowRunEvent };

// ---- Reaping completed deployments' workflow-process children ----
//
// A workflow-process child (~330MB of module graph) stays alive for the
// whole test file once its deployment's run completes: the sidecar keeps
// deployments deployed (warm) until an undeploy or the sidecar exits, and
// the fixture only tears the sidecar down in the file's afterAll. A file
// that deploys several workflows therefore accumulates one parked child
// per completed deployment, and the workflow lane's peak RSS is set by
// those parked children (e.g. child-workflow-roundtrip peaks at ~2.7GiB
// with six parked children where the single-deployment baseline is ~1GiB).
//
// The fixture reaps a completed deployment when a NEW deployment is
// registered. At that point every previously-completed deployment is
// provably done -- each test deploys its own workflow and no test
// re-triggers a completed deployment after a later deploy in the same file
// -- so killing its child is unobservable to test logic. When a read saw
// the anchor run itself end, the reap waits for the Hub to record that end
// and closes the history first, as production stops a copy before it
// undeploys it: an undeploy removes the copy's local history, so a history
// still open would leave the Hub waiting out its drain for tips no copy can
// report. A read also marks a deployment terminal when another of its runs
// ends, while its anchor stays live, as an onTrigger deployment's does
// between triggers; the reap then closes the history only if the anchor
// has already ended, and does not wait for it. Either way it then sends the
// production `agent.undeploy` frame. The reap is
// fire-and-forget so the next deploy is never delayed by it, and a failed
// close or undeploy leaves the child parked until teardown (the
// pre-existing behavior), so the reap is strictly best-effort. Its promise
// never rejects and says whether the copy was undeployed, so a history
// close can wait for it. Terminal marking happens only in the read helpers
// below (a run whose LAST event is terminal is by definition finished); an
// externally-registered handle that is never read is never reaped.
const terminalDeployments = new WeakMap<DeploymentHandle, boolean>();
// Deployments whose anchor run is the run a read saw end, so the Hub records
// the anchor's end and a reap can wait for it.
const endedAnchors = new WeakSet<DeploymentHandle>();
const reaps = new WeakMap<DeploymentHandle, Promise<boolean>>();

function reapTerminalDeployments(env: DeployFlowEnv): void {
  for (const handle of env.deployments.values()) {
    if (terminalDeployments.get(handle) !== true) continue;
    if (reaps.has(handle)) continue;
    reaps.set(handle, reapDeployment(env, handle));
  }
}

async function reapDeployment(
  env: DeployFlowEnv,
  handle: DeploymentHandle,
): Promise<boolean> {
  try {
    await env.closeDeploymentHistory(handle.anchorRunId, {
      waitForEnd: endedAnchors.has(handle),
    });
    await env.hub.router.sendAgentUndeploy(
      handle.mailAddress,
      "test fixture: deployment run complete; reaping parked child",
    );
    return true;
  } catch {
    // Best-effort: leave the child parked until teardown.
    return false;
  }
}

/**
 * Read every event under `runs/<runId>/events/` from the deployment's
 * workflow-run repo and return them in ascending `seq` order. Returns
 * an empty array when the run has not yet committed any events or the
 * repo has not yet been created. Delegates to the shared hub-side
 * `WorkflowRunReader` so the fixture and the REST route project the
 * substrate through one reader.
 */
export async function readWorkflowRunEvents(
  env: DeployFlowEnv,
  anchorRunId: string,
  runId: string,
): Promise<WorkflowRunEvent[]> {
  const handle = requireDeployment(env, anchorRunId);
  const reader = createWorkflowRunReader(env.hub.agentRepoStore.repoStore);
  const events = await reader.readRunEvents(
    handle.workflowRunRepoId,
    handle.workflowRunRef,
    runId,
  );
  // The log is seq-ordered, so a terminal last event means the run is
  // finished: no further event can follow it. Marking here lets tests that
  // poll for terminal state via this helper (instead of
  // `waitForWorkflowRunComplete`) still reap the deployment's parked child
  // at the next deploy.
  const last = events.at(-1);
  if (last !== undefined && classifyTerminalEvent(last.type).terminal) {
    terminalDeployments.set(handle, true);
    if (runId === anchorRunId) endedAnchors.add(handle);
  }
  return events;
}

/**
 * Options for `waitForWorkflowRunComplete`. Mirrors the shape of
 * `waitFor` so the helper composes the same diagnostic surface.
 */
export type WaitForWorkflowRunCompleteOpts = {
  /**
   * Bound on the wait. Omitted, the helper polls until the terminal event
   * lands and never throws; a caller that must distinguish "not terminal yet"
   * from a fault supplies it and discriminates on
   * `isWorkflowRunCompleteTimeout`.
   */
  timeoutMs?: number;
  diagnostics?: () => string;
};

/**
 * `code` marker on the error `waitForWorkflowRunComplete` throws when its
 * budget lapses with no terminal event on the log.
 */
export const WORKFLOW_RUN_COMPLETE_TIMEOUT_CODE =
  "workflow_run_complete_timeout";

/** The timeout `waitForWorkflowRunComplete` throws, carrying its marker. */
export interface WorkflowRunCompleteTimeout extends Error {
  readonly code: typeof WORKFLOW_RUN_COMPLETE_TIMEOUT_CODE;
}

/**
 * True only for that timeout. A caller that retries
 * `waitForWorkflowRunComplete` has to tell "no terminal event yet, read
 * again" apart from a real fault -- a substrate read error, a deployment the
 * fixture never registered -- so it can surface the fault instead of
 * retrying through it until its own budget lapses and reports a hang.
 *
 * Discriminate on this, never on the error's message. The message carries
 * interpolated diagnostics and exists to be read by a human, so matching it
 * would reclassify every fault as a timeout the first time it is reworded.
 */
export function isWorkflowRunCompleteTimeout(
  err: unknown,
): err is WorkflowRunCompleteTimeout {
  return (
    err instanceof Error &&
    hasCode(err) &&
    err.code === WORKFLOW_RUN_COMPLETE_TIMEOUT_CODE
  );
}

/**
 * Poll the deployment's workflow-run event log until the run's
 * terminal event lands. Returns the terminal event. Carries no deadline
 * unless the caller supplies `timeoutMs`.
 */
export async function waitForWorkflowRunComplete(
  env: DeployFlowEnv,
  anchorRunId: string,
  runId: string,
  opts: WaitForWorkflowRunCompleteOpts = {},
): Promise<WorkflowRunEvent> {
  const { timeoutMs, diagnostics } = opts;
  const registration = registerWait(
    `waitForWorkflowRunComplete(${anchorRunId}/${runId})`,
  );
  try {
    const start = Date.now();
    for (;;) {
      throwIfEnvTornDown(registration);
      const events = await readWorkflowRunEvents(env, anchorRunId, runId);
      const terminal = events.find(
        (e) => classifyTerminalEvent(e.type).terminal,
      );
      if (terminal !== undefined) {
        const handle = env.deployments.get(anchorRunId);
        if (handle !== undefined) {
          terminalDeployments.set(handle, true);
          if (runId === anchorRunId) endedAnchors.add(handle);
        }
        return terminal;
      }
      if (timeoutMs !== undefined && Date.now() - start > timeoutMs) {
        const diag = diagnostics?.();
        const ctx = diag ? `\n${diag}` : "";
        throw Object.assign(
          new Error(
            `waitForWorkflowRunComplete timed out after ${String(timeoutMs)}ms for ${anchorRunId}/${runId}${ctx}`,
          ),
          { code: WORKFLOW_RUN_COMPLETE_TIMEOUT_CODE },
        );
      }
      await new Promise((r) => setTimeout(r, 50));
    }
  } finally {
    deregisterWait(registration);
  }
}

/**
 * Options for `fireMailTrigger`. `messageId` defaults to a stable
 * synthesized id so the FIFO test can supply distinct ids per call
 * without colliding on the dedup index.
 */
export type FireMailTriggerOpts = {
  /** Ask the sidecar to acknowledge durable receipt to the Hub. */
  trackDelivery?: boolean;
  /**
   * RFC 2822 `Message-Id` of the synthesized mail. The fixture
   * supplies a stable default when omitted; the FIFO crash-replay
   * test overrides per call.
   */
  messageId?: string;
  /** Mail body (conversation text). Defaults to a placeholder. */
  content?: string;
  /** Sender address. Defaults to a test-stable user address. */
  from?: string;
  /**
   * Per-run grants delivered ahead of the trigger mail, mirroring the
   * production trigger route: the hub sends the run's `run.grants` frame
   * before the mail so the run's `runs/<runId>/grants.json` lands before
   * dispatch. Defaults to an empty set, which still materializes the file
   * -- every mail-born run carries a grants file, so the supervisor's
   * `onRunStart` barrier and a spawned child both resolve it rather than
   * failing closed on its absence.
   */
  grants?: WireGrantRule[];
  /**
   * Attachments MIME-encoded into the signed conversation message, exactly as
   * the production trigger route encodes them. Delivered to the deployed run
   * as non-text inbound content.
   */
  attachments?: MessageAttachment[];
  /**
   * RFC 2822 `In-Reply-To` header of the synthesized mail. Set it to a prior
   * message's `Message-Id` to thread this inbound onto an existing connector
   * conversation: the connector router treats the message as a continuation
   * when its `In-Reply-To` matches the thread's last message id and its
   * sender is a thread participant. Omitted (no header) by default, which
   * starts a fresh thread.
   */
  inReplyTo?: string;
  /**
   * RFC 2822 `References` header (a message-id chain) of the synthesized mail.
   * The connector router also treats an inbound from a thread participant as a
   * continuation when its `References` includes the thread root. Omitted (no
   * header) by default.
   */
  references?: string[];
  /**
   * RFC 2822 `Cc` recipients of the synthesized mail. A recipient that a
   * thread participant addresses becomes a participant that can continue the
   * thread. Omitted (no header) by default.
   */
  cc?: string[];
};

/**
 * `code` marker on the errors `fireMailTrigger` throws when the hub declines
 * to route the trigger at the target address -- `routeMail` returned false,
 * meaning the address had no live connection.
 */
export const MAIL_TRIGGER_UNROUTABLE_CODE = "mail_trigger_unroutable";

/** The unroutable-address failure `fireMailTrigger` throws, carrying its marker. */
export interface MailTriggerUnroutableError extends Error {
  readonly code: typeof MAIL_TRIGGER_UNROUTABLE_CODE;
}

/**
 * True only for that failure. A caller that re-fires a trigger across a
 * reconnect has to tell "the address is not routable yet, fire again" apart
 * from a real fault -- a signing failure, a malformed address -- so it can
 * surface the fault instead of re-firing through it until its own budget
 * lapses and reports a hang.
 *
 * Discriminate on this, never on the error's message. The message interpolates
 * the address and exists to be read by a human, so matching it would
 * reclassify every fault as unroutable the first time it is reworded.
 */
export function isMailTriggerUnroutableError(
  err: unknown,
): err is MailTriggerUnroutableError {
  return (
    err instanceof Error &&
    hasCode(err) &&
    err.code === MAIL_TRIGGER_UNROUTABLE_CODE
  );
}

/** The MIME From and authenticated sender `fireMailTrigger` uses by default. */
export const DEFAULT_MAIL_TRIGGER_FROM = "user@integration.interchange";

/**
 * One routed delivery of a trigger mail: the wire bytes, the authenticated
 * sender, and the run grants that ride ahead of it. `replayMail` routes it
 * again unchanged, which is a byte-identical redelivery.
 */
export type RoutedMail = {
  address: string;
  base64: string;
  authenticatedSender: string;
  messageId?: string;
  runGrants: {
    runId: string;
    stepGrants: WireGrantRule[];
    senderIdentities: { address: string; publicKey: string }[];
  };
};

/**
 * Construct a signed mail message and route it via the hub's
 * `routeMail` path -- the same surface the existing deploy-flow
 * integration test uses to fire a mail at the agent. Returns the
 * `Message-Id` the helper chose and the delivery key the supervisor files
 * the mail under (derived from the authenticated sender, which is the
 * From), so the caller can correlate the downstream `RunStarted` against
 * the message that triggered it. Also returns the routed delivery, so a
 * caller can redeliver the same bytes through `replayMail`.
 */
export async function fireMailTrigger(
  env: DeployFlowEnv,
  address: string,
  opts: FireMailTriggerOpts = {},
): Promise<{ messageId: string; deliveryKey: string; routed: RoutedMail }> {
  const messageId =
    opts.messageId ??
    `<wf-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}@integration.interchange>`;
  const content = opts.content ?? "Hello.";
  const from = opts.from ?? DEFAULT_MAIL_TRIGGER_FROM;

  const keyPair = await generateKeyPair();
  const crypto = createEd25519Crypto(keyPair);
  const headers: MessageHeaders = {
    from,
    to: [address],
    cc: opts.cc,
    date: new Date(),
    messageId,
    subject: undefined,
    inReplyTo: opts.inReplyTo,
    references: opts.references,
    mimeVersion: "1.0",
    interchangeType: "conversation.message",
    interchangeCorrelationId: undefined,
    interchangeTenantId: undefined,
    interchangeAgentId: undefined,
    interchangeSessionId: undefined,
    interchangeOfferingId: undefined,
    interchangeSchemaVersion: undefined,
    traceparent: undefined,
    tracestate: undefined,
  };
  const signedContent = assembleSignedContent({
    kind: "conversation",
    text: content,
    ...(opts.attachments && opts.attachments.length > 0
      ? { attachments: opts.attachments }
      : {}),
  });
  const signature = await createDetachedSignatureFromProvider(
    signedContent,
    crypto,
  );
  const rawMessage = assembleMessage(headers, signedContent, signature);
  const base64 = base64Encode(rawMessage);

  // Deliver the run's grants with the trigger mail. The runId is the local
  // part of the deployment's mail address (not the per-message Message-ID);
  // derive it through the same shared helper the production route and sidecar
  // use, so this fixture cannot mask a divergence by hand-picking the right
  // value.
  const runId = deriveWorkflowRunId(address);
  // Co-deliver the trigger signer's public key on the run's grants barrier,
  // exactly as production does: the HTTP trigger route resolves and co-delivers
  // the principal key, so the recipient caches the sender's key before the mail
  // arrives and the admission verdict is clean (valid signature + address
  // match). Without this, the recipient caches no key, the verdict is unknown,
  // and strict inbound enforcement rejects the trigger so the run never starts.
  // The identity address is the MIME From, which this fixture also reuses as the
  // authenticated sender on routeMail, so the from-match holds.
  const senderIdentities = [
    { address: from, publicKey: hexEncode(keyPair.publicKey) },
  ];

  // Route the trigger the way the production route does, stamping the
  // signed-under address as the authenticated sender. This fixture reuses
  // that same address as the MIME From, so it is not a From-independence
  // check.
  const routed: RoutedMail = {
    address,
    base64,
    authenticatedSender: from,
    ...(opts.trackDelivery ? { messageId } : {}),
    runGrants: { runId, stepGrants: opts.grants ?? [], senderIdentities },
  };
  await replayMail(env, routed);
  return {
    messageId,
    deliveryKey: await deriveDeliveryKey(from, messageId),
    routed,
  };
}

/**
 * Route a delivery through the hub's `routeMail`. `routeMail` sends the
 * `run.grants` frame ahead of the mail under one admission decision. Throws
 * the `MAIL_TRIGGER_UNROUTABLE_CODE` error when the address is not routable.
 */
export async function replayMail(
  env: DeployFlowEnv,
  routed: RoutedMail,
): Promise<void> {
  const delivered = await env.hub.router.routeMail(
    routed.address,
    routed.base64,
    routed.authenticatedSender,
    routed.messageId,
    routed.runGrants,
  );
  if (!delivered) {
    throw Object.assign(
      new Error(
        `routeMail returned false for ${routed.address}; address is not routable on the hub`,
      ),
      { code: MAIL_TRIGGER_UNROUTABLE_CODE },
    );
  }
}

/**
 * Deliver a workflow-run signal through the production hub →
 * sidecar → supervisor → workflow-process child pipeline. The hub
 * router's `sendSignalDeliver` ships a `signal.deliver` wire frame to
 * the sidecar holding the deployment; the sidecar's hub-link routes
 * the frame into the deployment's supervisor, which forwards a
 * `signal.deliver` control IPC payload to the workflow-process child.
 * The child commits the resulting `SignalReceived` event through its
 * own substrate -- the single writer of the workflow-run repo on the
 * sidecar side -- so the workflow-run pack-push pipeline that
 * propagates the commit to the hub never sees a concurrent writer at
 * the workflow-run ref. The host-side substrate write the previous
 * implementation performed is the race the wire path eliminates by
 * construction.
 *
 * The returned `signalId` is the value the producer minted; the
 * workflow-run state machine's `observedSignalIds` dedup key matches
 * against this value.
 */
export async function injectSignal(
  env: DeployFlowEnv,
  anchorRunId: string,
  runId: string,
  signalName: string,
  payload: unknown,
  correlationId?: string,
): Promise<{ signalId: string }> {
  const handle = requireDeployment(env, anchorRunId);
  const signalId = `sig_${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
  await env.hub.router.sendSignalDeliver({
    agentAddress: handle.mailAddress,
    runId,
    signalName,
    signalId,
    payload,
    ...(correlationId !== undefined ? { correlationId } : {}),
  });
  return { signalId };
}

/** Options for `initiateDrain`. */
export type InitiateDrainOpts = {
  /**
   * Wire `deadlineMs` carried on the drain control frame. Defaults
   * to the supervisor's own `DEFAULT_DRAIN_TIMEOUT_MS` (5_000) when
   * omitted, mirroring the production wiring's policy default.
   */
  deadlineMs?: number;
};

/**
 * Send a workflow-host drain control payload through the production
 * hub -> sidecar -> supervisor -> workflow-process child pipeline. The
 * hub router's `sendDrain` ships a `drain.deliver` wire frame to the
 * sidecar holding the deployment; the sidecar's hub-link routes the
 * frame into the deployment's supervisor, which forwards a `drain`
 * control IPC payload to the workflow-process child and arms one
 * `drainTimeout` accumulator per in-flight run. Cancel-mode in-flight
 * steps abort on the child side as the controller signal flips;
 * wait-mode steps continue. Each accumulator commits a signed
 * `CancelRequested{origin: "supervisor-drain"}` against the
 * workflow-run repo when the deadline expires.
 */
export function initiateDrain(
  env: DeployFlowEnv,
  anchorRunId: string,
  opts: InitiateDrainOpts = {},
): void {
  const handle = requireDeployment(env, anchorRunId);
  const deadlineMs = opts.deadlineMs ?? 5_000;
  env.hub.router.sendDrain({
    agentAddress: handle.mailAddress,
    deadlineMs,
  });
}

/**
 * Write a `processing/<receivedAt>-<deliveryKey>.json` entry directly
 * into the deployment's workflow-run repo, keyed by `authenticatedSender`
 * and `messageId`. The helper composes
 * `enqueueInbox` followed by `dequeueToProcessing` -- the same two
 * substrate primitives the supervisor uses on a normal mail trigger
 * fire -- so the resulting on-disk state is bit-identical to the
 * state a supervisor crash would leave behind after the dequeue
 * commit but before the matching `markConsumed`. The kind handler's
 * `validatePush` requires the inbox→processing transition to be
 * backed by a matching prior inbox entry, so any "direct" write
 * that bypassed the inbox would be rejected at the substrate
 * boundary; routing through the two primitives is the only honest
 * way to land the post-crash state.
 */
export async function simulateProcessingCrash(
  env: DeployFlowEnv,
  anchorRunId: string,
  address: string,
  messageId: string,
  authenticatedSender: string,
  receivedAt: number,
): Promise<void> {
  const handle = requireDeployment(env, anchorRunId);
  const principal: WorkflowRunHubPrincipal = { kind: "hub" };
  await enqueueInbox(
    env.hub.agentRepoStore.repoStore,
    principal,
    handle.workflowRunRepoId,
    {
      address,
      messageId,
      authenticatedSender,
      receivedAt,
    },
  );
  const dequeued = await dequeueToProcessing(
    env.hub.agentRepoStore.repoStore,
    principal,
    handle.workflowRunRepoId,
    address,
  );
  if (dequeued === null) {
    throw new Error(
      `simulateProcessingCrash: dequeueToProcessing returned null after enqueueInbox; inbox is unexpectedly empty for ${address}/${messageId}`,
    );
  }
}

/**
 * Enumerate the run ids present under `runs/` in the deployment's
 * workflow-run repo's `refs/heads/main`. Returns an empty array when
 * the repo has not been initialised yet (no on-disk repoDir, no ref,
 * or no `runs/` tree); a corrupt repo, a present-but-malformed tree,
 * or any other unexpected isomorphic-git error propagates so the
 * caller sees the failure rather than treating it as "no runs yet".
 */
export async function listRunIds(
  env: DeployFlowEnv,
  workflowRunRepoId: RepoId,
): Promise<string[]> {
  const reader = createWorkflowRunReader(env.hub.agentRepoStore.repoStore);
  return reader.listRunIds(workflowRunRepoId, DEFAULT_WORKFLOW_RUN_REF);
}

/**
 * Read every blob under a specific claim-check sub-directory of the
 * deployment's workflow-run repo, against `refs/heads/events` (the
 * workflow-run substrate's claim-check ref). Returns an empty array
 * when the repo, ref, address subtree, or chosen sub-directory has
 * not been initialised yet; other isomorphic-git failures propagate.
 */
export async function readClaimCheckDir(
  env: DeployFlowEnv,
  workflowRunRepoId: RepoId,
  address: string,
  subdir: "inbox" | "processing" | "consumed",
): Promise<{ filename: string; bytes: Uint8Array }[]> {
  let repoDir: string;
  try {
    repoDir = env.hub.agentRepoStore.repoStore.getRepoDir(workflowRunRepoId);
  } catch {
    return [];
  }
  let oid: string;
  try {
    oid = await git.resolveRef({
      fs,
      dir: repoDir,
      ref: "refs/heads/events",
    });
  } catch (cause) {
    if (
      cause instanceof git.Errors.NotFoundError ||
      (cause instanceof Error && /ENOENT|not found/i.test(cause.message))
    ) {
      return [];
    }
    throw cause;
  }
  const filepath = `addresses/${encodeURIComponent(address)}/${subdir}`;
  let tree: Awaited<ReturnType<typeof git.readTree>>;
  try {
    tree = await git.readTree({ fs, dir: repoDir, oid, filepath });
  } catch (cause) {
    if (cause instanceof git.Errors.NotFoundError) return [];
    throw cause;
  }
  const out: { filename: string; bytes: Uint8Array }[] = [];
  for (const entry of tree.tree) {
    if (entry.type !== "blob") continue;
    const blob = await git.readBlob({ fs, dir: repoDir, oid: entry.oid });
    out.push({ filename: entry.path, bytes: blob.blob });
  }
  return out;
}

/**
 * Poll until at least one run id is present under `runs/` and return
 * the first one found. Used by integration tests that don't know the runId
 * upfront because the supervisor mints it. Carries no deadline unless the
 * caller supplies `timeoutMs`.
 */
export async function waitForFirstRunId(
  env: DeployFlowEnv,
  workflowRunRepoId: RepoId,
  opts: { timeoutMs?: number; diagnostics?: () => string } = {},
): Promise<string> {
  const { timeoutMs, diagnostics } = opts;
  const registration = registerWait(
    `waitForFirstRunId(${workflowRunRepoId.id})`,
  );
  try {
    const start = Date.now();
    for (;;) {
      throwIfEnvTornDown(registration);
      const ids = await listRunIds(env, workflowRunRepoId);
      const first = ids[0];
      if (first !== undefined) return first;
      if (timeoutMs !== undefined && Date.now() - start > timeoutMs) {
        const diag = diagnostics?.();
        const ctx = diag ? `\n${diag}` : "";
        throw new Error(
          `waitForFirstRunId timed out after ${String(timeoutMs)}ms for ${workflowRunRepoId.id}${ctx}`,
        );
      }
      await new Promise((r) => setTimeout(r, 50));
    }
  } finally {
    deregisterWait(registration);
  }
}

// =========================================================================
// Hub-link disconnect / reconnect helpers
// =========================================================================
//
// These drive the sidecar's hub WebSocket through a drop and its automatic
// reconnect so a survival test can assert a deployed workflow keeps running
// across the reconnect. The in-process hub is normally lossless with no way
// to sever the link; `startHub` now captures every live server-side
// `WsHandle` (`env.hub.liveHandles`). The reconnect revalidates the sidecar's
// allocation identity and current generation before restoring its route.

/**
 * Force-close every live server-side hub WebSocket, severing the sidecar's
 * hub link. The sidecar's `hub-link` observes the close and begins its
 * `DEFAULT_RECONNECT_DELAY_MS` reconnect cycle. Throws if no handle is
 * live, so a test that expected an established link fails loudly rather
 * than dropping nothing.
 *
 * This is the raw drop, with no settle: it may sever the link while a
 * workflow-run pack push is mid-flight. The interrupted-pack regression
 * test wants exactly that; every survival test that must NOT race an
 * in-flight push should use `settleThenDrop` instead.
 */
export function dropHubLink(env: DeployFlowEnv): void {
  const handles = [...env.hub.liveHandles];
  if (handles.length === 0) {
    throw new Error(
      "dropHubLink: no live hub WebSocket handle to close; the sidecar link is not established",
    );
  }
  for (const handle of handles) {
    handle.close();
  }
}

/** Options for `waitForReconnect`. */
export type WaitForReconnectOpts = {
  /**
   * Ceiling on the reconnect wait. Omitted, the helper waits for the address
   * to return to the routing index however long that takes.
   */
  timeoutMs?: number;
};

/**
 * Poll until `address` is routable on the hub again. A deployment address can
 * only re-enter the hub's routing index after its reconnect passes durable
 * identity revalidation and the current allocation-generation fence, so
 * "routable again" is a sound proxy for completed reconnect registration.
 *
 * Returns nothing, and deliberately does not report how long the wait took.
 * Which delay the sidecar cycled through is pinned at the seam that receives
 * it, so an elapsed figure from here would be evidence of nothing a caller
 * may assert on -- reporting one would only invite a caller to bound it.
 */
export async function waitForReconnect(
  env: DeployFlowEnv,
  address: string,
  opts: WaitForReconnectOpts = {},
): Promise<void> {
  const registration = registerWait(`waitForReconnect(${address})`);
  try {
    await waitFor(
      () => env.hub.router.getRoutableAddresses().includes(address),
      {
        ...(opts.timeoutMs !== undefined ? { timeoutMs: opts.timeoutMs } : {}),
        diagnostics: env.sidecarDiagnostics,
      },
    );
  } finally {
    deregisterWait(registration);
  }
}

/** Options for `settleThenDrop`. */
export type SettleThenDropOpts = {
  /**
   * Length of the no-new-pack quiet window that must elapse before the drop
   * fires. Defaults to `500`. The helper waits until no workflow-run pack
   * has been accepted for this long, treating that as the pack-push pipeline
   * having drained.
   */
  quietMs?: number;
  /**
   * Ceiling on the settle wait. Omitted, the helper waits for the quiet
   * window however long the pack stream takes to reach it. Supplied, it
   * throws instead of dropping into an in-flight push once the ceiling
   * passes.
   */
  timeoutMs?: number;
};

/**
 * Wait for the workflow-run pack-push pipeline to go quiet, then drop the
 * hub link. "Quiet" is `quietMs` with no newly-accepted workflow-run pack
 * (`env.hub.workflowRunPackReceipts`), which is the hub-side, cross-process
 * proxy for the sidecar's pack-push pipeline having drained
 * (`flushWorkflowRunPushes` / `notifySettled` live inside the sidecar
 * subprocess and cannot be awaited from the harness process). This is the
 * default drop for survival tests: it guarantees no pack push is mid-flight
 * when the link is severed, so the test exercises reconnect survival rather
 * than an interrupted pack. Use the raw `dropHubLink` when an interrupted
 * push is the thing under test.
 *
 * `address` is accepted for symmetry with the other reconnect helpers and
 * to document which deployment the drop targets; the quiescence signal is
 * hub-wide, and in the single-deployment survival tests the sidecar holds
 * exactly one link, so a hub-wide quiet window is equivalent to a
 * per-deployment one.
 */
export async function settleThenDrop(
  env: DeployFlowEnv,
  address: string,
  opts: SettleThenDropOpts = {},
): Promise<void> {
  const quietMs = opts.quietMs ?? 500;
  const { timeoutMs } = opts;
  const registration = registerWait(`settleThenDrop(${address})`);
  try {
    const start = Date.now();
    let lastCount = env.hub.workflowRunPackReceipts.count;
    let lastChange = Date.now();
    for (;;) {
      throwIfEnvTornDown(registration);
      const current = env.hub.workflowRunPackReceipts.count;
      if (current !== lastCount) {
        lastCount = current;
        lastChange = Date.now();
      }
      if (Date.now() - lastChange >= quietMs) break;
      if (timeoutMs !== undefined && Date.now() - start > timeoutMs) {
        throw new Error(
          `settleThenDrop: workflow-run pack stream did not go quiet for ${String(quietMs)}ms within ${String(timeoutMs)}ms for ${address}` +
            `\n${env.sidecarDiagnostics()}`,
        );
      }
      await new Promise((r) => setTimeout(r, 50));
    }
  } finally {
    deregisterWait(registration);
  }
  dropHubLink(env);
}

/**
 * Wait for the workflow-run pack-push pipeline to go quiet (the same
 * quiescence signal `settleThenDrop` uses) WITHOUT dropping the hub link.
 * Used before a mid-run child SIGKILL so no pack push is mid-flight when
 * the child dies -- killing mid-push risks stranding pack state and
 * flaking the respawn. "Quiet" is `quietMs` with no newly-accepted
 * workflow-run pack (`env.hub.workflowRunPackReceipts`). Carries no deadline
 * unless the caller supplies `timeoutMs`.
 */
export async function settleWorkflowRunPacks(
  env: DeployFlowEnv,
  opts: { quietMs?: number; timeoutMs?: number } = {},
): Promise<void> {
  const quietMs = opts.quietMs ?? 500;
  const { timeoutMs } = opts;
  const registration = registerWait(
    `settleWorkflowRunPacks(quietMs=${String(quietMs)})`,
  );
  try {
    const start = Date.now();
    let lastCount = env.hub.workflowRunPackReceipts.count;
    let lastChange = Date.now();
    for (;;) {
      throwIfEnvTornDown(registration);
      const current = env.hub.workflowRunPackReceipts.count;
      if (current !== lastCount) {
        lastCount = current;
        lastChange = Date.now();
      }
      if (Date.now() - lastChange >= quietMs) return;
      if (timeoutMs !== undefined && Date.now() - start > timeoutMs) {
        throw new Error(
          `settleWorkflowRunPacks: pack stream did not go quiet for ${String(quietMs)}ms within ${String(timeoutMs)}ms\n${env.sidecarDiagnostics()}`,
        );
      }
      await new Promise((r) => setTimeout(r, 50));
    }
  } finally {
    deregisterWait(registration);
  }
}

/**
 * Enumerate the live workflow-process child pids under the sidecar
 * subprocess. The supervisor spawns each child by launching the sidecar's
 * `bin/workflow-child` bun binary; the child is a descendant of the
 * sidecar (`env.sidecar.proc.pid`), identified by `bin/workflow-child` in
 * its argv. The process tree is walked transitively (the sidecar itself is
 * a `bun run` process, so depth is not assumed).
 *
 * Non-throwing by design: returns `[]` when no child is up -- during the
 * respawn backoff gap there is legitimately none, so a poll can watch a
 * child appear or disappear without an empty result being an error.
 */
export function listWorkflowHostChildren(env: DeployFlowEnv): number[] {
  const sidecarPid = env.sidecar.proc.pid;
  if (sidecarPid === undefined) return [];
  // `-o args=` gives the full argv (including the script path) on both
  // darwin and linux; `command`/`comm` are darwin-only / truncated.
  const result = Bun.spawnSync(["ps", "-A", "-o", "pid=,ppid=,args="]);
  const text = new TextDecoder().decode(result.stdout);
  const childrenOf = new Map<number, number[]>();
  const argsOf = new Map<number, string>();
  for (const line of text.split("\n")) {
    const match = /^\s*(\d+)\s+(\d+)\s+(.+)$/.exec(line);
    if (match === null) continue;
    const [, pidStr, ppidStr, args] = match;
    if (pidStr === undefined || ppidStr === undefined || args === undefined) {
      continue;
    }
    const pid = Number.parseInt(pidStr, 10);
    const ppid = Number.parseInt(ppidStr, 10);
    argsOf.set(pid, args);
    const siblings = childrenOf.get(ppid) ?? [];
    siblings.push(pid);
    childrenOf.set(ppid, siblings);
  }
  const found: number[] = [];
  const seen = new Set<number>();
  const queue = [sidecarPid];
  while (queue.length > 0) {
    const current = queue.shift();
    if (current === undefined || seen.has(current)) continue;
    seen.add(current);
    for (const child of childrenOf.get(current) ?? []) {
      queue.push(child);
      const args = argsOf.get(child) ?? "";
      // `workflow-probe-child` does not contain the `workflow-child`
      // substring, but exclude it explicitly so an argv layout change
      // cannot silently target the probe.
      if (
        args.includes("bin/workflow-child") &&
        !args.includes("workflow-probe-child")
      ) {
        found.push(child);
      }
    }
  }
  return found;
}

/**
 * SIGKILL every live workflow-process child under the sidecar and return
 * the killed pids. Throws if none is found: the caller kills a running
 * child on purpose, so a mis-discovery must fail loudly rather than
 * silently no-op. The sidecar process itself is left untouched -- only its
 * child dies, so the in-process supervisor's respawn (not a sidecar
 * restart) is what recovers the deployment.
 */
export function killWorkflowHostChild(env: DeployFlowEnv): number[] {
  const pids = listWorkflowHostChildren(env);
  if (pids.length === 0) {
    throw new Error(
      `killWorkflowHostChild: no live workflow-process child under sidecar pid ${String(env.sidecar.proc.pid)}\n${env.sidecarDiagnostics()}`,
    );
  }
  for (const pid of pids) process.kill(pid, "SIGKILL");
  return pids;
}
