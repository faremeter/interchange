// Mail-handling edge-case integration test.
//
// Coverage for mail-flow corner cases. The supervisor's
// `deriveMessageId` derivation is the load-bearing identity the
// FIFO inbox, dedup index, and run-id mint all depend on. The
// existing FIFO test pins the happy path on well-formed RFC 2822
// Message-Id headers; this file pins three documented-but-untested
// shapes:
//
// 1. Mail with NO `Message-Id:` header at all. The parser returns
//    `null` and `deriveMessageId` falls back to `sha256(rawMessage)`.
//    Two byte-identical mails therefore mint the same runId, which
//    triggers the substrate's claim-check dedup invariant
//    (`claim_check_already_consumed` after the first run terminates,
//    or `claim_check_already_processing` / `claim_check_already_inbox`
//    if the duplicate arrives sooner). The supervisor's
//    `onMailMessage` catches the error and logs it; the duplicate
//    is dropped silently on the floor.
//
// 2. Mail with a malformed `Message-Id:` header (here: no closing
//    angle bracket -- `Message-Id: <invalid`). The parser does NOT
//    validate the angle-bracket shape -- it returns the trimmed
//    suffix-after-colon verbatim. So the messageId is `<invalid` and
//    the run materialises with that runId. This is the documented
//    contract; if it changes, this test is the regression signal.
//
// 3. Two mails with the same `Message-Id` header. The substrate's
//    dedup catches the duplicate via the same path as case 1; the
//    first run materialises, the second is dropped at the
//    `enqueueInbox` boundary with one of the
//    `claim_check_already_*` errors. The supervisor's
//    `onMailMessage` `.catch` callback logs and continues; nothing
//    fires `trigger.fire` for the duplicate.
//
// 4. Two senders with the same `Message-Id` header. The delivery key
//    scopes de-duplication to the authenticated sender, so both mails
//    reach the run. A byte-identical redelivery from one of the
//    senders is still deduped.
//
// The supervisor's mail-flow path:
//   onMailMessage -> deriveMessageId -> enqueueInbox -> dispatch loop
// The supervisor files each mail under the delivery key derived from the
// authenticated sender and the messageId. The workflow-process child
// commits that key as `RunStarted.consumedDeliveryKey` to the run's
// events log, so the test can correlate observed runs back to the bytes
// that triggered them.
//
// The fixture's existing `fireMailTrigger` uses `assembleMessage`,
// which validates Message-Id shape -- it would reject case 2's
// `<invalid` value before we ever exercise the supervisor's parser.
// This file constructs raw mail bytes by hand to bypass the
// fixture-side validator and exercise the supervisor's parser
// directly. The hub's `routeMail` takes a base64 string and the
// sidecar's hub-link decodes it back into the `Uint8Array` the
// supervisor's `onMailMessage` consumes; the wire transport
// preserves bytes verbatim.

import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  test,
} from "bun:test";

import { base64Encode, deriveWorkflowRunId, hexEncode } from "@intx/types";
import { deriveDeliveryKey } from "@intx/types/message-id";
import type {
  HarnessConfig,
  InferenceSource,
} from "@intx/types/inference-config";
import { createApprovalSet, type ApprovalSet } from "@intx/workflow-deploy";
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
import type { RepoId, WorkflowRunEvent } from "@intx/hub-sessions";
import { formatRunAddress } from "@intx/types/agent-address";

import {
  deployWorkflowSourceForTest,
  dropHubLink,
  fireMailTrigger,
  listRunIds,
  readClaimCheckDir,
  readWorkflowRunEvents,
  replayMail,
  startDeployFlowEnv,
  waitFor,
  waitForReconnect,
  waitForWorkflowRunComplete,
  type DeployFlowEnv,
} from "../hub-agent/lib/deploy-flow-env";
import { onTriggerBodyEntry } from "./fixtures/on-trigger-body";
import { singleStepAgentEntry } from "./fixtures/single-step-agent";

const DEPLOYMENT_DOMAIN = "integration.interchange";
const STEP_ID = "edgeStep";
const SECTION_ID = "section";
const EDGE_SENDER = "edge@integration.interchange";

const NO_HEADER_DEPLOYMENT_ID = "run_mail-edge-no-header-1";
const MALFORMED_DEPLOYMENT_ID = "run_mail-edge-malformed-1";
const DUPLICATE_DEPLOYMENT_ID = "run_mail-edge-duplicate-1";
const CROSS_SENDER_DEPLOYMENT_ID = "run_mail-edge-cross-sender-1";
const CONNECTED_WINDOW_DEPLOYMENT_ID = "run_mail-edge-connected-window-1";

// The definition's own tenant, the caller principal that creates the
// definition assets, and the `workflow`-kind assets the frozen
// definitions project over (one per deployed anchor run id). The
// install/approve freeze and the anchor `workflow_run` insert both write
// against these, so they must exist in the real DB before each deploy runs.
const TENANT_ID = "tnt_mail_edge_cases";
const CALLER_PRINCIPAL_ID = "prn_mail_edge_cases";
const DEFINITION_ASSET_IDS: Record<string, string> = {
  [NO_HEADER_DEPLOYMENT_ID]: "ast_mail_edge_no_header_wf",
  [MALFORMED_DEPLOYMENT_ID]: "ast_mail_edge_malformed_wf",
  [DUPLICATE_DEPLOYMENT_ID]: "ast_mail_edge_duplicate_wf",
  [CROSS_SENDER_DEPLOYMENT_ID]: "ast_mail_edge_cross_sender_wf",
  [CONNECTED_WINDOW_DEPLOYMENT_ID]: "ast_mail_edge_connected_window_wf",
};

let env: DeployFlowEnv;
let h: TestDb;

beforeAll(async () => {
  if (!harnessDbEnvAvailable()) return;
  h = await createTestDb();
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
  for (const [anchorRunId, definitionAssetId] of Object.entries(
    DEFINITION_ASSET_IDS,
  )) {
    await seedAsset(h.db, {
      id: definitionAssetId,
      tenantId: TENANT_ID,
      kind: "workflow",
      name: `mail-edge-cases-wf-${anchorRunId}`,
      creatorPrincipalId: CALLER_PRINCIPAL_ID,
    });
  }
});

afterAll(async () => {
  if (h !== undefined) await h.close();
});

beforeEach(async () => {
  if (!harnessDbEnvAvailable()) return;
  env = await startDeployFlowEnv();
});

afterEach(async () => {
  if (env !== undefined) await env.teardown();
});

describe.skipIf(!harnessDbEnvAvailable())("mail-handling edge cases", () => {
  test("sidecar registers with hub", () => {
    expect(env.hub.router.getConnectedSidecars()).toContain(
      env.identity.primary.sidecarId,
    );
  });

  test("mail with no Message-Id header derives a sha256-of-bytes messageId; identical bytes collide", async () => {
    const ctx = await deployEdgeWorkflow(env, NO_HEADER_DEPLOYMENT_ID);

    // Construct two byte-identical raw mails with NO Message-Id header.
    // The supervisor's parser walks for a `message-id:` line
    // case-insensitively; without one, `parseMessageIdHeader` returns
    // null and `deriveMessageId` falls back to `sha256(rawMessage)`.
    // Under the stable-runId model the runId is the deployment address,
    // but the messageId (used for claim-check dedup) is still sha256.
    const raw = buildMinimalMail({
      from: EDGE_SENDER,
      to: ctx.deploymentMailAddress,
      includeMessageIdHeader: false,
      body: "no-header edge case body",
    });

    const messageId = await sha256Hex(raw);
    const deliveryKey = await deriveDeliveryKey(EDGE_SENDER, messageId);
    const runId = deriveWorkflowRunId(ctx.deploymentMailAddress);

    // Fire the first mail; the supervisor should start a run with
    // runId === deployment address. Wait for `RunStarted` to land.
    await routeRaw(env, ctx.deploymentMailAddress, raw);
    await waitForWorkflowRunComplete(env, NO_HEADER_DEPLOYMENT_ID, runId, {
      diagnostics: env.sidecarDiagnostics,
    });

    // Verify the canonical chain materialised and the
    // `consumedDeliveryKey` on `RunStarted` is the key of the sha256
    // messageId.
    const events = await readWorkflowRunEvents(
      env,
      NO_HEADER_DEPLOYMENT_ID,
      runId,
    );
    const types = events.map((e) => e.type);
    expect(types).toContain("RunStarted");
    expect(types).toContain("RunCompleted");
    const started = events.find((e) => e.type === "RunStarted");
    if (started === undefined) throw new Error("unreachable");
    expect(started.body["consumedDeliveryKey"]).toBe(deliveryKey);

    // Fire a second byte-identical mail. The supervisor's
    // `deriveMessageId` derives the same sha256 hash; the
    // claim-check substrate sees the messageId is already in
    // `consumed/` (or `processing/`, depending on timing), so
    // `enqueueInbox` returns an `already-present` outcome. The
    // supervisor acknowledges it (the bytes are durably on disk) but
    // dispatches no second run -- the duplicate is deduped.
    //
    // We pin the documented behavior: the duplicate must NOT
    // produce a second run. Wait for the supervisor's
    // `markConsumed` to land on the first run (which happens
    // strictly after the run's terminal event observation above),
    // then read consumed/ for a baseline.
    const consumedBefore = await waitForConsumedFilename(
      env,
      ctx.workflowRunRepoId,
      ctx.deploymentMailAddress,
      `${deliveryKey}.json`,
    );
    const consumedIdentities = consumedBefore
      .map((e) => /^(.+)\.json$/.exec(e.filename)?.[1])
      .filter((v): v is string => v !== undefined);
    expect(consumedIdentities).toContain(deliveryKey);

    // Snapshot the sidecar diagnostics buffer before firing the
    // duplicate so the log-substring wait below can scope its match
    // to events that arrive AFTER the second routeRaw call.
    const diagBeforeDuplicate = env.sidecarDiagnostics();
    await routeRaw(env, ctx.deploymentMailAddress, raw);

    // The duplicate must produce the supervisor's `already durably
    // present` log line carrying one of the already-present reasons.
    // This is the positive signal the test pins instead of sleeping a
    // fixed beat and re-reading the substrate.
    await waitFor(
      () => {
        const fresh = env
          .sidecarDiagnostics()
          .slice(diagBeforeDuplicate.length);
        return /already durably present/.test(fresh);
      },
      { diagnostics: env.sidecarDiagnostics },
    );

    const consumedAfter = await readClaimCheckDir(
      env,
      ctx.workflowRunRepoId,
      ctx.deploymentMailAddress,
      "consumed",
    );
    // Same set; the duplicate did not add a new consumed entry.
    expect(consumedAfter.length).toBe(consumedBefore.length);

    const runIdsAfter = await listRunIds(env, ctx.workflowRunRepoId);
    // Exactly one run for the deployment address; no synthetic second
    // run-id materialised.
    expect(runIdsAfter.filter((r) => r === runId).length).toBe(1);
  }, 60_000);

  test("mail with malformed Message-Id (no closing bracket) mints the raw value as messageId", async () => {
    const ctx = await deployEdgeWorkflow(env, MALFORMED_DEPLOYMENT_ID);

    // Construct a mail with a malformed Message-Id header. The
    // parser does NOT validate angle-bracket shape; it returns the
    // trimmed suffix after `Message-Id:`. So `<invalid` becomes
    // the messageId verbatim.  Under the stable-runId model the
    // runId is the deployment address, but the messageId is still
    // the parsed header value.
    const malformedMessageId = "<invalid";
    const raw = buildMinimalMail({
      from: EDGE_SENDER,
      to: ctx.deploymentMailAddress,
      includeMessageIdHeader: true,
      messageId: malformedMessageId,
      body: "malformed message-id edge case body",
    });

    const runId = deriveWorkflowRunId(ctx.deploymentMailAddress);

    await routeRaw(env, ctx.deploymentMailAddress, raw);

    await waitForWorkflowRunComplete(env, MALFORMED_DEPLOYMENT_ID, runId, {
      diagnostics: env.sidecarDiagnostics,
    });

    const events = await readWorkflowRunEvents(
      env,
      MALFORMED_DEPLOYMENT_ID,
      runId,
    );
    const started = events.find((e) => e.type === "RunStarted");
    if (started === undefined) {
      throw new Error(`malformed edge: run ${runId} has no RunStarted`);
    }
    expect(started.body["consumedDeliveryKey"]).toBe(
      await deriveDeliveryKey(EDGE_SENDER, malformedMessageId),
    );
    const types = events.map((e) => e.type);
    expect(types).toContain("RunCompleted");
  }, 60_000);

  test("two mails with the same Message-Id: first runs, second is deduped on the substrate boundary", async () => {
    const ctx = await deployEdgeWorkflow(env, DUPLICATE_DEPLOYMENT_ID);

    const messageId = "<dup-edge-1@integration.interchange>";
    const raw1 = buildMinimalMail({
      from: EDGE_SENDER,
      to: ctx.deploymentMailAddress,
      includeMessageIdHeader: true,
      messageId,
      body: "duplicate edge case body — first send",
    });
    // Byte-distinct second mail with the SAME Message-Id header from the
    // same sender. The substrate's dedup is keyed on the delivery key
    // (sender and messageId), not on full-bytes hash, so the second mail
    // collides on the index regardless of body differences.
    const raw2 = buildMinimalMail({
      from: EDGE_SENDER,
      to: ctx.deploymentMailAddress,
      includeMessageIdHeader: true,
      messageId,
      body: "duplicate edge case body — second send (different body)",
    });

    const runId = deriveWorkflowRunId(ctx.deploymentMailAddress);

    await routeRaw(env, ctx.deploymentMailAddress, raw1);
    await waitForWorkflowRunComplete(env, DUPLICATE_DEPLOYMENT_ID, runId, {
      diagnostics: env.sidecarDiagnostics,
    });

    // First run materialised under runs/<runId>/. The supervisor's
    // `markConsumed` lands strictly after the terminal observation
    // above; wait for the dedup entry to surface so the duplicate
    // collides on the consumed/ branch rather than the processing/
    // or inbox branch (the test pins documented behavior; we want a
    // stable error class to assert against).
    const deliveryKey = await deriveDeliveryKey(EDGE_SENDER, messageId);
    const consumedBefore = await waitForConsumedFilename(
      env,
      ctx.workflowRunRepoId,
      ctx.deploymentMailAddress,
      `${deliveryKey}.json`,
    );
    const consumedNamesBefore = new Set(consumedBefore.map((e) => e.filename));
    expect(consumedNamesBefore).toContain(`${deliveryKey}.json`);

    // Fire the duplicate. The supervisor's `enqueueInbox` returns an
    // `already-present` outcome (reason `consumed`); `onMailMessage`
    // acknowledges it without dispatching a run. The dedup index stays
    // at one entry; no second run materialises.
    const diagBeforeDuplicate = env.sidecarDiagnostics();
    await routeRaw(env, ctx.deploymentMailAddress, raw2);

    // Wait for the supervisor's `already durably present` log line
    // carrying the already-present reason; pinning on the positive log
    // signal beats sleeping a fixed beat and re-reading the substrate
    // hoping nothing changed.
    await waitFor(
      () => {
        const fresh = env
          .sidecarDiagnostics()
          .slice(diagBeforeDuplicate.length);
        return /already durably present/.test(fresh);
      },
      { diagnostics: env.sidecarDiagnostics },
    );

    const consumedAfter = await readClaimCheckDir(
      env,
      ctx.workflowRunRepoId,
      ctx.deploymentMailAddress,
      "consumed",
    );
    expect(consumedAfter.length).toBe(consumedBefore.length);

    const inboxAfter = await readClaimCheckDir(
      env,
      ctx.workflowRunRepoId,
      ctx.deploymentMailAddress,
      "inbox",
    );
    expect(inboxAfter).toEqual([]);
    const processingAfter = await readClaimCheckDir(
      env,
      ctx.workflowRunRepoId,
      ctx.deploymentMailAddress,
      "processing",
    );
    expect(processingAfter).toEqual([]);

    const runIds = await listRunIds(env, ctx.workflowRunRepoId);
    // Under the stable-runId model the runId is the deployment address.
    expect(runIds.filter((r) => r === runId).length).toBe(1);
  }, 60_000);

  test("two senders with the same Message-Id both reach the run; one sender's byte-identical redelivery is deduped", async () => {
    const ctx = await deployEdgeWorkflow(
      env,
      CROSS_SENDER_DEPLOYMENT_ID,
      "onTrigger",
    );

    const messageId = "<cross-sender-1@integration.interchange>";
    const senderA = "alice@integration.interchange";
    const senderB = "bob@integration.interchange";
    const keyA = await deriveDeliveryKey(senderA, messageId);
    const keyB = await deriveDeliveryKey(senderB, messageId);
    expect(keyB).not.toBe(keyA);
    const runId = deriveWorkflowRunId(ctx.deploymentMailAddress);

    const fromA = await fireMailTrigger(env, ctx.deploymentMailAddress, {
      from: senderA,
      messageId,
      content: "cross-sender edge case body from A",
    });
    expect(fromA.deliveryKey).toBe(keyA);
    await waitForConsumedFilename(
      env,
      ctx.workflowRunRepoId,
      ctx.deploymentMailAddress,
      `${keyA}.json`,
    );

    const fromB = await fireMailTrigger(env, ctx.deploymentMailAddress, {
      from: senderB,
      messageId,
      content: "cross-sender edge case body from B",
    });
    expect(fromB.deliveryKey).toBe(keyB);
    const consumedBefore = await waitForConsumedFilename(
      env,
      ctx.workflowRunRepoId,
      ctx.deploymentMailAddress,
      `${keyB}.json`,
    );

    // The run id is stable per deployment, so both mails reach the same run.
    // A's mail started it; the onTrigger section parked on its input after
    // the body of A's mail, so B's mail resumed it as a `signal.deliver`
    // whose signalId is B's delivery key. A Message-ID-only identity would
    // have deduped B, and no signal for it would exist.
    let events: WorkflowRunEvent[] = [];
    await waitFor(
      async () => {
        events = await readWorkflowRunEvents(
          env,
          CROSS_SENDER_DEPLOYMENT_ID,
          runId,
        );
        return events.some(
          (e) => e.type === "SignalReceived" && e.body["signalId"] === keyB,
        );
      },
      { diagnostics: env.sidecarDiagnostics },
    );
    expect(
      events
        .filter((e) => e.type === "RunStarted")
        .map((e) => e.body["consumedDeliveryKey"]),
    ).toEqual([keyA]);
    expect(
      events.some(
        (e) =>
          e.type === "RunCompleted" ||
          e.type === "RunFailed" ||
          e.type === "RunCancelled",
      ),
    ).toBe(false);

    // Redeliver A's mail byte-identically, with the same authenticated
    // sender. Its delivery key is already consumed, so the supervisor
    // acknowledges it without a new dispatch. The log line names the
    // parsed messageId, which both senders share; the unchanged consumed
    // set below shows that no new delivery key was filed.
    const diagBeforeReplay = env.sidecarDiagnostics();
    await replayMail(env, fromA.routed);
    await waitFor(
      () => {
        // The logger quotes and colors the interpolated messageId, so match
        // the line on its two parts rather than on one exact string.
        const fresh = env.sidecarDiagnostics().slice(diagBeforeReplay.length);
        return fresh
          .split("\n")
          .some(
            (line) =>
              line.includes(messageId) &&
              line.includes("already durably present"),
          );
      },
      { diagnostics: env.sidecarDiagnostics },
    );

    const consumedAfter = await readClaimCheckDir(
      env,
      ctx.workflowRunRepoId,
      ctx.deploymentMailAddress,
      "consumed",
    );
    expect(new Set(consumedAfter.map((e) => e.filename))).toEqual(
      new Set(consumedBefore.map((e) => e.filename)),
    );
    expect(
      await readClaimCheckDir(
        env,
        ctx.workflowRunRepoId,
        ctx.deploymentMailAddress,
        "inbox",
      ),
    ).toEqual([]);
    expect(
      await readClaimCheckDir(
        env,
        ctx.workflowRunRepoId,
        ctx.deploymentMailAddress,
        "processing",
      ),
    ).toEqual([]);
  }, 60_000);

  test("mail into a connected window that drops before the ack survives reconnect and is processed exactly once", async () => {
    // The connected-window mail-loss gap, end to end against a real sidecar
    // subprocess over a real socket. A `mail.inbound` carrying a hub-minted
    // messageId is delivered over the LIVE link and the link is severed in the
    // same tick, before the sidecar's durable-write ack round-trips. The hub
    // retains the un-acked pending mail and redelivers it when the sidecar
    // reconnects; identical bytes and the same messageId make the delivery
    // effectively-once. The run reaching terminal completion is NO-LOSS (over a
    // real socket the severed link drops the in-flight frame, so ONLY the
    // reconnect redelivery gets the mail to the sidecar; without the retention
    // the message is lost and the run never starts). A single RunStarted and a
    // single consumed dedup entry are NO-DOUBLE-PROCESS.
    //
    // The run's grants ride the same delivery as the trigger mail, as the
    // production workflow-trigger route sends them. The hub tracks the grants
    // with the pending mail, so the reconnect redelivery replays the
    // `run.grants` frame ahead of the mail.
    const ctx = await deployEdgeWorkflow(env, CONNECTED_WINDOW_DEPLOYMENT_ID);

    // Keep the deployment stably routable for a beat so the drop lands well
    // clear of the deploy window, so setup races do not confound the mail
    // retention behavior.
    //
    // The 1s quiet window is load-bearing: the awaited condition is the
    // ABSENCE of a route change, which only elapsed time can establish. The
    // predicate restarts the window on every observed drop, so the wait
    // carries no ceiling -- a deployment that never holds routable is a hang,
    // which the test's own `bun test` budget fails.
    let stableSince = Date.now();
    await waitFor(() => {
      if (
        !env.hub.router
          .getRoutableAddresses()
          .includes(ctx.deploymentMailAddress)
      ) {
        stableSince = Date.now();
      }
      return Date.now() - stableSince >= 1_000;
    });

    const messageId = "<connected-window-1@integration.interchange>";
    const raw = buildMinimalMail({
      from: EDGE_SENDER,
      to: ctx.deploymentMailAddress,
      includeMessageIdHeader: true,
      messageId,
      body: "connected-window edge case body",
    });
    const runId = deriveWorkflowRunId(ctx.deploymentMailAddress);

    // Deliver the trigger mail and the run's grants with its hub-minted
    // messageId (the production workflow-trigger route carries it; the hub
    // tracks it for redelivery), then sever the link in the same tick so the
    // ack -- which fires only after the async durable write -- never
    // round-trips.
    const base64 = base64Encode(raw);
    const delivered = await env.hub.router.routeMail(
      ctx.deploymentMailAddress,
      base64,
      EDGE_SENDER,
      messageId,
      { runId, stepGrants: [] },
    );
    expect(delivered).toBe(true);
    dropHubLink(env);

    // The sidecar reconnects; the hub redelivers the retained pending mail.
    await waitForReconnect(env, ctx.deploymentMailAddress);

    // NO-LOSS: the run reaches terminal completion -- only the reconnect
    // redelivery could have gotten the dropped mail to the sidecar.
    const terminal = await waitForWorkflowRunComplete(
      env,
      CONNECTED_WINDOW_DEPLOYMENT_ID,
      runId,
      { diagnostics: env.sidecarDiagnostics },
    );
    expect(terminal.type).toBe("RunCompleted");

    // NO-DOUBLE-PROCESS: exactly one RunStarted (keyed to this messageId) and
    // exactly one consumed dedup entry -- a redelivery of a message already
    // written is deduped, not reprocessed.
    const events = await readWorkflowRunEvents(
      env,
      CONNECTED_WINDOW_DEPLOYMENT_ID,
      runId,
    );
    const runStarts = events.filter((e) => e.type === "RunStarted");
    expect(runStarts.length).toBe(1);
    const deliveryKey = await deriveDeliveryKey(EDGE_SENDER, messageId);
    expect(runStarts[0]?.body["consumedDeliveryKey"]).toBe(deliveryKey);

    const consumed = await waitForConsumedFilename(
      env,
      ctx.workflowRunRepoId,
      ctx.deploymentMailAddress,
      `${deliveryKey}.json`,
    );
    expect(consumed.map((e) => e.filename)).toEqual([`${deliveryKey}.json`]);
  }, 180_000);
});

/**
 * Deploy a trivial workflow BY SOURCE-REF and register its handle on the env.
 * Returns a context with the deployment's derived mail address and the
 * workflow-run repo id. A `batch` workflow is one agent step that goes
 * terminal after its first turn, and its callers fire raw bytes at the mail
 * address via `routeRaw`. An `onTrigger` workflow is one onTrigger section on
 * mail whose body is one agent step. It stays live and takes each later mail
 * as a new event, and its caller fires signed mail through `fireMailTrigger`.
 */
async function deployEdgeWorkflow(
  env: DeployFlowEnv,
  anchorRunId: string,
  shape: "batch" | "onTrigger" = "batch",
): Promise<{
  deploymentMailAddress: string;
  workflowRunRepoId: RepoId;
}> {
  const deploymentMailAddress = formatRunAddress(
    anchorRunId,
    DEPLOYMENT_DOMAIN,
  );

  const definitionAssetId = DEFINITION_ASSET_IDS[anchorRunId];
  if (definitionAssetId === undefined) {
    throw new Error(
      `mail-edge-cases: no definition asset seeded for ${anchorRunId}`,
    );
  }

  const inferenceSource: InferenceSource = {
    id: "anthropic:mock-model",
    provider: "anthropic",
    baseURL: `http://localhost:${env.inference.server.port}`,
    credentialId: "sk-mock",
    model: "mock-model",
  };

  const config: HarnessConfig = {
    sessionId: env.identity.sessionId,
    agentAddress: deploymentMailAddress,
    sources: [inferenceSource],
    defaultSource: "anthropic:mock-model",
  };

  const operatorApprovals: ApprovalSet = createApprovalSet([
    "inference.source:anthropic:mock-model",
    "director:@intx/agent/default",
    `mail.address:${deploymentMailAddress}`,
  ]);

  // An onTrigger section parks on its input after each event's body run, so
  // a later mail reaches the same live run as a `signal.deliver`. Its inbound
  // mail is signed through `fireMailTrigger`, which co-delivers the sender
  // key, so the default admission policy admits it. The deploy approves what
  // the probe reports.
  const entryModule =
    shape === "onTrigger"
      ? onTriggerBodyEntry({
          address: deploymentMailAddress,
          sectionId: SECTION_ID,
          body: {
            variant: "agent",
            stepId: STEP_ID,
            systemPrompt: `Edge-case agent for ${anchorRunId}.`,
            agentId: `agent-${anchorRunId}-step`,
          },
          workflowId: `wf_${anchorRunId}`,
          bodyWorkflowId: `wf_${anchorRunId}_body`,
        })
      : singleStepAgentEntry({
          stepId: STEP_ID,
          systemPrompt: `Edge-case agent for ${anchorRunId}.`,
          address: deploymentMailAddress,
          agentId: `agent-${anchorRunId}-step`,
          workflowId: `wf_${anchorRunId}`,
          // These cases exercise the supervisor's messageId parsing and the
          // connected-window reconnect redelivery, NOT inbound-signature
          // admission. They inject UNSIGNED, hand-built mail through the raw
          // routeRaw/routeMail seam with no co-delivered sender key, so the
          // recipient caches no key and the admission verdict is `unknown`.
          // Author a policy that admits `unknown` so the intended
          // non-signature behavior runs; strict enforcement (which rejects
          // `unknown` under the default policy) is pinned by
          // inbound-mail-enforcement-real-route.test.ts, not here.
          inboundMailPolicy: { unknown: "admit" },
        });

  const handle = await deployWorkflowSourceForTest(env, {
    entryModule,
    db: h.db,
    tenantId: TENANT_ID,
    definitionAssetId,
    anchorRunId,
    deploymentDomain: DEPLOYMENT_DOMAIN,
    agentAddress: deploymentMailAddress,
    approvals: shape === "onTrigger" ? "approve-probed" : operatorApprovals,
    config,
    sources: {
      [shape === "onTrigger" ? SECTION_ID : STEP_ID]: [inferenceSource],
    },
  });
  expect(handle.publicKey).toBeTruthy();

  const workflowRunRepoId = handle.workflowRunRepoId;

  await waitFor(
    () => env.hub.router.getRoutableAddresses().includes(deploymentMailAddress),
    { diagnostics: env.sidecarDiagnostics },
  );

  return { deploymentMailAddress, workflowRunRepoId };
}

/**
 * Construct a minimal RFC 2822-shaped mail message by hand. The
 * fixture's `fireMailTrigger` runs through `assembleMessage`, which
 * validates the Message-Id shape and would reject the malformed-id
 * case before the bytes ever reach the supervisor's parser. This
 * helper emits raw bytes verbatim so the supervisor's
 * `parseMessageIdHeader` is the only validator on the path.
 */
function buildMinimalMail(opts: {
  from: string;
  to: string;
  includeMessageIdHeader: boolean;
  messageId?: string;
  body: string;
}): Uint8Array {
  const lines: string[] = [];
  lines.push(`From: ${opts.from}`);
  lines.push(`To: ${opts.to}`);
  lines.push(`Date: ${new Date(0).toUTCString()}`);
  lines.push("Subject: edge-case");
  lines.push("MIME-Version: 1.0");
  lines.push("Content-Type: text/plain; charset=utf-8");
  if (opts.includeMessageIdHeader) {
    if (opts.messageId === undefined) {
      throw new Error(
        "buildMinimalMail: includeMessageIdHeader=true requires messageId",
      );
    }
    lines.push(`Message-Id: ${opts.messageId}`);
  }
  const headerSection = lines.join("\r\n");
  const full = `${headerSection}\r\n\r\n${opts.body}\r\n`;
  return new TextEncoder().encode(full);
}

/**
 * Route raw mail bytes through the hub-side mail bus. Mirrors the
 * encoding `routeMail` consumes (base64) so the bytes survive the
 * sidecar's hub-link decode unchanged.
 */
async function routeRaw(
  env: DeployFlowEnv,
  address: string,
  raw: Uint8Array,
): Promise<void> {
  // Under the stable-runId model the supervisor expects grants at
  // runs/<deploymentAddress>/grants.json, regardless of the message's
  // derived messageId.
  const runId = deriveWorkflowRunId(address);
  const base64 = base64Encode(raw);
  // The stamped sender matches the From these messages carry, because the cases
  // under test are Message-Id parsing. Admission rejects a From that disagrees
  // with the authenticated sender before the parser under test sees the bytes.
  const delivered = await env.hub.router.routeMail(
    address,
    base64,
    EDGE_SENDER,
    undefined,
    { runId, stepGrants: [] },
  );
  if (!delivered) {
    throw new Error(
      `routeRaw: routeMail returned false for ${address}; address is not routable on the hub`,
    );
  }
}

async function sha256Hex(bytes: Uint8Array): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", new Uint8Array(bytes));
  return hexEncode(new Uint8Array(digest));
}

/**
 * List every `runs/<runId>/` subdirectory on the deployment's
 * workflow-run repo's main ref. Mirrors the FIFO test's helper.
 */

/**
 * Poll the deployment's `consumed/` subtree until the expected
 * filename is present. The supervisor's `markConsumed` pack push
 * lands strictly after the run's terminal-event observation, so a
 * test that observes terminal then reads consumed/ in one shot can
 * race the supervisor's pack pipeline.
 *
 * The awaited state is the dedup entry appearing, so the wait carries no
 * budget of its own: an entry that never lands is a hang, which the test's own
 * `bun test` budget fails. Runs through the harness `waitFor` so a hang here
 * reaches the env teardown's in-flight wait report.
 */
async function waitForConsumedFilename(
  env: DeployFlowEnv,
  workflowRunRepoId: RepoId,
  address: string,
  expected: string,
): Promise<{ filename: string; bytes: Uint8Array }[]> {
  let found: { filename: string; bytes: Uint8Array }[] = [];
  await waitFor(async () => {
    found = await readClaimCheckDir(
      env,
      workflowRunRepoId,
      address,
      "consumed",
    );
    return found.some((e) => e.filename === expected);
  });
  return found;
}
