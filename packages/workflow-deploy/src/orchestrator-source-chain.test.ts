// Pins the failover chain an agent step's source pin produces: the resolved
// head, then every other operator-approved deploy source with the head's model,
// in the deploy's order. A source for another model never joins the chain, so
// a failover cannot change the model a step's conversation was built for.
//
// The approvals come from the capability walk, as the probe gate's do, so an
// operator can approve only a (provider, model) pair some agent declared.

import { describe, test, expect } from "bun:test";

import { type } from "arktype";
import { createDefaultDirectorRegistry, defineAgent } from "@intx/agent";
import type { HarnessConfig } from "@intx/types/inference-config";
import { WorkflowProjectionDefinition } from "@intx/types/sidecar";
import {
  defineWorkflow,
  projectLiveToInert,
  step,
  type WorkflowDefinition,
} from "@intx/workflow";

import {
  buildInertBodyStepSources,
  buildInertProjectionStepSources,
} from "./orchestrator";
import { createApprovalSet } from "./capability-approval";
import { walkCapabilities } from "./capability-walk";

function projectionOf(def: Parameters<typeof projectLiveToInert>[0]) {
  const projection = WorkflowProjectionDefinition(
    JSON.parse(JSON.stringify(projectLiveToInert(def))),
  );
  if (projection instanceof type.errors) {
    throw new Error(`projection failed validation: ${projection.summary}`);
  }
  return projection;
}

function approvalsFromWalk(def: WorkflowDefinition) {
  const walk = walkCapabilities(def, createDefaultDirectorRegistry());
  return createApprovalSet(
    [...walk.perStep.values()].flatMap((step) => step.grants),
  );
}

function source(id: string, provider: string, model: string) {
  return {
    id,
    provider,
    baseURL: `https://api.example/${provider}`,
    credentialId: `secret-${provider}`,
    model,
  };
}

const BEDROCK_CHAT = source("src-bedrock-chat", "bedrock", "chat-model");
const ANTHROPIC_OTHER = source("src-anthropic-other", "anthropic", "other");
const ANTHROPIC_CHAT = source("src-anthropic-chat", "anthropic", "chat-model");
const GOOGLE_CHAT = source("src-google-chat", "google", "chat-model");

const CONFIG: HarnessConfig = {
  sessionId: "ses-source-chain",
  agentAddress: "run_sourcechain@workflow.interchange",
  sources: [BEDROCK_CHAT, ANTHROPIC_OTHER, ANTHROPIC_CHAT, GOOGLE_CHAT],
  defaultSource: ANTHROPIC_OTHER.id,
};

function agentStep(
  id: string,
  sources: readonly { provider: string; model: string }[],
) {
  return step({
    agent: defineAgent({
      id,
      systemPrompt: "think",
      tools: [],
      capabilities: [],
      inference: { sources: [...sources] },
    }),
  });
}

function chatModel(provider: string) {
  return { provider, model: "chat-model" };
}

// The agent prefers google over bedrock, but the deploy lists bedrock first.
// It also declares the other model, so only the model rule keeps that source
// out of the chain.
const THREE_PROVIDER_DEF = defineWorkflow({
  id: "wf-source-chain",
  trigger: { type: "manual" },
  steps: {
    think: agentStep("thinker", [
      chatModel("anthropic"),
      chatModel("google"),
      chatModel("bedrock"),
      { provider: "anthropic", model: "other" },
    ]),
  },
});

describe("agent step inference chain", () => {
  test("pins the head, then the approved same-model sources in deploy order", () => {
    const sources = buildInertProjectionStepSources({
      projection: projectionOf(THREE_PROVIDER_DEF),
      config: CONFIG,
      operatorApprovals: approvalsFromWalk(THREE_PROVIDER_DEF),
    });

    expect(sources["think"]).toEqual([
      ANTHROPIC_CHAT,
      BEDROCK_CHAT,
      GOOGLE_CHAT,
    ]);
  });

  test("approves a provider for every step once any agent declares it", () => {
    const def = defineWorkflow({
      id: "wf-source-chain-shared",
      trigger: { type: "manual" },
      steps: {
        first: agentStep("first-agent", [chatModel("bedrock")]),
        second: agentStep("second-agent", [chatModel("anthropic")]),
      },
    });

    const sources = buildInertProjectionStepSources({
      projection: projectionOf(def),
      config: CONFIG,
      operatorApprovals: approvalsFromWalk(def),
    });

    expect(sources["first"]).toEqual([BEDROCK_CHAT, ANTHROPIC_CHAT]);
    expect(sources["second"]).toEqual([ANTHROPIC_CHAT, BEDROCK_CHAT]);
  });

  test("pins the same chain for a lifted body step", () => {
    const sources = buildInertBodyStepSources({
      definition: projectionOf(THREE_PROVIDER_DEF),
      workflowId: "wf-source-chain__body",
      config: CONFIG,
      operatorApprovals: approvalsFromWalk(THREE_PROVIDER_DEF),
    });

    expect(sources["think"]).toEqual([
      ANTHROPIC_CHAT,
      BEDROCK_CHAT,
      GOOGLE_CHAT,
    ]);
  });
});
