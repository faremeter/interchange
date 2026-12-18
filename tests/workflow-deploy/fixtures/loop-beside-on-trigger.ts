// Source-entry builder for a top-level `loop` beside an onTrigger section.
// The loop runs one iteration and converges; its `escalate` dependent is
// skipped. The section then parks on its mail input, so the run has nothing
// more to start while the section waits.
//
// The entry exports the loop `while`/`carry` functions so the deployment
// points `interchange.loops` at the same bundled entry.

export type LoopBesideOnTriggerFixtureParams = {
  /** The mail trigger's `to` address the deployment routes on. */
  address: string;
};

export function loopBesideOnTriggerEntry(
  params: LoopBesideOnTriggerFixtureParams,
): string {
  const agentBlock = (id: string) => `defineAgent({
  id: ${JSON.stringify(id)},
  systemPrompt: "loop beside on-trigger agent",
  tools: [],
  capabilities: [],
  inference: {
    sources: [{ provider: "anthropic", model: "mock-model" }],
  },
})`;

  return `
import { defineAgent } from "@intx/agent";
import { defineWorkflow, loop, onTrigger, step } from "@intx/workflow/definition";

const loopBody = defineWorkflow({
  id: "loop-beside-on-trigger-loop-body",
  trigger: { type: "manual" },
  steps: {
    turn: step({ agent: ${agentBlock("loop-beside-on-trigger-loop-agent")} }),
  },
});

const sectionBody = defineWorkflow({
  id: "loop-beside-on-trigger-section-body",
  trigger: { type: "manual" },
  steps: {
    reply: step({ agent: ${agentBlock("loop-beside-on-trigger-section-agent")} }),
  },
});

export const workflow = defineWorkflow({
  id: "wf_loop_beside_on_trigger",
  trigger: { type: "mail", to: ${JSON.stringify(params.address)} },
  steps: {
    rework: loop({
      body: loopBody,
      while: "never",
      carry: "same",
      input: { literal: 0 },
      maxIterations: 2,
      onExhausted: "escalate",
    }),
    escalate: step({ agent: ${agentBlock("loop-beside-on-trigger-escalate-agent")}, after: ["rework"] }),
    section: onTrigger({
      on: { type: "mail", to: ${JSON.stringify(params.address)} },
      body: sectionBody,
      onBodyFailure: "tolerate",
    }),
  },
});

// The loop while/carry functions, resolved by export name via interchange.loops.
export function never() {
  return false;
}

export function same(_childOutput, currentInput) {
  return currentInput;
}
`;
}
