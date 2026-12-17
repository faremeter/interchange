// Workflow-deploy source-pinning utilities.
//
// The source-pinning utilities (`pickStepInferenceSource`,
// `buildInertProjectionStepSources`, `buildInertBodyStepSources`,
// `isSourceApproved`) resolve each step's ordered inference-source failover
// chain. An agent-bearing step resolves against the operator-approved grant
// set: a step with no approved head fails the deploy closed rather than
// slipping past the capability-walk gate, and an unapproved source never joins
// a chain's tail. A step that cannot invoke inference takes the deploy's
// default source as an inert placeholder: the wire shape requires a source for
// every step, but that step never issues a request through it.

import type {
  HarnessConfig,
  InferenceSource,
} from "@intx/types/inference-config";
import type { WorkflowProjectionDefinition } from "@intx/types/sidecar";

import { type ApprovalSet } from "./capability-approval";
import {
  forEachInertLoopBodyStep,
  readInertStepInference,
  type InertBodyStepPreference,
} from "./inert-ontrigger-bodies";

/**
 * Error thrown when a workflow definition fails deploy-time validation, such
 * as a step with no operator-approved inference source or a step id pinned to
 * two different chains. Carries the offending workflow id so the caller's
 * logs name the deployment that was rejected.
 */
export class WorkflowDefinitionInvalidError extends Error {
  readonly workflowId: string;
  constructor(workflowId: string, reason: string) {
    super(
      `workflow definition ${JSON.stringify(workflowId)} is invalid: ${reason}`,
    );
    this.name = "WorkflowDefinitionInvalidError";
    this.workflowId = workflowId;
  }
}

/**
 * Whether an inference source is in the operator-approved grant set, keyed
 * by provider and model. The single definition of "approved source," shared
 * by the head selection and the tail filter of a step's failover chain.
 */
export function isSourceApproved(
  source: InferenceSource,
  operatorApprovals: ApprovalSet,
): boolean {
  return operatorApprovals.grants.has(
    `inference.source:${source.provider}:${source.model}`,
  );
}

/**
 * Pick the per-step `InferenceSource` from the deploy's
 * `HarnessConfig.sources`, cross-checked against the operator-approved
 * grant set.
 *
 * The caller passes the step's preferred `(provider, model)` -- the step
 * agent's first declared source, or `null` for a step that declares none
 * (a non-agent step such as sleep/gate/awaitSignal, or an agent with no
 * declared source). The identity is all this needs: the source-ref hub deploy
 * reads it off the frozen inert projection's `modelSources` and feeds it here.
 *
 * The capability walk emits `inference.source:<provider>:<model>`
 * grants only for the (provider, model) pairs the agent declared. The
 * pinning pass here can otherwise resolve a source the walk never
 * surfaced -- the `HarnessConfig.defaultSource` fallback path for a step
 * whose preference is unresolvable, or the same fallback for a step that
 * carries no preference at all. In both cases the source-pinning pass must
 * refuse to pin a `(provider, model)` the operator never approved;
 * silently shipping an unapproved source would defeat the capability-
 * walk gate the deploy just passed.
 *
 * This picks only the head of the step's chain; `pickStepInferenceChain`
 * builds the tail behind it.
 */
export function pickStepInferenceSource(args: {
  preferred: { provider: string; model: string } | null;
  stepId: string;
  workflowId: string;
  config: HarnessConfig;
  operatorApprovals: ApprovalSet;
}): InferenceSource {
  const preferred = args.preferred;
  if (preferred !== null) {
    const match = args.config.sources.find(
      (s) => s.provider === preferred.provider && s.model === preferred.model,
    );
    if (match !== undefined && isSourceApproved(match, args.operatorApprovals))
      return match;
  }
  const fallback = args.config.sources.find(
    (s) => s.id === args.config.defaultSource,
  );
  if (
    fallback !== undefined &&
    isSourceApproved(fallback, args.operatorApprovals)
  )
    return fallback;
  const preferredDesc =
    preferred !== null
      ? `preferred ${preferred.provider}:${preferred.model}`
      : `the step declared no preferred source`;
  const fallbackDesc =
    args.config.defaultSource !== undefined
      ? `the deploy's defaultSource ${JSON.stringify(args.config.defaultSource)} does not resolve to an operator-approved source`
      : `the deploy carries no defaultSource to fall back on`;
  throw new WorkflowDefinitionInvalidError(
    args.workflowId,
    `step ${args.stepId} has no approved inference source: ${preferredDesc} is either missing from HarnessConfig.sources or not in the operator-approved grant set, and ${fallbackDesc}`,
  );
}

/**
 * Pick an agent-bearing step's ordered inference-source failover chain. The
 * head is the source `pickStepInferenceSource` resolves. The tail is every
 * other `HarnessConfig.sources` entry with the head's model, in the deploy's
 * order, so the reactor's failover never changes the model a step's
 * conversation was built for. The deploy's order is the invoker's and the
 * operator's provider preference, so it ranks the tail over the order the
 * agent declares its sources in.
 *
 * The tail keeps only operator-approved sources, like the head. An operator
 * can approve only a `(provider, model)` pair that an agent in the workflow
 * declared, so a deploy source for an undeclared pair stays out of the chain,
 * the same as a deploy source for a model no step uses.
 */
function pickStepInferenceChain(args: {
  preferred: { provider: string; model: string } | null;
  stepId: string;
  workflowId: string;
  config: HarnessConfig;
  operatorApprovals: ApprovalSet;
}): InferenceSource[] {
  const head = pickStepInferenceSource(args);
  const tail = args.config.sources.filter(
    (source) =>
      source.id !== head.id &&
      source.model === head.model &&
      isSourceApproved(source, args.operatorApprovals),
  );
  return [head, ...tail];
}

/**
 * Walk a frozen inert definition's steps and pin each to an ordered
 * inference-source chain, recursing into `loop` bodies. This owns the flat-map
 * collision rule; the traversal is the canonical step walk (see
 * `forEachInertStep`). The per-step LEAF policy (which chain a given step
 * resolves to, and how a step that declares no source is pinned) is supplied
 * by the caller through `resolveLeafSource`, so the walk can be reused by
 * callers that pin steps under different rules.
 *
 * A loop body runs in-process as a child run sharing the parent's env, so its
 * agent steps resolve their pinned source from this same flat map, keyed by the
 * body step's plain id. Loop-body step ids share a namespace with the enclosing
 * steps; a body step id that collides with another step must resolve to the
 * same chain, else the pin fails closed rather than silently mis-pin.
 *
 * `resolveLeafSource` must be a pure leaf resolver: it resolves one step from
 * its `(isAgent, preference)` shape and must not itself walk `stepOrder` or
 * recurse -- this function owns the traversal. It receives `isAgent` so a caller
 * can pin a genuine non-agent step differently from an agent that declares no
 * preference (an empty `modelSources`), which still resolves a chain at
 * runtime.
 */
export function pinInertStepSources(args: {
  definition: WorkflowProjectionDefinition;
  workflowId: string;
  context: string;
  resolveLeafSource: (leaf: {
    stepId: string;
    isAgent: boolean;
    preference: InertBodyStepPreference | null;
  }) => InferenceSource[];
}): Record<string, InferenceSource[]> {
  const sources: Record<string, InferenceSource[]> = {};
  forEachInertStep(args, ({ stepId, isAgent, preference }) => {
    const resolved = args.resolveLeafSource({ stepId, isAgent, preference });
    const existing = sources[stepId];
    if (existing !== undefined) {
      if (!sameInferenceChain(existing, resolved)) {
        throw new WorkflowDefinitionInvalidError(
          args.workflowId,
          `step id ${stepId} resolves to two different inference chains across nested loop bodies; a loop-body step id that collides with another step must resolve to the same chain`,
        );
      }
      return;
    }
    sources[stepId] = resolved;
  });
  return sources;
}

/**
 * Walk a frozen inert definition's steps in `stepOrder`, recursing into `loop`
 * bodies, and hand each leaf its `(isAgent, preference)` classification. Owns
 * the classification so every consumer reads a step the same way.
 *
 * The traversal itself is `forEachInertLoopBodyStep` -- the canonical
 * `walkStepTree` under the descent that stays inside ONE flat step-id
 * namespace, which is what the pinned `sources` map is keyed by. An onTrigger
 * section or childWorkflow body is lifted to its own definition with its own
 * sources map, so that walk stops at the boundary. This wrapper adds only the
 * per-step inference classification.
 */
function forEachInertStep(
  args: { definition: WorkflowProjectionDefinition; context: string },
  visit: (leaf: {
    stepId: string;
    isAgent: boolean;
    preference: InertBodyStepPreference | null;
  }) => void,
): void {
  forEachInertLoopBodyStep(args, ({ stepId, step }) => {
    const { isAgent, preference } = readInertStepInference(
      step,
      args.context,
      stepId,
    );
    visit({ stepId, isAgent, preference });
  });
}

/**
 * Collect the ids of the steps in a frozen inert definition that can invoke
 * inference: an `agent` step or a `map` over one. Every other primitive --
 * `action`, `gate`, `awaitSignal`, `sleep`, `escalation`, and the `loop`,
 * `onTrigger` and `childWorkflow` containers -- is pinned a source to satisfy
 * the wire requirement that every step carry one, and never issues a request
 * through it.
 *
 * A container's own id is excluded while its contents are not: a `loop` body's
 * steps are classified on their own visit into the same flat namespace, and an
 * `onTrigger` or `childWorkflow` body is lifted to its own definition and
 * classified there.
 *
 * Derived from the definition rather than from a pinned sources map, so a
 * consumer deciding what a step is entitled to reads the hash-covered
 * projection instead of trusting a map it was handed.
 */
export function collectAgentBearingStepIds(args: {
  definition: WorkflowProjectionDefinition;
  context: string;
}): Set<string> {
  const agentStepIds = new Set<string>();
  forEachInertStep(args, ({ stepId, isAgent }) => {
    if (isAgent) agentStepIds.add(stepId);
  });
  return agentStepIds;
}

/**
 * Pin every step of a frozen inert projection to an ordered inference-source
 * chain, producing the `sources` map the source-ref deploy frame carries. The
 * hub holds no live definition, so an agent-bearing step's declared
 * `(provider, model)` preference is read off the inert projection's
 * `modelSources` and resolved through `pickStepInferenceChain` and its
 * operator-approval gate. A preference the operator never approved --
 * or that resolves to no approved source at all -- throws, failing the whole
 * deploy closed before any frame is sent.
 *
 * A step that cannot invoke inference takes the inert placeholder instead and
 * is not approval-gated. Its pin exists because the wire shape requires a
 * source for every step, not because it names a route the step will take, and
 * the hub delivers no credential against it.
 *
 * The walk recurses into `loop` bodies via `pinInertStepSources`. onTrigger
 * sections and childWorkflow bodies are NOT walked here -- they are lifted to
 * `referencedDefinitions` with their own per-body pin
 * (`buildInertBodyStepSources`) in the deploy composition.
 */
export function buildInertProjectionStepSources(args: {
  projection: WorkflowProjectionDefinition;
  config: HarnessConfig;
  operatorApprovals: ApprovalSet;
}): Record<string, InferenceSource[]> {
  return pinInertStepSources({
    definition: args.projection,
    workflowId: args.projection.id,
    context: "buildInertProjectionStepSources: ",
    resolveLeafSource: ({ stepId, isAgent, preference }) =>
      isAgent
        ? pickStepInferenceChain({
            preferred: preference,
            stepId,
            workflowId: args.projection.id,
            config: args.config,
            operatorApprovals: args.operatorApprovals,
          })
        : [
            inertPlaceholderSource({
              stepId,
              workflowId: args.projection.id,
              config: args.config,
            }),
          ],
  });
}

/**
 * Resolve the inert placeholder source that a step which cannot invoke
 * inference is pinned to: the deploy's default source. Such a step never
 * issues a request, so the pin exists only to fill the per-step coverage slot
 * the deploy frame requires, and carries no approval decision.
 *
 * The lookup runs per leaf rather than once per walk on purpose. A definition
 * whose steps all resolve a source of their own must not fail merely because
 * `defaultSource` dangles; only a step that actually needs the placeholder
 * does.
 */
function inertPlaceholderSource(args: {
  stepId: string;
  workflowId: string;
  config: HarnessConfig;
}): InferenceSource {
  const placeholder = args.config.sources.find(
    (source) => source.id === args.config.defaultSource,
  );
  if (placeholder === undefined) {
    throw new WorkflowDefinitionInvalidError(
      args.workflowId,
      `step ${args.stepId} needs an inert placeholder source, but defaultSource ${JSON.stringify(args.config.defaultSource)} names no entry in HarnessConfig.sources`,
    );
  }
  return placeholder;
}

/**
 * Pin every step of a lifted onTrigger or childWorkflow body to an ordered
 * inference-source chain, producing the `sources` map the body's
 * `referencedDefinitions` entry carries.
 *
 * An agent-bearing body step resolves through `pickStepInferenceChain` and its
 * operator-approval gate. A body step that is not agent-bearing cannot invoke
 * inference, so it takes the inert placeholder and no approval applies to it.
 *
 * The branch keys on whether the step is agent-bearing, never on whether it
 * declared a preference: an agent that declares no `modelSources` also arrives
 * without one, and must keep its gate.
 */
export function buildInertBodyStepSources(args: {
  definition: WorkflowProjectionDefinition;
  workflowId: string;
  config: HarnessConfig;
  operatorApprovals: ApprovalSet;
}): Record<string, InferenceSource[]> {
  return pinInertStepSources({
    definition: args.definition,
    workflowId: args.workflowId,
    context: `buildInertBodyStepSources ${args.workflowId}: `,
    resolveLeafSource: ({ stepId, isAgent, preference }) =>
      isAgent
        ? pickStepInferenceChain({
            preferred: preference,
            stepId,
            workflowId: args.workflowId,
            config: args.config,
            operatorApprovals: args.operatorApprovals,
          })
        : [
            inertPlaceholderSource({
              stepId,
              workflowId: args.workflowId,
              config: args.config,
            }),
          ],
  });
}

function sameInferenceSource(a: InferenceSource, b: InferenceSource): boolean {
  return a.id === b.id && a.provider === b.provider && a.model === b.model;
}

function sameInferenceChain(
  a: readonly InferenceSource[],
  b: readonly InferenceSource[],
): boolean {
  return (
    a.length === b.length &&
    a.every((source, index) => {
      const other = b[index];
      return other !== undefined && sameInferenceSource(source, other);
    })
  );
}
