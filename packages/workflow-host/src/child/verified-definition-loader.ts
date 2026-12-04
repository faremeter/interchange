// Source-ref definition load + re-verify barrier for the workflow-process child.
//
// A source-ref deployment's runnable definition is the evaluated pinned code
// closure, not an on-disk `workflow.json`. `loadVerifiedWorkflowDefinitionFromClosure`
// evaluates that closure to a live `WorkflowDefinition` and re-verifies it by
// project-then-hash: it projects the live definition back to its inert form
// (with each declared plugin's tools read from the same closure), hashes it,
// and refuses to return a definition whose recompute does not match the
// hub-approved hash. A mismatch throws -- fail closed, no fallback and no
// coercion.
//
// The re-verify barrier is load-bearing because the approved hash arrives
// OUT-OF-BAND from the bytes being checked (a signed spawn env the closure
// materializer cannot forge). It lives at the LOAD boundary, not at run start:
// a resumed run reuses the definition this loader returned at child boot, so
// gating the load covers fresh runs, resumed runs, and referenced onTrigger
// bodies (which the child extracts from the same re-verified closure) with a
// single check. `RunStarted.definitionHash` is deliberately NOT the barrier: it
// hashes a different projection and never fires when the run log already carries
// a `RunStarted`, so it is skipped on resume.

import { computeWireDefinitionHash } from "@intx/types/wire-definition-hash";
import type { WorkflowDefinition } from "@intx/workflow";
import type { InertWorkflowDefinition } from "@intx/workflow/projection";

import {
  loadWorkflowDefinitionFromClosure,
  projectWorkflowDefinitionFromClosure,
} from "../workflow-definition-loader";
import type { WorkflowClosure } from "../workflow-closure";

export interface LoadVerifiedWorkflowDefinitionFromClosureOpts {
  /**
   * The materialized workflow-definition closure the sidecar applied for
   * this deployment.
   */
  closure: WorkflowClosure;
  /**
   * Hub-approved wire hash the re-verify must match. Sourced from the hub
   * authority (`SpawnTimeEnv.definitionHash`). The recompute projects the
   * evaluated LIVE definition back to its inert form and hashes that; a value
   * that differs throws.
   */
  approvedHash: string;
}

/** A closure's evaluated definition and the inert projection it verified. */
export interface VerifiedWorkflowDefinition {
  readonly definition: WorkflowDefinition;
  readonly projection: InertWorkflowDefinition;
}

/**
 * Evaluate a source-ref deployment's pinned code closure to a live
 * `WorkflowDefinition` and re-verify it by project-then-hash before returning
 * it. The inert projection is a non-executable approval surface, so the runtime
 * needs the live definition the closure evaluates to. The re-verify projects
 * that live definition back to its inert form and hashes it
 * (`projectWorkflowDefinitionFromClosure`), matching the hub-approved wire
 * hash by byte equality; a divergent closure fails closed here and never runs.
 */
export async function loadVerifiedWorkflowDefinitionFromClosure(
  opts: LoadVerifiedWorkflowDefinitionFromClosureOpts,
): Promise<VerifiedWorkflowDefinition> {
  const definition = await loadWorkflowDefinitionFromClosure({
    closure: opts.closure,
  });
  const projection = await projectWorkflowDefinitionFromClosure({
    closure: opts.closure,
    definition,
  });
  const recomputed = await computeWireDefinitionHash(projection);
  if (recomputed !== opts.approvedHash) {
    throw new Error(
      `workflow-host verified-definition loader: recomputed wire hash ${recomputed} for the source-ref closure at ${opts.closure.root.location} does not match the approved hash ${opts.approvedHash}; refusing to run a definition that no longer projects to the hub-approved content`,
    );
  }
  return { definition, projection };
}
