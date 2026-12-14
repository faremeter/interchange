// The host signals drain once. Step listeners consult their own policies
// immediately, even while the scheduler waits.

import { resolveDrainBehavior, type DrainController } from "@intx/workflow";
import type { DrainBehavior, WorkflowDefinition } from "@intx/workflow";

export interface WorkflowHostDrainController extends DrainController {
  /**
   * Flip the drain signal. Idempotent; a second call after the
   * signal has already aborted is a no-op so the supervisor's
   * control-loop can re-deliver `drain` without breaking the
   * accumulator's ordering.
   */
  requestDrain(): void;
  /**
   * Whether the drain has been requested. Distinct from
   * `signal.aborted` only across the brief window where the signal
   * has been aborted but a downstream observer has not yet read it.
   */
  readonly drainRequested: boolean;
}

export interface CreateWorkflowHostDrainControllerOpts {
  /**
   * The workflow definition the child loaded at startup. The
   * controller consults this for `behaviorFor` resolution. The
   * definition is immutable across the run lifetime; a redeploy
   * tears the workflow-process down and respawns it.
   */
  definition: WorkflowDefinition;
  /**
   * Optional per-id override resolver. When supplied, the controller
   * consults this before falling back to `resolveDrainBehavior`. The
   * supervisor uses this for map-iteration steps whose runtime id
   * shape (`<mapId>[<index>]`) the workflow definition does not
   * carry directly; `resolveDrainBehavior` already handles the
   * common case, so the override is reserved for host-specific
   * extensions that diverge from the workflow-level conventions.
   */
  behaviorOverride?: (stepId: string) => DrainBehavior | undefined;
}

export function createWorkflowHostDrainController(
  opts: CreateWorkflowHostDrainControllerOpts,
): WorkflowHostDrainController {
  const controller = new AbortController();
  let requested = false;
  return {
    signal: controller.signal,
    behaviorFor(stepId) {
      const override = opts.behaviorOverride?.(stepId);
      if (override !== undefined) return override;
      return resolveDrainBehavior(opts.definition, stepId);
    },
    requestDrain() {
      if (requested) return;
      requested = true;
      controller.abort();
    },
    get drainRequested() {
      return requested;
    },
  };
}
