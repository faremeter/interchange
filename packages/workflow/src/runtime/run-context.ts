import type { WorkflowDefinition } from "../definition/index";
import type { WorkflowRuntimeEnv } from "./env";

/**
 * Where a run sits in its run tree. `depth` counts childWorkflow spawns; a
 * loop or onTrigger body runs at its container's depth. `maxChildSpawnDepth`
 * is shared by the whole tree. `stepPathPrefix` starts the
 * `StepPlace.stepPath` of each of this run's steps, and a child's prefix adds
 * its container step id.
 */
type RunLineage = {
  readonly depth: number;
  readonly maxChildSpawnDepth: number;
  readonly stepPathPrefix: readonly string[];
};

/** The run a runtime function acts on, built once by `runtimeRun`. */
export type RunContext = {
  readonly definition: WorkflowDefinition;
  readonly env: WorkflowRuntimeEnv;
  readonly runId: string;
  readonly lineage: RunLineage;
};
