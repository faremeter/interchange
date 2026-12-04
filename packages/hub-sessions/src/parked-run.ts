// Whether a lost worker's committed log is a park the runtime would
// re-attach. The answer is the resume guard (`resumeResidualOf`) plus the
// same loop and onTrigger planners the runtime drives. This module does
// not list park shapes of its own.

import {
  loopBodyRunId,
  loopIterationCursor,
  loopOccurrenceReattach,
  onTriggerOccurrenceReattach,
  resumeFromLog,
  resumeResidualOf,
  type BodyFailurePolicy,
  type OccurrenceReattach,
  type StepKindLookup,
  type WorkflowEvent,
} from "@intx/workflow";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";

import type {
  WorkflowRunEvent,
  WorkflowRunReader,
} from "./workflow-run-reader";
import { WORKFLOW_RUN_REF } from "./workflow-run-layout";

export type ParkedRunVerdict = "parked" | "not-parked" | "unknown";

export type ParkedRunClassification = {
  readonly verdict: ParkedRunVerdict;
  readonly reason: string;
};

export type ParkedRunClassifier = (allocation: {
  readonly anchorRunId: string;
}) => Promise<ParkedRunClassification>;

export function createParkedRunClassifier(deps: {
  readonly runReader: WorkflowRunReader;
  readonly addressForAnchor: (anchorRunId: string) => Promise<string | null>;
  readonly projectionForAnchor: (anchorRunId: string) => Promise<unknown>;
}): ParkedRunClassifier {
  return async (allocation) => {
    try {
      return await classifyAnchor(deps, allocation.anchorRunId, Date.now());
    } catch (cause) {
      return {
        verdict: "unknown",
        reason: cause instanceof Error ? cause.message : String(cause),
      };
    }
  };
}

async function classifyAnchor(
  deps: {
    readonly runReader: WorkflowRunReader;
    readonly addressForAnchor: (anchorRunId: string) => Promise<string | null>;
    readonly projectionForAnchor: (anchorRunId: string) => Promise<unknown>;
  },
  anchorRunId: string,
  nowMs: number,
): Promise<ParkedRunClassification> {
  const address = await deps.addressForAnchor(anchorRunId);
  if (address === null) {
    return { verdict: "unknown", reason: "anchor run has no address" };
  }
  const repoId = workflowRunRepoIdForAddress(address);
  if (!(await deps.runReader.hasRepository(repoId))) {
    return { verdict: "unknown", reason: "workflow run repository is missing" };
  }
  const projection = await deps.projectionForAnchor(anchorRunId);
  const steps = projectionSteps(projection);
  if (steps === undefined) {
    return { verdict: "unknown", reason: "anchor has no frozen projection" };
  }
  // A park reported here replaces the deployment, which a restart must not
  // undo, so every log is read at one tip storage holds.
  const tip = await deps.runReader.resolveRefTip(repoId, WORKFLOW_RUN_REF, {
    durable: true,
  });
  if (tip === null) {
    return { verdict: "not-parked", reason: "committed log is empty" };
  }
  const events = await deps.runReader.readRunEvents(repoId, tip, anchorRunId);
  if (events.length === 0) {
    return { verdict: "not-parked", reason: "committed log is empty" };
  }
  const state = resumeFromLog(anchorRunId, events.map(toWorkflowEvent));
  if (state.phase !== "running") {
    return { verdict: "not-parked", reason: `anchor phase is ${state.phase}` };
  }
  const lookup = kindLookup(steps);
  let hasPark = false;
  for (const [stepId, step] of state.steps) {
    const residual = resumeResidualOf(lookup, stepId, step.phase);
    if (residual === "unsupported") {
      return {
        verdict: "not-parked",
        reason: `step ${stepId} is ${step.phase}`,
      };
    }
    const kind = stepKind(steps[stepId]);
    if (
      residual === "continue" &&
      step.phase === "awaiting-signal" &&
      kind !== "loop" &&
      kind !== "onTrigger"
    ) {
      hasPark = true;
    }
  }
  for (const [stepId, step] of state.steps) {
    if (step.phase !== "in-flight" && step.phase !== "awaiting-signal") {
      continue;
    }
    const raw = steps[stepId];
    const kind = stepKind(raw);
    if (kind === "loop") {
      const judged = await judgeLoop({
        deps,
        repoId,
        tip,
        anchorRunId,
        stepId,
        raw,
        state,
        log: events.map(toWorkflowEvent),
        nowMs,
      });
      if (judged.verdict !== undefined) return judged.classification;
      if (judged.park) hasPark = true;
    } else if (kind === "onTrigger") {
      const judged = await judgeOnTrigger({
        deps,
        repoId,
        tip,
        stepId,
        raw,
        state,
        log: events.map(toWorkflowEvent),
        nowMs,
      });
      if (judged.verdict !== undefined) return judged.classification;
      if (judged.park) hasPark = true;
    }
  }
  return hasPark
    ? { verdict: "parked", reason: "resume guard would re-attach a park" }
    : {
        verdict: "not-parked",
        reason: "resume guard found no re-attachable park",
      };
}

type Judge =
  | {
      readonly verdict: "stop";
      readonly classification: ParkedRunClassification;
      readonly park?: false;
    }
  | { readonly verdict?: undefined; readonly park: boolean };

async function judgeLoop(args: {
  deps: {
    readonly runReader: WorkflowRunReader;
  };
  repoId: ReturnType<typeof workflowRunRepoIdForAddress>;
  tip: string;
  anchorRunId: string;
  stepId: string;
  raw: unknown;
  state: ReturnType<typeof resumeFromLog>;
  log: readonly WorkflowEvent[];
  nowMs: number;
}): Promise<Judge> {
  const maxIterations = maxIterationsOf(args.raw);
  if (maxIterations === undefined) {
    return stop("unknown", `loop ${args.stepId} has no maxIterations`);
  }
  const recorded = failurePolicyOf(args.raw, "onIterationFailure");
  if (recorded === "invalid") {
    return stop(
      "unknown",
      `loop ${args.stepId} has an invalid onIterationFailure`,
    );
  }
  // Absent is the same default `loopIterationCursor` fills in at the read.
  const policy = recorded === "tolerate" ? "tolerate" : "end";
  let frontier: number | undefined;
  for (let iteration = 0; iteration < maxIterations; iteration += 1) {
    const cursor = loopIterationCursor(
      args.state,
      args.anchorRunId,
      args.stepId,
      iteration,
      policy,
    );
    if (cursor.kind === "completed" || cursor.kind === "tolerated") continue;
    if (cursor.kind === "frontier") frontier = iteration;
    break;
  }
  if (frontier === undefined) return { park: false };
  const childRunId = loopBodyRunId(args.anchorRunId, args.stepId, frontier);
  const childLog = await readChild(
    args.deps.runReader,
    args.repoId,
    args.tip,
    childRunId,
  );
  const childState = resumeFromLog(childRunId, childLog);
  const reattach = loopOccurrenceReattach({
    loopId: args.stepId,
    runId: args.anchorRunId,
    iteration: frontier,
    state: args.state,
    log: args.log,
    childLog,
    nowMs: args.nowMs,
  });
  return finishReattach(
    reattach,
    childState,
    loopBodyLookup(args.raw),
    args.stepId,
  );
}

async function judgeOnTrigger(args: {
  deps: { readonly runReader: WorkflowRunReader };
  repoId: ReturnType<typeof workflowRunRepoIdForAddress>;
  tip: string;
  stepId: string;
  raw: unknown;
  state: ReturnType<typeof resumeFromLog>;
  log: readonly WorkflowEvent[];
  nowMs: number;
}): Promise<Judge> {
  const policy = failurePolicyOf(args.raw, "onBodyFailure");
  if (policy === "invalid") {
    return stop(
      "unknown",
      `onTrigger ${args.stepId} has an invalid onBodyFailure`,
    );
  }
  let readFailure: unknown;
  const reattach = await onTriggerOccurrenceReattach({
    sectionId: args.stepId,
    ...(policy === "end" || policy === "tolerate"
      ? { onBodyFailure: policy }
      : {}),
    state: args.state,
    log: args.log,
    loadChild: (childRunId) =>
      readChild(args.deps.runReader, args.repoId, args.tip, childRunId).catch(
        (cause: unknown) => {
          readFailure = cause;
          throw cause;
        },
      ),
    nowMs: args.nowMs,
  });
  // The reattach reports any throw as a rejected plan, which a read failure
  // is not: nothing judged the body.
  if (readFailure !== undefined) {
    return stop(
      "unknown",
      `onTrigger ${args.stepId} body could not be read: ${readFailure instanceof Error ? readFailure.message : String(readFailure)}`,
    );
  }
  if (reattach.kind !== "parked" && reattach.kind !== "reenter") {
    return { park: false };
  }
  if (reattach.childRunId === undefined)
    return { park: reattach.kind === "parked" };
  const loaded = resumeFromLog(
    reattach.childRunId,
    await readChild(
      args.deps.runReader,
      args.repoId,
      args.tip,
      reattach.childRunId,
    ),
  );
  return finishReattach(
    reattach,
    loaded,
    onTriggerBodyLookup(args.raw),
    args.stepId,
  );
}

function finishReattach(
  reattach: OccurrenceReattach,
  childState: ReturnType<typeof resumeFromLog>,
  body: StepKindLookup | "ref" | undefined,
  stepId: string,
): Judge {
  if (reattach.kind === "rejected" || reattach.kind === "open") {
    return { park: false };
  }
  if (reattach.kind === "parked" && reattach.childRunId === undefined) {
    return { park: true };
  }
  if (body === "ref" || body === undefined) {
    return stop("unknown", `step ${stepId} body is not inline`);
  }
  for (const [id, step] of childState.steps) {
    if (resumeResidualOf(body, id, step.phase) === "unsupported") {
      return stop("not-parked", `child step ${id} is ${step.phase}`);
    }
  }
  return { park: reattach.kind === "parked" };
}

function stop(verdict: ParkedRunVerdict, reason: string): Judge {
  return { verdict: "stop", classification: { verdict, reason } };
}

// `tip` is the commit the anchor's log was read at, so every log the
// classifier judges comes from one persisted history.
async function readChild(
  runReader: WorkflowRunReader,
  repoId: ReturnType<typeof workflowRunRepoIdForAddress>,
  tip: string,
  childRunId: string,
): Promise<WorkflowEvent[]> {
  const events = await runReader.readRunEvents(repoId, tip, childRunId);
  return events.map(toWorkflowEvent);
}

function toWorkflowEvent(event: WorkflowRunEvent): WorkflowEvent {
  const rest: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(event.body)) {
    if (key === "type" || key === "seq") continue;
    rest[key] = value;
  }
  const built: Record<string, unknown> = {
    ...rest,
    kind: event.type,
    seq: event.seq,
  };
  // The reader has already required a string `type`. `resumeFromLog`
  // narrows on `kind`; there is no second validator at this boundary.
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- kind is the on-disk type; the state machine narrows the union
  return built as unknown as WorkflowEvent;
}

function projectionSteps(
  projection: unknown,
): Readonly<Record<string, unknown>> | undefined {
  if (!isRecord(projection)) return undefined;
  const steps = projection["steps"];
  if (!isRecord(steps)) return undefined;
  return steps;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function stepKind(step: unknown): string | undefined {
  if (!isRecord(step)) return undefined;
  const kind = step["kind"];
  return typeof kind === "string" ? kind : undefined;
}

function kindLookup(steps: Readonly<Record<string, unknown>>): StepKindLookup {
  const out: Record<string, { readonly kind: string }> = {};
  for (const [id, step] of Object.entries(steps)) {
    const kind = stepKind(step);
    if (kind !== undefined) out[id] = { kind };
  }
  return { steps: out };
}

function maxIterationsOf(step: unknown): number | undefined {
  if (!isRecord(step)) return undefined;
  const value = step["maxIterations"];
  if (typeof value !== "number" || !Number.isInteger(value) || value <= 0) {
    return undefined;
  }
  return value;
}

function failurePolicyOf(
  step: unknown,
  field: "onIterationFailure" | "onBodyFailure",
): BodyFailurePolicy | "absent" | "invalid" {
  if (!isRecord(step) || !Object.prototype.hasOwnProperty.call(step, field)) {
    return "absent";
  }
  const value = step[field];
  if (value === "end" || value === "tolerate") return value;
  return "invalid";
}

function nestedSteps(value: unknown): StepKindLookup | undefined {
  if (!isRecord(value)) return undefined;
  const steps = value["steps"];
  if (!isRecord(steps)) return undefined;
  return kindLookup(steps);
}

function loopBodyLookup(step: unknown): StepKindLookup | "ref" | undefined {
  if (!isRecord(step)) return undefined;
  return nestedSteps(step["body"]);
}

function onTriggerBodyLookup(
  step: unknown,
): StepKindLookup | "ref" | undefined {
  if (!isRecord(step) || !isRecord(step["body"])) return undefined;
  const body = step["body"];
  if (typeof body["ref"] === "string") return "ref";
  return nestedSteps(body["inline"]);
}
