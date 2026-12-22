import { type } from "arktype";
import "./doc-meta";
import { sidecarAllocationStatuses } from "./sidecar-allocation";

// Fixed policy range with ample headroom for deployment and terminal timestamps.
const MAX_LIFECYCLE_DURATION_MS = 36_500 * 86_400_000;

function parseDuration(value: string): number | null {
  const match = /^(0|[1-9][0-9]*)(s|m|h|d)$/.exec(value);
  if (match === null) return null;
  const amount = Number(match[1]);
  const unit = match[2];
  const multiplier =
    unit === "d"
      ? 86_400_000
      : unit === "h"
        ? 3_600_000
        : unit === "m"
          ? 60_000
          : 1_000;
  const milliseconds = amount * multiplier;
  return Number.isSafeInteger(milliseconds) &&
    milliseconds <= MAX_LIFECYCLE_DURATION_MS
    ? milliseconds
    : null;
}

export const LifecycleDuration = type("string").narrow(
  (value, ctx) =>
    parseDuration(value) !== null ||
    ctx.mustBe(
      "a non-negative whole duration ending in s, m, h, or d, at most 36500d",
    ),
);
export type LifecycleDuration = typeof LifecycleDuration.infer;

export function lifecycleDurationMs(value: LifecycleDuration): number {
  const milliseconds = parseDuration(value);
  if (milliseconds === null)
    throw new Error(`Invalid lifecycle duration: ${value}`);
  return milliseconds;
}

export function lifecycleDeadline(
  start: Date,
  duration: LifecycleDuration,
): Date {
  const deadline = new Date(start.getTime() + lifecycleDurationMs(duration));
  if (!Number.isFinite(deadline.getTime())) {
    throw new Error(
      "Lifecycle deadline is outside the supported timestamp range",
    );
  }
  return deadline;
}

const PositiveLifecycleDuration = LifecycleDuration.narrow(
  (value, ctx) =>
    lifecycleDurationMs(value) > 0 || ctx.mustBe("greater than zero"),
);

// The Hub checks a busy deployment once per `standbyAfter`, so this bounds how
// often it sends each deployment an idle check.
const MIN_STANDBY_AFTER_MS = 10_000;

const StandbyAfterDuration = LifecycleDuration.narrow(
  (value, ctx) =>
    lifecycleDurationMs(value) >= MIN_STANDBY_AFTER_MS ||
    ctx.mustBe("at least 10s"),
);

// Field descriptions for the API reference. docs/workflow-lifecycle-policy.md
// is the full account of inheritance, ceilings, and the environment overrides.
const durationFormat =
  "A duration is a whole number followed by `s`, `m`, `h`, or `d`, at most `36500d`.";
const inheritance =
  "Omit it to inherit the value from the tenant hierarchy, or to take the platform default when no tenant sets it.";

export const WorkflowLifecyclePolicy = type({
  "maxLifetime?": PositiveLifecycleDuration.configure({
    doc: `How long a deployment may live before the Hub stops it. ${durationFormat} It must be greater than zero. ${inheritance} The default is \`7d\` unless the Hub's environment sets another.`,
  }),
  "maxDisconnected?": PositiveLifecycleDuration.configure({
    doc: `How long the deployment's sidecar may be out of contact before the Hub fails the deployment. ${durationFormat} It must be greater than zero. ${inheritance} The default is \`15m\` unless the Hub's environment sets another.`,
  }),
  "standbyAfter?": StandbyAfterDuration.configure({
    doc: `How long every run must wait only on input from outside before the Hub puts the deployment in standby. ${durationFormat} It must be at least \`10s\`. It has no platform default: when no tenant or installed workflow sets it, the deployment is never put in standby unasked.`,
  }),
  "capacityRetention?": type({
    "completed?": LifecycleDuration,
    "failed?": LifecycleDuration,
    "cancelled?": LifecycleDuration,
  })
    .onUndeclaredKey("reject")
    .configure({
      doc: `How long the Hub keeps a deployment's capacity after the deployment completes, fails, or is cancelled. ${durationFormat} ${inheritance} The defaults are \`completed\` \`30m\`, \`failed\` \`24h\`, and \`cancelled\` \`1h\` unless the Hub's environment sets others.`,
    }),
}).onUndeclaredKey("reject");
export type WorkflowLifecyclePolicy = typeof WorkflowLifecyclePolicy.infer;

/**
 * A deployment's effective policy: every field that has a platform default is
 * set. `standbyAfter` has none, and without it the deployment is never put in
 * standby unasked.
 */
export type ResolvedWorkflowLifecyclePolicy = {
  maxLifetime: LifecycleDuration;
  maxDisconnected: LifecycleDuration;
  standbyAfter?: LifecycleDuration;
  capacityRetention: Required<
    NonNullable<WorkflowLifecyclePolicy["capacityRetention"]>
  >;
};

/** The platform defaults a deployment's policy falls back on. */
export type WorkflowLifecycleDefaults = Omit<
  ResolvedWorkflowLifecyclePolicy,
  "standbyAfter"
>;

/** The defaults the Hub uses unless its environment sets others. */
export const DEFAULT_WORKFLOW_LIFECYCLE_POLICY = {
  maxLifetime: "7d",
  maxDisconnected: "15m",
  capacityRetention: { completed: "30m", failed: "24h", cancelled: "1h" },
} as const satisfies WorkflowLifecycleDefaults;

export const workflowStandbyStates = [
  "entering",
  "standby",
  "waking",
  "pausing",
  "paused",
  "resuming",
] as const;
export type WorkflowStandbyState = (typeof workflowStandbyStates)[number];

// Input for a deployment in one of these states waits on the Hub: nothing but
// a wake request may run a paused child, and a wake may move it to a sidecar
// that never saw input sent to the old one. A pause still being carried out
// gets its input, since its child stops only once every run is quiet, and so
// does a wake running a paused child again on its copy.
export const workflowInputHoldStates = [
  "paused",
  "resuming",
] as const satisfies readonly WorkflowStandbyState[];

export const WorkflowLifecycleResponse = type({
  runId: "string",
  status: "'deployed' | 'running' | 'completed' | 'failed' | 'cancelled'",
  policy: WorkflowLifecyclePolicy,
  expiresAt: "string | null",
  cancellationRequestedAt: "string | null",
  cancellationDeadline: "string | null",
  cancellationReason: "string | null",
  capacityReleaseAt: "string | null",
  standby: type({
    state: type.enumerated("awake", ...workflowStandbyStates),
    changedAt: "string | null",
    wakeAt: "string | null",
    reason: "string | null",
  })
    .or("null")
    .describe(
      "Null once the run is terminal. `state` is `awake` while the workflow child runs and no standby is asked for, `entering` until the sidecar stops the child, whether a standby request or the policy's `standbyAfter` asked for it, `standby` once the Hub holds the history it left, and `waking` until the child runs again. A pause goes through `pausing` to `paused`, where only a wake request runs the child again and input waits on the Hub. A paused deployment that kept its copy wakes through `waking` like one in standby. One whose capacity was released has its copy removed, leaving the allocation `unlinked`, and its wake is `resuming` until the deployment runs on the capacity the provisioner chooser placed it on, or back to `paused` when it could not be placed. `wakeAt` is the earliest pending timer of a child in standby, which wakes for it by itself, or of a paused one, which fires it only once a wake runs the child. `reason` says why the state last changed other than as requested: the sidecar refused a standby, pause or wake request, a wake could not place a paused deployment, something other than a wake request woke the child in standby, such as mail or a restart that found new history, the sidecar reported the child running, it reported the child in standby though no standby was asked for, the Hub put the child in standby automatically because every run had waited for the policy's `standbyAfter`, a cancellation ended the standby, or the deployment moved to replacement capacity. While a request or an automatic standby is pending it says why the Hub's last attempt was put off. When none was, it is null for a request, which includes a sidecar that is not connected and history still on its way to the Hub, and a request stays pending for as long as that takes; for an automatic standby it says that every run waited long enough for the Hub to start it.",
    ),
  allocation: type({
    id: "string",
    generation: "number",
    status: type.enumerated(...sidecarAllocationStatuses),
    failureCode: "string | null",
    failureMessage: "string | null",
  }).or("null"),
});

export const PauseWorkflowRequest = type({
  "releaseCapacity?": type("boolean").configure({
    doc: "Also remove the deployment's copy from its sidecar and release its provider hold once it is paused; the Hub does not carry over files held only on the sidecar, and a wake restores the runs from the Hub's history only. Without it the copy stays, and a wake runs the deployment again on it.",
  }),
}).onUndeclaredKey("reject");

// Names the allocation generation the caller inspected, so a request based on
// an outdated status cannot release a later binding.
export const RecoverWorkflowCapacityRequest = type({
  generation: type("number.integer >= 0").configure({
    doc: "The `allocation.generation` value from the run's lifecycle status. The Hub refuses the request with `409` when the generation changed.",
  }),
});

export type WorkflowLifecyclePolicyResolution =
  | { ok: true; policy: WorkflowLifecyclePolicy }
  | { ok: false; field: string; requested: string; limit: string };

type LifecycleLimitConflict = Extract<
  WorkflowLifecyclePolicyResolution,
  { ok: false }
>;

function foldWorkflowLifecyclePolicies(
  policies: readonly WorkflowLifecyclePolicy[],
): { policy: WorkflowLifecyclePolicy; conflict?: LifecycleLimitConflict } {
  const effective: WorkflowLifecyclePolicy = {};
  let conflict: LifecycleLimitConflict | undefined;
  for (const policy of policies) {
    for (const field of [
      "maxLifetime",
      "maxDisconnected",
      "standbyAfter",
    ] as const) {
      const requested = policy[field];
      if (requested === undefined) continue;
      const limit = effective[field];
      if (
        limit !== undefined &&
        lifecycleDurationMs(requested) > lifecycleDurationMs(limit)
      ) {
        conflict ??= { ok: false, field, requested, limit };
        continue;
      }
      effective[field] = requested;
    }
    for (const status of ["completed", "failed", "cancelled"] as const) {
      const requested = policy.capacityRetention?.[status];
      if (requested === undefined) continue;
      const limit = effective.capacityRetention?.[status];
      if (
        limit !== undefined &&
        lifecycleDurationMs(requested) > lifecycleDurationMs(limit)
      ) {
        conflict ??= {
          ok: false,
          field: `capacityRetention.${status}`,
          requested,
          limit,
        };
        continue;
      }
      effective.capacityRetention ??= {};
      effective.capacityRetention[status] = requested;
    }
  }
  return conflict === undefined
    ? { policy: effective }
    : { policy: effective, conflict };
}

/** Resolve root-to-leaf policies; a descendant can only shorten an inherited limit. */
export function resolveWorkflowLifecyclePolicy(
  policies: readonly WorkflowLifecyclePolicy[],
): WorkflowLifecyclePolicyResolution {
  const { policy, conflict } = foldWorkflowLifecyclePolicies(policies);
  return conflict ?? { ok: true, policy };
}

/**
 * Resolve root-to-leaf policies, capping any value above an inherited limit.
 * An ancestor tightened after a descendant was saved must not strand it.
 */
export function clampWorkflowLifecyclePolicy(
  policies: readonly WorkflowLifecyclePolicy[],
): WorkflowLifecyclePolicy {
  return foldWorkflowLifecyclePolicies(policies).policy;
}
