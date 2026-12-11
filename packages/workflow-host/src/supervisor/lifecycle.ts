import type { WorkflowProjectionDefinition } from "@intx/types/sidecar";

import type { EventPayload } from "../ipc/event-channel";

import type { Child } from "./child-connection";

export type SupervisorState =
  // `launch` is a spawn or restore that has not published its next phase yet.
  | { phase: "idle"; launch: PendingSpawn | null }
  // `lastChild` is the child that last ran, whose exit is still classified.
  | { phase: "stopping"; lastChild: Child | null }
  | { phase: "stopped"; lastChild: Child | null }
  // Terminal: the crash-loop guard latched. The durable signal is the run's
  // `RunFailed`, not this in-memory phase.
  | { phase: "crash-looping"; lastChild: Child | null }
  | ({ phase: "starting" } & ActiveState)
  | ({ phase: "running" } & ActiveState)
  | ({ phase: "recycling" } & ActiveState)
  // The child was stopped while every run waited. The cohort record is kept,
  // with its exited handle, so a wake respawns into the same mail
  // subscription and address registration.
  | ({ phase: "standby"; restored: false } & ActiveState)
  // A standby restored after a restart, before any child has run: a wake
  // starts the first one into the mail subscription the restore took.
  | ({ phase: "standby"; restored: true } & RestoredState);

/**
 * A spawn that has not yet published `state`. A shutdown in that window marks
 * it cancelled and waits for `done`; the spawn then kills any child it started
 * instead of publishing. `cancel` resolves with the mark so a wait on the
 * child ends at the shutdown, not at its own deadline.
 */
export type PendingSpawn = {
  cancelled: boolean;
  cancel: PromiseWithResolvers<undefined>;
  done: PromiseWithResolvers<undefined>;
};

// The same verified deployment survives every child replacement.
type Deployment = {
  readonly definition: WorkflowProjectionDefinition;
  readonly definitionHash: string;
  readonly onInferenceEvent: (event: EventPayload) => void;
};

// What a standby restored after a restart holds without a child. Its boot
// replay gates the first child's dispatch, as a spawn's does.
type RestoredState = {
  deployment: Deployment;
  mailUnsubscribe: (() => void) | null;
  replayDone: Promise<void>;
  sweepDone: Promise<void>;
};

type ActiveState = {
  deployment: Deployment;
  child: Child;
  mailUnsubscribe: (() => void) | null;
  /**
   * The cohort's dispatch loop, `null` while starting or recycling. The
   * recycle that replaces this cohort awaits it.
   */
  dispatchLoop: Promise<void> | null;
  /**
   * The spawn's boot replay, which shutdown and the first dequeue wait for.
   * `null` after a recycle, which awaited its own replay.
   */
  replayDone: Promise<void> | null;
  /**
   * The spawn's compaction sweep. Shutdown waits for it; dispatch does not,
   * since it is housekeeping. Carried across recycles because it runs only
   * at spawn. Teardown latency grows with the backlog of pending folds.
   */
  sweepDone: Promise<void> | null;
};

// A child takes control frames now. A recycling child's pipe is closing.
export function hasLiveChild(
  s: SupervisorState,
): s is Extract<SupervisorState, { phase: "starting" | "running" }> {
  return s.phase === "running" || s.phase === "starting";
}

// No deployment is up: none has started yet, or shutdown has begun.
export function isDown(
  s: SupervisorState,
): s is Extract<
  SupervisorState,
  { phase: "idle" | "stopping" | "stopped" | "crash-looping" }
> {
  return (
    s.phase === "idle" ||
    s.phase === "stopping" ||
    s.phase === "stopped" ||
    s.phase === "crash-looping"
  );
}

// A child is starting, running, recycling, or stopped for standby.
export function holdsChild(
  s: SupervisorState,
): s is Extract<SupervisorState, { child: Child }> {
  return (
    s.phase === "starting" ||
    s.phase === "running" ||
    s.phase === "recycling" ||
    (s.phase === "standby" && !s.restored)
  );
}

// The child the state holds, in any phase that has one.
export function childOf(s: SupervisorState): Child | null {
  return holdsChild(s) ? s.child : null;
}

// A child still being driven, including during the drain before a recycle.
export function activeChild(s: SupervisorState): Child | null {
  return hasLiveChild(s) || s.phase === "recycling" ? s.child : null;
}

// The child that last became `running`, kept through recycling, standby and
// shutdown. An exit watcher whose child is no longer current is stale; a
// starting child's death fails its ready handshake instead.
export function lastRunningChild(s: SupervisorState): Child | null {
  switch (s.phase) {
    case "idle":
    case "starting":
      return null;
    case "running":
    case "recycling":
      return s.child;
    case "standby":
      return s.restored ? null : s.child;
    case "stopping":
    case "stopped":
    case "crash-looping":
      return s.lastChild;
  }
}
