import type { WorkflowRunEventResponse } from "@intx/types";
import { correlationIdFromSignalName } from "@intx/types/signals";
import {
  classifyTerminalEvent,
  workflowEventKindOf,
  type WorkflowEvent,
} from "@intx/workflow/state-machine";

import type { AwaitingSignal } from "./types";

export function isTerminalRunEvents(
  events: WorkflowRunEventResponse[],
): boolean {
  return events.some((e) => classifyTerminalEvent(e.type).terminal);
}

type EventKind = WorkflowEvent["kind"];

// A body field name of the runtime event `K`, so that a field the runtime
// renames fails the build here.
type EventField<K extends EventKind> = keyof Extract<
  WorkflowEvent,
  { kind: K }
> &
  string;

const STEP_RETIRED_EVENT_TYPES = [
  "StepCompleted",
  "StepFailed",
  "CancelPropagated",
] as const satisfies readonly EventKind[];

function isStepRetired(
  kind: EventKind,
): kind is (typeof STEP_RETIRED_EVENT_TYPES)[number] {
  return STEP_RETIRED_EVENT_TYPES.some((retired) => retired === kind);
}

/**
 * Every live author-signal park a caller can complete, in log order.
 *
 * A park is offered only while the run is still waiting on it. A
 * delivery that is already in the log satisfies the later await, so
 * that await is not offered. A correlated park then stays until a
 * `SignalReceived` or `SignalAwaitAbandoned` for that id and author
 * name. A name-only receive of the same name does not clear it. A
 * name-only park clears on a name-only `SignalReceived` or
 * `SignalAwaitAbandoned` for that name. The park also leaves when its
 * step completes, fails, or is cancelled, when the timer bound to that
 * step fires, or when the run ends. A reserved `__signal__:` park is an
 * input or approval channel and is omitted.
 */
export function findAwaitingSignals(
  events: WorkflowRunEventResponse[],
): AwaitingSignal[] {
  const live: AwaitingSignal[] = [];
  const seenSignalIds = new Set<string>();
  const pendingByName = new Map<string, number>();
  const pendingByCorrelation = new Map<string, number>();
  const timerStepId = new Map<string, string>();
  for (const event of events) {
    if (classifyTerminalEvent(event.type).terminal) {
      live.length = 0;
      continue;
    }
    const kind = workflowEventKindOf(event.type);
    if (kind === undefined) continue;
    if (isStepRetired(kind)) {
      const stepId = readString(event.body, kind, "stepId");
      if (stepId !== undefined) retireStep(live, stepId);
      continue;
    }
    if (kind === "TimerSet") {
      const timerId = readString(event.body, kind, "timerId");
      const stepId = readString(event.body, kind, "stepId");
      if (timerId !== undefined && stepId !== undefined) {
        timerStepId.set(timerId, stepId);
      }
      continue;
    }
    if (kind === "TimerFired") {
      const timerId = readString(event.body, kind, "timerId");
      const stepId =
        timerId !== undefined ? timerStepId.get(timerId) : undefined;
      if (stepId !== undefined) retireStep(live, stepId);
      continue;
    }
    if (kind === "SignalAwaited") {
      const signalName =
        event.body["signalName" satisfies EventField<typeof kind>];
      if (typeof signalName !== "string") {
        throw new Error(
          `SignalAwaited event at seq ${String(event.seq)} is missing a string signalName`,
        );
      }
      if (correlationIdFromSignalName(signalName) !== undefined) continue;
      const stepId = readString(event.body, kind, "stepId");
      const correlationId = readString(event.body, kind, "correlationId");
      const alreadySatisfied =
        correlationId !== undefined
          ? takePending(
              pendingByCorrelation,
              correlationKey(correlationId, signalName),
            )
          : takePending(pendingByName, signalName);
      if (alreadySatisfied) continue;
      live.push({
        seq: event.seq,
        signalName,
        ...(stepId !== undefined ? { stepId } : {}),
        ...(correlationId !== undefined ? { correlationId } : {}),
      });
      continue;
    }
    if (kind === "SignalReceived" || kind === "SignalAwaitAbandoned") {
      const signalName = readString(event.body, kind, "signalName");
      if (signalName === undefined) continue;
      const correlationId = readString(event.body, kind, "correlationId");
      if (kind === "SignalReceived") {
        const signalId = readString(event.body, kind, "signalId");
        if (signalId !== undefined) {
          if (seenSignalIds.has(signalId)) continue;
          seenSignalIds.add(signalId);
        }
      }
      if (retireSlot(live, signalName, correlationId)) continue;
      // An abandon retires a park. It is not a delivery, so it must not
      // satisfy a later await of the same name.
      if (kind !== "SignalReceived") continue;
      if (correlationId !== undefined) {
        const heldByOtherName = live.some(
          (park) =>
            park.correlationId === correlationId &&
            park.signalName !== signalName,
        );
        if (!heldByOtherName) {
          addPending(
            pendingByCorrelation,
            correlationKey(correlationId, signalName),
          );
        }
      } else {
        addPending(pendingByName, signalName);
      }
    }
  }
  return live;
}

/**
 * The latest live author-signal park, or null when the run has none.
 * Callers that must address every park use {@link findAwaitingSignals}.
 */
export function findAwaitingSignal(
  events: WorkflowRunEventResponse[],
): AwaitingSignal | null {
  const live = findAwaitingSignals(events);
  return live[live.length - 1] ?? null;
}

// `_kind` is unused at run time. It lets each call site infer `K`, so that
// `key` is checked against the body of the narrowed event.
function readString<K extends EventKind>(
  body: Record<string, unknown>,
  _kind: K,
  key: EventField<K>,
): string | undefined {
  const value = body[key];
  return typeof value === "string" ? value : undefined;
}

function correlationKey(correlationId: string, signalName: string): string {
  return `${correlationId}\0${signalName}`;
}

function addPending(pending: Map<string, number>, key: string): void {
  const count = pending.get(key);
  pending.set(key, count === undefined ? 1 : count + 1);
}

function takePending(pending: Map<string, number>, key: string): boolean {
  const count = pending.get(key);
  if (count === undefined) return false;
  if (count === 1) pending.delete(key);
  else pending.set(key, count - 1);
  return true;
}

function retireStep(live: AwaitingSignal[], stepId: string): void {
  for (let i = live.length - 1; i >= 0; i -= 1) {
    if (live[i]?.stepId === stepId) live.splice(i, 1);
  }
}

function retireSlot(
  live: AwaitingSignal[],
  signalName: string,
  correlationId: string | undefined,
): boolean {
  let removed = false;
  for (let i = live.length - 1; i >= 0; i -= 1) {
    const park = live[i];
    if (park === undefined || park.signalName !== signalName) continue;
    const sameSlot =
      correlationId === undefined
        ? park.correlationId === undefined
        : park.correlationId === correlationId;
    if (!sameSlot) continue;
    live.splice(i, 1);
    removed = true;
  }
  return removed;
}
