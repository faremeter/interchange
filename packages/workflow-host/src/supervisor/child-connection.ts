import { getLogger } from "@intx/log";
import { base64Decode } from "@intx/types/base64";

import type {
  ControlPayload,
  UpstreamControlPayload,
} from "../ipc/control-payloads";

import type { ChildWiring } from "./child-launch";
import type { ChildRun, RunInput } from "./mail-dispatcher";
import { createPendingTable, type PendingTable } from "./pending-table";
import { raceAbort } from "./race-abort";
import type { ParkedCorrelations, QuietAnswer } from "./standby";
import type { ChildWriteContent, ChildWriteResult } from "./substrate-proxy";
import type { resolveSupervisorConfig } from "./supervisor-config";
import {
  createTerminalBroadcaster,
  type TerminalBroadcaster,
} from "./terminal-broadcaster";

// The supervisor's category, so log filters keyed on it keep matching.
const logger = getLogger(["workflow-host", "supervisor"]);

/**
 * One spawned workflow-process child and what lives exactly as long as it. A
 * child is never reused: a respawn gets a new one, so code that awaited holds
 * the child it started with and compares it with the current one.
 */
export type Child = ChildWiring & {
  /**
   * Aborts the child's terminal-event watchers and its dispatch loop when the
   * child is stopped: on shutdown, recycle, and standby.
   */
  readonly cohortAbort: AbortController;
  /**
   * Fans the child's `terminal.event` frames out to its dispatch loop and to
   * any drainTimeout accumulator. Disposed on shutdown and when the child is
   * replaced, so every minted iterator settles with `done: true`.
   */
  readonly broadcaster: TerminalBroadcaster;
  /**
   * Set when the child exits while it is the current one. `exitSignal` fires
   * on any exit, current or not.
   */
  exited: boolean;
  /**
   * Repository writes the child has asked for, so a standby attempt can tell
   * that it wrote after it reported quiet.
   */
  writes: number;
  /**
   * Set while a mail compose runs for the child. One at a time bounds the
   * memory held for attachments and the signed message.
   */
  composing: boolean;
  /**
   * Aborted once the child exits, so a wait on it ends without each one
   * subscribing to `exited` and staying subscribed after it is answered.
   */
  readonly exitSignal: AbortSignal;
  /**
   * Every run this child drives, dispatched or self-discovered, by run id.
   * `drain()` arms one drainTimeout accumulator per run that is not parked on
   * input.
   */
  readonly runs: Map<string, ChildRun>;
  /**
   * This child's merge and delta round-trips inside a proxied write, by the
   * child's `requestId`. One entry lives across one round-trip; the substrate
   * may call the merge more than once per write when it retries its lock.
   */
  readonly pendingMerges: PendingTable<ChildWriteResult>;
  // Settled with `null` when the child goes away before it answers: a
  // teardown racing an in-flight re-emit is an ordinary outcome, and a
  // rejection there would surface as an unhandled one.
  readonly pendingParkedQueries: PendingTable<ParkedCorrelations, null>;
  readonly pendingQuietQueries: PendingTable<QuietAnswer, null>;
  readonly pendingCancellations: PendingTable<string | undefined, string>;
  /**
   * Inputs sent to this child that it has not committed yet, by request, with
   * the run input a mail delivery went to. Its writes are dropped when a
   * standby attempt stops it, so a standby attempt waits for these.
   */
  readonly inputCommits: Map<string, RunInput | null>;
  /** Dispatch loops waiting for one of this child's runs to park, by run. */
  readonly parkNotifyWaiters: Map<string, () => void>;
  /**
   * How many parks of any kind this child reported, by run. The dispatch wait
   * keys on this edge rather than the input channel (see
   * `waitForRunTerminalOrPark`).
   */
  readonly parkGenerations: Map<string, number>;
};

// The upstream frames the pump reads once the handshake has read
// `definition` and `ready`.
type PumpedFrameType = Exclude<
  UpstreamControlPayload["type"],
  "definition" | "ready"
>;
type PumpedFrame<K extends PumpedFrameType = PumpedFrameType> = Extract<
  UpstreamControlPayload,
  { type: K }
>;
// "stop" ends the pump: the child is about to be recycled.
export type PumpedFrameHandlers = {
  [K in PumpedFrameType]: (payload: PumpedFrame<K>) => undefined | "stop";
};

function isPumpedFrame(
  handlers: PumpedFrameHandlers,
  payload: ControlPayload,
): payload is PumpedFrame {
  return Object.hasOwn(handlers, payload.type);
}

// Generic in the frame type, so each frame reaches its own handler typed.
function handlePumpedFrame<K extends PumpedFrameType>(
  handlers: PumpedFrameHandlers,
  type: K,
  payload: PumpedFrame<K>,
): undefined | "stop" {
  return handlers[type](payload);
}

export function createChild(wiring: ChildWiring): Child {
  const exit = new AbortController();
  const abortExit = (): void => {
    exit.abort();
  };
  void wiring.handle.exited.then(abortExit, abortExit);
  return {
    ...wiring,
    cohortAbort: new AbortController(),
    broadcaster: createTerminalBroadcaster(),
    exited: false,
    writes: 0,
    composing: false,
    exitSignal: exit.signal,
    runs: new Map(),
    pendingMerges: createPendingTable({ keepAnswered: false }),
    pendingParkedQueries: createPendingTable({ keepAnswered: false }),
    pendingQuietQueries: createPendingTable({ keepAnswered: false }),
    // A cancellation counts as in flight until `requestCancel` is done with
    // the answer, which the standby quiet check reads.
    pendingCancellations: createPendingTable({ keepAnswered: true }),
    inputCommits: new Map(),
    parkNotifyWaiters: new Map(),
    parkGenerations: new Map(),
  };
}

/**
 * Handle the child's upstream control frames after `ready`, on the iterator
 * the handshake read `definition` and `ready` from.
 */
export async function pumpUpstreamControl(
  iter: AsyncGenerator<ControlPayload, void, void>,
  handlers: PumpedFrameHandlers,
): Promise<void> {
  for await (const payload of iter) {
    if (!isPumpedFrame(handlers, payload)) {
      logger.warn`workflow-process upstream control payload ignored: type=${payload.type}`;
      continue;
    }
    if (handlePumpedFrame(handlers, payload.type, payload) === "stop") return;
  }
}

// Replies to a request the supervisor sent the child, which settle it.
type ReplyFrameType =
  | "cancel.prepared"
  | "substrate.merge.response"
  | "substrate.delta.response"
  | "quiet.response"
  | "parked-correlations.response";

/**
 * What the round-trips need of the supervisor around them. Every read is
 * synchronous, so a check and the step it guards stay in one turn.
 */
export interface ChildRoundTripsHost {
  /** Whether `child` still speaks for its runs (`isCurrentChild`). */
  readonly isCurrentChild: (child: Child) => boolean;
  readonly releaseTakenInput: (input: RunInput) => void;
  readonly noteStandbyProgress: () => void;
}

/**
 * The supervisor's requests to a child that wait for its reply, the reply
 * frames that answer them, and the settle of every request a child that
 * goes away leaves unanswered.
 */
export function createChildRoundTrips(deps: {
  config: Pick<
    ReturnType<typeof resolveSupervisorConfig>,
    "parkedQueryWatchdogMs" | "readySetTimer" | "readyClearTimer"
  >;
  host: ChildRoundTripsHost;
}) {
  const { parkedQueryWatchdogMs, readySetTimer, readyClearTimer } = deps.config;
  const { isCurrentChild, releaseTakenInput, noteStandbyProgress } = deps.host;
  let parkedQuerySeq = 0;

  // Each settles its request before the pump reads the child's next frame.
  function replyHandlers(
    child: Child,
  ): Pick<PumpedFrameHandlers, ReplyFrameType> {
    return {
      "cancel.prepared": (payload): undefined => {
        child.pendingCancellations.answer(
          payload.data.requestId,
          payload.data.error,
        );
      },
      "substrate.merge.response": (payload): undefined => {
        resolveChildWriteResponse(child, payload);
      },
      "substrate.delta.response": (payload): undefined => {
        resolveChildWriteResponse(child, payload);
      },
      "quiet.response": (payload): undefined => {
        // A response for a query the standby attempt already gave up on is
        // dropped.
        child.pendingQuietQueries.answer(payload.data.requestId, {
          ...payload.data,
          writes: child.writes,
        });
      },
      "parked-correlations.response": (payload): undefined => {
        resolveParkedResponse(child, payload.data);
      },
    };
  }

  /** Settle everything waiting on `child`, whose dying channel will never answer. */
  function settleChildAwaiters(reason: string, child: Child): void {
    const aborted = `cohort aborted: ${reason}`;
    child.pendingCancellations.settleAll(aborted);
    // A replaced child commits nothing more, and the next one reports a run
    // input it did not commit as one the run still waits on.
    for (const input of child.inputCommits.values())
      if (input !== null) releaseTakenInput(input);
    child.inputCommits.clear();
    child.pendingMerges.settleAll({ ok: false, reason: aborted });
    child.pendingParkedQueries.settleAll(null);
    child.pendingQuietQueries.settleAll(null);
    for (const resolve of child.parkNotifyWaiters.values()) resolve();
    child.parkNotifyWaiters.clear();
    noteStandbyProgress();
  }

  function resolveChildWriteResponse(
    child: Child,
    payload: Extract<
      ControlPayload,
      { type: "substrate.merge.response" | "substrate.delta.response" }
    >,
  ): void {
    const { data } = payload;
    if (!child.pendingMerges.has(data.requestId)) {
      logger.warn`${payload.type} landed with no pending entry; requestId=${data.requestId} dropped`;
      return;
    }
    child.pendingMerges.answer(data.requestId, decodeChildWrite(payload));
  }

  function decodeChildWrite(
    payload: Extract<
      ControlPayload,
      { type: "substrate.merge.response" | "substrate.delta.response" }
    >,
  ): ChildWriteResult {
    const { result } = payload.data;
    if (!result.ok) return { ok: false, reason: result.reason };
    const wireFiles = "files" in result ? result.files : result.puts;
    const deletes = "deletes" in result ? result.deletes : [];
    const files: Record<string, string | Uint8Array> = {};
    try {
      for (const file of wireFiles) {
        files[file.path] = base64ToBytes(file.contentBase64);
      }
    } catch (cause) {
      // Runs inside the pump's loop, so a throw would stop the pump. Fail the
      // round-trip instead.
      const reason = cause instanceof Error ? cause.message : String(cause);
      return {
        ok: false,
        reason: `supervisor ${payload.type}: decode failed: ${reason}`,
      };
    }
    return { ok: true, files, deletes };
  }

  function resolveParkedResponse(
    child: Child,
    data: Extract<
      ControlPayload,
      { type: "parked-correlations.response" }
    >["data"],
  ): void {
    if (!child.pendingParkedQueries.answer(data.requestId, data.parked)) {
      logger.warn`parked-correlations.response landed with no pending entry; requestId=${data.requestId} dropped`;
    }
  }

  // `unreachable` when the send fails or the cohort is torn down first.
  async function queryParkedCorrelations(
    child: Child,
    onParked?: (parked: ParkedCorrelations) => void,
  ): Promise<ParkedCorrelations | "timeout" | "unreachable"> {
    const requestId = `pc-${String((parkedQuerySeq += 1))}`;
    const responded = child.pendingParkedQueries.open(
      requestId,
      onParked,
    ).promise;
    // A wedged-but-alive child never tears its cohort down, so the abort
    // settle would never fire.
    let timeoutHandle: unknown;
    const watchdog = new Promise<"timeout">((resolve) => {
      timeoutHandle = readySetTimer(() => {
        if (child.pendingParkedQueries.drop(requestId)) {
          logger.warn`reEmitParkedCorrelations: requestId=${requestId} did not respond within ${String(parkedQueryWatchdogMs)}ms; re-registration retries on the next re-establishment`;
        }
        resolve("timeout");
      }, parkedQueryWatchdogMs);
    });
    let outcome: ParkedCorrelations | null | "timeout";
    try {
      // A wedged child can block the send too, so the watchdog bounds it.
      outcome = await Promise.race([
        child.controlSender
          .send({
            type: "parked-correlations.request",
            data: { requestId },
          })
          .then(() => responded),
        watchdog,
      ]);
    } catch (cause) {
      child.pendingParkedQueries.drop(requestId);
      readyClearTimer(timeoutHandle);
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.warn`reEmitParkedCorrelations query failed: ${message}; re-registration retries on the next re-establishment`;
      return "unreachable";
    }
    readyClearTimer(timeoutHandle);
    return outcome ?? "unreachable";
  }

  // Only the child that asked for the write can answer, and a send to a dead
  // child's pipe succeeds with no answer coming. The wait holds the repo lock,
  // so it also ends when the child exits.
  async function childRoundTrip(
    child: Child,
    requestId: string,
    frame: ControlPayload,
  ): Promise<ChildWriteContent> {
    const childGone = `supervisor ${frame.type}: the workflow child that asked for this write is gone`;
    if (!isCurrentChild(child)) throw new Error(childGone);
    const answered = child.pendingMerges.open(requestId);
    void child.controlSender.send(frame).catch((cause) => {
      const reason = cause instanceof Error ? cause.message : String(cause);
      answered.settle({
        ok: false,
        reason: `supervisor ${frame.type} send failed: ${reason}`,
      });
    });
    let result: ChildWriteResult | undefined;
    try {
      result = await raceAbort(child.exitSignal, answered.promise);
    } finally {
      child.pendingMerges.drop(requestId);
    }
    if (result === undefined) throw new Error(childGone);
    if (!result.ok) {
      throw new Error(
        `supervisor ${frame.type}: child failed: ${result.reason}`,
      );
    }
    return { files: result.files, deletes: result.deletes };
  }

  return {
    replyHandlers,
    settleChildAwaiters,
    queryParkedCorrelations,
    childRoundTrip,
  };
}

function base64ToBytes(value: string): Uint8Array {
  return base64Decode(value);
}
