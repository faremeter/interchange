import { type } from "arktype";

import { getLogger } from "@intx/log";
import {
  WriteNotDurableError,
  type WorkflowRunWorkflowProcessPrincipal,
} from "@intx/hub-sessions/substrate";
import { RepoId } from "@intx/types/repo";

import type { ControlPayload } from "../ipc/control-payloads";
import type { ControlChannelSender } from "../ipc/control-sender";

import type { createDispatchTelemetry } from "./dispatch-telemetry";
import { compactRunEvents } from "./run-event-compaction";
import type { SubprocessHandle, WorkflowSupervisorBindings } from "./types";

// The supervisor's category, so log filters keyed on it keep matching.
const logger = getLogger(["workflow-host", "supervisor"]);

export type ProxiedWriteRequest = Extract<
  ControlPayload,
  { type: "substrate.write-delta.request" }
>["data"];

export type ChildDelta = {
  puts: Record<string, string | Uint8Array>;
  deletes: readonly string[];
};

export type ChildDeltaResult =
  | ({ ok: true } & ChildDelta)
  | { ok: false; reason: string };

/** What a proxied write reads of the child that asked for it. */
export type ProxyChild = {
  readonly controlSender: ControlChannelSender;
  readonly handle: SubprocessHandle;
};

/**
 * What the write proxy needs of the supervisor around it. Every read is
 * synchronous, so a check and the step it guards stay in one turn.
 */
export interface SubstrateProxyHost<Child extends ProxyChild> {
  /** Whether `child` still speaks for its runs. */
  readonly acceptsRequestsFrom: (child: Child) => boolean;
  /** A frame-level protocol violation on the child's channel. */
  readonly onChildCrash: (handle: SubprocessHandle, reason: string) => void;
  /** Ask the child for a write's content over its control channel. */
  readonly roundTrip: (
    child: Child,
    requestId: string,
    frame: ControlPayload,
  ) => Promise<ChildDelta>;
  /** A dispatch is in flight. */
  readonly isDispatching: () => boolean;
  readonly noteStandbyProgress: () => void;
}

/**
 * The child's repository writes, which the supervisor commits on its behalf,
 * the folds of the runs they end, and every write started off the control
 * pump, which standby and shutdown wait for.
 */
export function createSubstrateProxy<Child extends ProxyChild>(deps: {
  bindings: Pick<WorkflowSupervisorBindings, "repoStore" | "anchorRunId">;
  telemetry: Pick<
    ReturnType<typeof createDispatchTelemetry>,
    "classifyProxiedWriteLeg" | "legMarkStart" | "legMarkEnd"
  >;
  host: SubstrateProxyHost<Child>;
}) {
  const { bindings, host } = deps;
  const { classifyProxiedWriteLeg, legMarkStart, legMarkEnd } = deps.telemetry;
  const { acceptsRequestsFrom, onChildCrash, roundTrip, isDispatching } = host;

  // Repository writes started off the control pump. Each promise settles
  // without rejecting; its handler logs any failure.
  const detachedWrites = new Set<Promise<unknown>>();
  const ownedWrites: ReadonlySet<Promise<unknown>> = detachedWrites;
  // Set once shutdown has waited for the last of them. A write started after
  // that would land after the host may have removed the run's repository.
  let detachedWritesClosed = false;

  function ownDetachedWrite(write: Promise<unknown>): void {
    detachedWrites.add(write);
    void write.then(() => {
      detachedWrites.delete(write);
      host.noteStandbyProgress();
    });
  }

  function writesClosed(): boolean {
    return detachedWritesClosed;
  }

  function closeDetachedWrites(): void {
    detachedWritesClosed = true;
  }

  // Folds of ended runs. A fold commits under the repository lock, so one that
  // arrives while a dispatch is in flight waits for it rather than delay the
  // dispatch's own writes. A standby attempt runs them in its final check so
  // its recorded tip holds them. One queued after the writes close is left to
  // the boot sweep.
  const queuedFolds: Parameters<typeof compactRunEvents>[0][] = [];

  function foldEndedRun(fold: Parameters<typeof compactRunEvents>[0]): void {
    queuedFolds.push(fold);
    if (!isDispatching()) startQueuedFolds();
  }

  function startQueuedFolds(): void {
    if (detachedWritesClosed) return;
    for (const fold of queuedFolds.splice(0)) {
      ownDetachedWrite(
        compactRunEvents(fold).catch((cause: unknown) => {
          logger.warn`compaction of run ${fold.runId} failed: ${cause instanceof Error ? cause.message : String(cause)}`;
        }),
      );
    }
  }

  function hasQueuedFolds(): boolean {
    return queuedFolds.length > 0;
  }

  // The child answers the delta request on the same pump that sent the
  // request, so the pump must keep reading while the write runs.
  function submitWrite(
    child: Child,
    request: ProxiedWriteRequest,
    source: "pump" | "standby",
  ): void {
    ownDetachedWrite(
      handleSubstrateWriteRequest(child, request).catch((cause: unknown) => {
        const message = cause instanceof Error ? cause.message : String(cause);
        if (source === "standby") {
          logger.error`handler of a write the standby fence held crashed: ${message}`;
        } else {
          logger.error`substrate.write-delta.request handler crashed: ${message}`;
        }
      }),
    );
  }

  async function handleSubstrateWriteRequest(
    child: Child,
    data: ProxiedWriteRequest,
  ): Promise<void> {
    if (!acceptsRequestsFrom(child)) {
      // The write must not land for a child that is gone or going.
      logger.warn`substrate.write-delta.request from a child that is no longer active; requestId=${data.requestId} dropped (child waiter will fail on pipe close)`;
      return;
    }
    const controlSender = child.controlSender;
    const validatedRepoId = RepoId(data.repoId);
    if (validatedRepoId instanceof type.errors) {
      onChildCrash(
        child.handle,
        `substrate.write-delta.request repoId failed validation: ${validatedRepoId.summary}`,
      );
      return;
    }
    if (validatedRepoId.kind !== "workflow-run") {
      await controlSender.send({
        type: "substrate.write.response",
        data: {
          requestId: data.requestId,
          result: {
            ok: false,
            reason: `supervisor substrate.write-delta.request: repoId.kind must be "workflow-run", got ${JSON.stringify(validatedRepoId.kind)}`,
          },
        },
      });
      return;
    }
    // The workflow-run kind handler authorizes `runs/<runId>/` writes, and
    // pins a `self` CancelRequested, to the `workflow-process` principal.
    const writePrincipal: WorkflowRunWorkflowProcessPrincipal = {
      kind: "workflow-process",
      anchorRunId: bindings.anchorRunId,
    };
    const legClassification = classifyProxiedWriteLeg(
      data.changedPathPrefixes ?? [],
    );
    if (legClassification !== null) {
      legMarkStart(legClassification.messageId, legClassification.leg);
    }
    // Fold each run the commit ended into one events.jsonl. A failed fold
    // leaves the per-event form, which readers handle, and the boot sweep
    // seals a run whose fold was cut off. The fold adds no terminal event, so
    // it does not seal again.
    const sealTerminalRuns = (runs: readonly { runId: string }[]): void => {
      for (const { runId } of runs) {
        foldEndedRun({
          substrate: bindings.repoStore,
          repoId: validatedRepoId,
          ref: data.ref,
          anchorRunId: bindings.anchorRunId,
          runId,
        });
      }
    };
    try {
      const { commitSha, newlyTerminalRuns } =
        await bindings.repoStore.writeTreeDelta(
          writePrincipal,
          validatedRepoId,
          data.ref,
          {
            changedPathPrefixes:
              data.changedPathPrefixes === null
                ? undefined
                : new Set(data.changedPathPrefixes),
            message: data.message,
            computeDelta: (parentCommitSha) =>
              roundTrip(child, data.requestId, {
                type: "substrate.delta.request",
                data: { requestId: data.requestId, parentCommitSha },
              }),
          },
        );
      // Before the response, so the leg excludes the dispatch's markConsumed.
      if (legClassification !== null) {
        legMarkEnd(legClassification.messageId, legClassification.leg);
      }
      await controlSender.send({
        type: "substrate.write.response",
        data: {
          requestId: data.requestId,
          result: { ok: true, commitSha },
        },
      });
      sealTerminalRuns(newlyTerminalRuns);
    } catch (cause) {
      // The commit landed, so the runs it ended are sealed though the write
      // fails.
      if (cause instanceof WriteNotDurableError)
        sealTerminalRuns(cause.result.newlyTerminalRuns);
      const reason = cause instanceof Error ? cause.message : String(cause);
      await controlSender.send({
        type: "substrate.write.response",
        data: {
          requestId: data.requestId,
          result: { ok: false, reason },
        },
      });
    }
  }

  return {
    submitWrite,
    ownDetachedWrite,
    detachedWrites: ownedWrites,
    writesClosed,
    closeDetachedWrites,
    startQueuedFolds,
    hasQueuedFolds,
  };
}
