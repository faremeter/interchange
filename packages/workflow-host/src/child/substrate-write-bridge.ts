// Child-side substrate-write bridge.
//
// The workflow-process child holds no write authority over the
// workflow-run repo's ref. The hub linearizes writes at the ref tip;
// a child that opened its own substrate would race the supervisor's
// inbox / processing / consumed writes at the same ref. The supervisor
// owns the write contract; the child proxies its `writeTreeDelta`
// calls over the control IPC into the supervisor's substrate.
//
// Lifecycle of one proxied write:
//
//   1. The child's proxy `RepoStore.writeTreeDelta` mints a `requestId`,
//      registers a pending entry holding the caller's `computeDelta`
//      closure plus resolve/reject hooks, and emits
//      `substrate.write-delta.request` upstream.
//   2. The supervisor receives the request and invokes its own wrapped
//      `writeTreeDelta` against the supervisor's repoStore. Inside the
//      supervisor's delta callback, the supervisor sends
//      `substrate.delta.request` back to the child carrying only the
//      parent commit it pinned.
//   3. The bridge reads that commit through the pending entry's closure
//      and replies with `substrate.delta.response`, which holds only the
//      files the write puts and the paths it deletes, so an append moves
//      only what it adds.
//   4. The supervisor's delta callback returns the decoded delta; the
//      substrate commits the prospective tree under the per-repo lock.
//   5. The supervisor sends `substrate.write.response` with the
//      resulting `commitSha` (or the structured failure). The bridge
//      resolves / rejects the pending awaiter; the child's substrate
//      proxy returns the result to its caller.
//
// The bridge does NOT serialize the closure: the closure lives in the
// child's address space, so the delta computation always runs here.

import { getLogger } from "@intx/log";
import { base64Encode } from "@intx/types/base64";

import type {
  ControlChannelSender,
  ControlPayload,
} from "../ipc/control-channel";

import { createPendingRequestCore } from "./pending-request";

const logger = getLogger(["workflow-host", "child", "substrate-write-bridge"]);

/**
 * Arguments the bridge takes per `writeTreeDelta` call. `computeDelta`
 * receives the parent commit the supervisor pinned under its repo lock
 * and returns the files to write and the paths to delete; the caller
 * reads the parent tree itself, so no tree content crosses the IPC.
 */
export interface SubstrateDeltaWriteRequest {
  repoId: { kind: string; id: string };
  ref: string;
  changedPathPrefixes: ReadonlySet<string> | undefined;
  message: string;
  computeDelta: (parentCommitSha: string | null) => Promise<{
    puts: Record<string, string | Uint8Array>;
    deletes: readonly string[];
  }>;
}

/**
 * Bridge surface the child's substrate proxy reaches into. `submitDelta`
 * sends a `substrate.write-delta.request` upstream and resolves once the
 * supervisor's matching `substrate.write.response` lands. The
 * `handleDeltaRequest` and `handleWriteResponse` hooks are the
 * receiver-side entry points the child's control loop invokes when the
 * corresponding downstream frames arrive.
 *
 * `cancelAll` is the cleanup hook the control loop invokes on any
 * exit path so a pending write does not leak an awaiter when the
 * supervisor has torn the IPC down.
 */
export interface ChildSubstrateWriteBridge {
  submitDelta(req: SubstrateDeltaWriteRequest): Promise<{ commitSha: string }>;
  handleDeltaRequest(
    data: Extract<ControlPayload, { type: "substrate.delta.request" }>["data"],
  ): void;
  handleWriteResponse(
    data: Extract<ControlPayload, { type: "substrate.write.response" }>["data"],
  ): void;
  cancelAll(reason: string): void;
  readonly pendingCount: number;
}

export interface CreateChildSubstrateWriteBridgeOpts {
  upstreamSender: ControlChannelSender;
  /**
   * Optional `requestId` allocator. Production wires a per-instance
   * monotonic counter plus a random suffix; tests inject a
   * deterministic factory so the upstream frame's `requestId` is
   * predictable.
   */
  allocateRequestId?: () => string;
}

/**
 * Construct the child-side substrate-write bridge. Pending writes
 * live in the shared pending-request core keyed by `requestId`; the
 * bridge resolves the awaiter when the supervisor's matching
 * `substrate.write.response` lands.
 *
 * The supervisor may emit zero or more `substrate.delta.request` frames
 * per pending write. The bridge answers each through the pending entry's
 * closure. The pending entry stays alive until the terminal write
 * response lands.
 */
export function createChildSubstrateWriteBridge(
  opts: CreateChildSubstrateWriteBridgeOpts,
): ChildSubstrateWriteBridge {
  const pending = createPendingRequestCore<
    { commitSha: string },
    SubstrateDeltaWriteRequest
  >({
    label: "workflow-child substrate write",
    allocatorPrefix: "sw",
    allocateRequestId: opts.allocateRequestId,
  });

  return {
    get pendingCount() {
      return pending.pendingCount;
    },
    async submitDelta(req) {
      const { requestId, promise } = pending.register(req);
      try {
        await opts.upstreamSender.send({
          type: "substrate.write-delta.request",
          data: {
            requestId,
            repoId: { kind: req.repoId.kind, id: req.repoId.id },
            ref: req.ref,
            changedPathPrefixes:
              req.changedPathPrefixes === undefined
                ? null
                : [...req.changedPathPrefixes],
            message: req.message,
          },
        });
      } catch (cause) {
        pending.discard(requestId);
        throw pending.sendFailedError(requestId, cause);
      }
      return promise;
    },
    handleDeltaRequest(data) {
      // Always answer, with a structured failure when the delta cannot be
      // computed, so the supervisor's callback does not wedge waiting on a
      // response that will never come.
      void (async () => {
        let result: Extract<
          ControlPayload,
          { type: "substrate.delta.response" }
        >["data"]["result"];
        const entry = pending.get(data.requestId);
        if (entry === undefined) {
          logger.warn`substrate.delta.request landed with no pending entry; requestId=${data.requestId} dropped`;
          result = {
            ok: false,
            reason: pending.noPendingError(data.requestId).message,
          };
        } else {
          try {
            const delta = await entry.meta.computeDelta(data.parentCommitSha);
            result = {
              ok: true,
              puts: encodeFiles(delta.puts),
              deletes: [...delta.deletes],
            };
          } catch (cause) {
            result = {
              ok: false,
              reason: cause instanceof Error ? cause.message : String(cause),
            };
          }
        }
        try {
          await opts.upstreamSender.send({
            type: "substrate.delta.response",
            data: { requestId: data.requestId, result },
          });
        } catch (cause) {
          const msg = cause instanceof Error ? cause.message : String(cause);
          logger.error`reply to substrate.delta.request upstream send failed: ${msg}`;
        }
      })();
    },
    handleWriteResponse(data) {
      const entry = pending.settle(data.requestId);
      if (entry === undefined) {
        logger.warn`substrate.write.response landed with no pending entry; requestId=${data.requestId} dropped`;
        return;
      }
      if (data.result.ok) {
        entry.resolve({ commitSha: data.result.commitSha });
        return;
      }
      entry.reject(pending.rejectedError(data.requestId, data.result.reason));
    },
    cancelAll(reason: string) {
      pending.cancelAll(reason);
    },
  };
}

function encodeFiles(
  files: Record<string, string | Uint8Array>,
): { path: string; contentBase64: string }[] {
  const out: { path: string; contentBase64: string }[] = [];
  for (const [path, content] of Object.entries(files)) {
    const bytes =
      typeof content === "string" ? new TextEncoder().encode(content) : content;
    out.push({ path, contentBase64: base64Encode(bytes) });
  }
  return out;
}
