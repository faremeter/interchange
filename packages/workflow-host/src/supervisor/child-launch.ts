// Starts a workflow-process child and wires its channels. The first spawn
// and every respawn launch their child here, then run their own handshake.

import { generateKeyPair } from "@intx/crypto";
import { getLogger } from "@intx/log";

import {
  createControlChannelSender,
  type ControlChannelSender,
} from "../ipc/control-sender";
import { generateChannelId, generateHmacKey } from "../ipc/crypto";
import { receiveControlChannel } from "../ipc/control-receiver";
import { receiveEventChannel, type EventPayload } from "../ipc/event-channel";
import type { ControlPayload } from "../ipc/control-payloads";

import {
  type ChildDefinitionReport,
  waitForDefinition,
} from "./child-handshake";
import { DEFAULT_KILL_TIMEOUT_MS, killChildHandle } from "./child-termination";
import { buildChildSpawnEnv } from "./spawn-env";
import type {
  SubprocessHandle,
  SubprocessSpawner,
  WorkflowSupervisorBindings,
} from "./types";

// The supervisor's category, so log filters keyed on it keep matching.
const logger = getLogger(["workflow-host", "supervisor"]);

/** A launched child's process handle and the channels wired to it. */
export interface ChildWiring {
  handle: SubprocessHandle;
  controlSender: ControlChannelSender;
  channelId: string;
  eventPump: Promise<void>;
}

export interface LaunchedChild {
  wiring: ChildWiring;
  /**
   * The child's upstream control frames. The handshake reads the definition
   * and `ready` frames off it, then the supervisor's pump reads the rest.
   */
  controlIncoming: AsyncGenerator<ControlPayload, void, void>;
  /** The child's checked `definition` report, its first upstream frame. */
  definitionPromise: Promise<ChildDefinitionReport>;
}

export interface LaunchChildOpts {
  bindings: Pick<
    WorkflowSupervisorBindings,
    | "ipcKeyPairFactory"
    | "substrateEnv"
    | "anchorRunId"
    | "deploymentMailAddress"
  >;
  spawn: SubprocessSpawner;
  /** The approved hash, passed to the child and checked against its report. */
  definitionHash: string;
  onInferenceEvent: (event: EventPayload) => void;
  /** Called on a frame-level protocol violation on either channel. */
  onCrash: (handle: SubprocessHandle, reason: string) => void;
  /** The caller's timers, for the kill when wiring fails after the spawn. */
  setTimer: (cb: () => void, ms: number) => unknown;
  clearTimer: (handle: unknown) => void;
}

/**
 * Mint the child's IPC identity, spawn it, wire both channels and start the
 * event pump. The spawner throws synchronously when it cannot start the
 * child. The child is not yet trusted: its definition is unchecked.
 */
export async function launchChild(
  opts: LaunchChildOpts,
): Promise<LaunchedChild> {
  const channelId = generateChannelId();
  const hmacKey = generateHmacKey();
  const ipcKeypair = await (
    opts.bindings.ipcKeyPairFactory ?? generateKeyPair
  )();
  const env = buildChildSpawnEnv({
    substrateEnv: opts.bindings.substrateEnv,
    channelId,
    hmacKey,
    hostPublicKey: ipcKeypair.publicKey,
    anchorRunId: opts.bindings.anchorRunId,
    deploymentMailAddress: opts.bindings.deploymentMailAddress,
    definitionHash: opts.definitionHash,
  });
  const handle = opts.spawn({ env });
  try {
    return wireChild(handle, channelId, hmacKey, ipcKeypair.privateKey, opts);
  } catch (cause) {
    // No state record owns the handle yet, so no teardown would kill it.
    await killChildHandle(handle, DEFAULT_KILL_TIMEOUT_MS, {
      setTimer: opts.setTimer,
      clearTimer: opts.clearTimer,
      logger,
    });
    throw cause;
  }
}

function wireChild(
  handle: SubprocessHandle,
  channelId: string,
  hmacKey: Uint8Array,
  privateKeySeed: Uint8Array,
  opts: LaunchChildOpts,
): LaunchedChild {
  const controlSender = createControlChannelSender({
    privateKeySeed,
    channelId,
    writer: handle.controlWriter,
  });
  const controlIncoming = receiveControlChannel({
    publicKey: { bootstrapFromDefinition: true },
    channelId,
    reader: handle.controlReader,
    onCrash: (reason) => {
      opts.onCrash(handle, reason);
    },
  });
  const definitionPromise = waitForDefinition(
    controlIncoming,
    opts.definitionHash,
  );
  // Attached at creation: the handshake races this promise only after an
  // await, and a child that exits before then rejects it.
  void definitionPromise.catch(() => undefined);

  const eventIter = receiveEventChannel({
    hmacKey,
    channelId,
    reader: handle.eventReader,
    onCrash: (reason) => {
      opts.onCrash(handle, reason);
    },
  });
  const eventPump = pumpEvents(eventIter, opts.onInferenceEvent);

  return {
    wiring: { handle, controlSender, channelId, eventPump },
    controlIncoming,
    definitionPromise,
  };
}

/** Feed event-channel frames to the host sink until the channel ends. */
async function pumpEvents(
  iter: AsyncGenerator<EventPayload, void, void>,
  onInferenceEvent: (event: EventPayload) => void,
): Promise<void> {
  for await (const event of iter) {
    onInferenceEvent(event);
  }
}
