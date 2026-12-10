import { getLogger } from "@intx/log";
import { parseRunAddress } from "@intx/types";
import type { CredentialDelivery } from "@intx/types/credential-delivery";
import type { HubFrame, RunGrantsFrame } from "@intx/types/sidecar";
import type { SidecarLookups } from "./sidecar-events";

const logger = getLogger(["hub", "ws", "sidecar"]);

export type TriggerGrants = {
  runId: string;
  stepGrants: RunGrantsFrame["stepGrants"];
  senderIdentities?: RunGrantsFrame["senderIdentities"];
};

export function runGrantsFrame(
  agentAddress: string,
  generation: number,
  grants: TriggerGrants,
  credentials: CredentialDelivery | null,
): Extract<HubFrame, { type: "run.grants" }> {
  return {
    type: "run.grants",
    agentAddress,
    generation,
    runId: grants.runId,
    stepGrants: grants.stepGrants,
    ...(grants.senderIdentities !== undefined
      ? { senderIdentities: grants.senderIdentities }
      : {}),
    ...(credentials !== null ? { credentials } : {}),
  };
}

export type RunGrantsLoader = ReturnType<typeof createRunGrantsLoader>;

/** A run's committed grants and hub credentials, loaded for a send. */
export function createRunGrantsLoader(lookups: SidecarLookups) {
  // The run's hub credentials for a `run.grants` barrier, or null when the
  // run has none or no loader is wired. The tokens are minted when the first
  // trigger commits the run principal, which every barrier follows.
  //
  // Best-effort and NEVER throws, like `resolveSenderKey`: it runs on the
  // reconnect replay and ahead of a committed trigger, where a throw would
  // drop the pending mail. A fault is logged and degrades to null, so the
  // barrier carries no hub credentials and each consumer that declares the
  // hub handle fails closed when its step is built.
  async function loadRunCredentials(
    runId: string,
  ): Promise<CredentialDelivery | null> {
    if (lookups.loadRunCredentials === undefined) return null;
    try {
      return await lookups.loadRunCredentials(runId);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      logger.error`Failed to load hub credentials for run ${runId}; sending its grants without them: ${message}`;
      return null;
    }
  }

  // A trigger's grants as of now: the run's committed grants when the lookup
  // loads them, so a decision that committed after the enqueue rides the
  // trigger and a queued or redelivered trigger does not restore older grants.
  // A trigger is always for the deployment's own run, so a load that finds no
  // run principal means the run or its principal is gone: the trigger then
  // carries no grants and fails closed. Only an unwired lookup or a load
  // fault falls back to the grants the trigger already holds.
  async function currentTriggerGrants(
    runId: string,
    held: RunGrantsFrame["stepGrants"],
  ): Promise<RunGrantsFrame["stepGrants"]> {
    const result = await loadRunGrants(runId);
    if (!result.loaded) return held;
    return result.stepGrants === null ? [] : result.stepGrants;
  }

  // Best-effort and NEVER throws, like `loadRunCredentials`: it runs ahead of
  // a committed signal or trigger, where a throw would drop it. An unwired
  // lookup or a fault (logged) reports `loaded: false`; a load reports the
  // run's committed grants, or null when the run has no run principal.
  async function loadRunGrants(
    runId: string,
  ): Promise<
    | { loaded: true; stepGrants: RunGrantsFrame["stepGrants"] | null }
    | { loaded: false }
  > {
    if (lookups.loadRunGrants === undefined) return { loaded: false };
    try {
      return {
        loaded: true,
        stepGrants: await lookups.loadRunGrants(runId),
      };
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      logger.error`Failed to load the grants of run ${runId}; sending without the current grants: ${message}`;
      return { loaded: false };
    }
  }

  // The `run.grants` frame that precedes a `signal.deliver`: the run's
  // committed grants and hub credentials, loaded now. A decision commits its
  // grant change before its signal is sent, so the frame carries it, and a
  // retried signal carries it again. The caller sends the frame and the signal
  // back-to-back with no await between them, so the sidecar applies the
  // grants first on its ordered per-address lane. Two concurrent sends for
  // one run are not ordered by when they loaded, so an older load can still
  // land after a newer one; the sidecar keeps the last frame. Only the
  // deployment's own run gets the frame: a frame for another run id would
  // carry that run's grants to this address. Undefined when no frame is sent.
  async function signalGrantsFrame(
    agentAddress: string,
    generation: number,
    runId: string,
  ): Promise<Extract<HubFrame, { type: "run.grants" }> | undefined> {
    if (runId !== parseRunAddress(agentAddress)?.runId) return undefined;
    const loaded = await loadRunGrants(runId);
    if (!loaded.loaded || loaded.stepGrants === null) return undefined;
    const stepGrants = loaded.stepGrants;
    const credentials = await loadRunCredentials(runId);
    return runGrantsFrame(
      agentAddress,
      generation,
      { runId, stepGrants },
      credentials,
    );
  }

  return { loadRunCredentials, currentTriggerGrants, signalGrantsFrame };
}
