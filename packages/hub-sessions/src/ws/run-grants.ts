import { getLogger } from "@intx/log";
import { parseRunAddress } from "@intx/types";
import type { CredentialDelivery } from "@intx/types/credential-delivery";
import type { HubFrame, RunGrantsFrame } from "@intx/types/sidecar";
import type { AllocatedSidecarTarget } from "./sidecar-contracts";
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
  // Best-effort and never throws: it runs on the reconnect replay and ahead
  // of a committed trigger, where a throw would drop the pending mail. A
  // fault degrades to null, and each consumer that declares the hub handle
  // then fails closed when its step is built.
  async function loadRunCredentials(
    runId: string,
    placement: AllocatedSidecarTarget,
  ): Promise<CredentialDelivery | null> {
    if (lookups.loadRunCredentials === undefined) return null;
    try {
      return await lookups.loadRunCredentials(runId, placement);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      logger.error`Failed to load hub credentials for run ${runId}; sending its grants without them: ${message}`;
      return null;
    }
  }

  // Reload the committed grants so a decision committed after the enqueue
  // rides the trigger and a redelivered trigger does not restore older ones.
  // No run principal means the run is gone, so the trigger fails closed with
  // no grants. Only an unwired lookup or a fault falls back to `held`.
  async function currentTriggerGrants(
    runId: string,
    held: RunGrantsFrame["stepGrants"],
  ): Promise<RunGrantsFrame["stepGrants"]> {
    const result = await loadRunGrants(runId);
    if (!result.loaded) return held;
    return result.stepGrants === null ? [] : result.stepGrants;
  }

  // Never throws, like `loadRunCredentials`: a throw would drop the signal or
  // trigger it runs ahead of. `stepGrants` is null when the run has no run
  // principal.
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

  // The `run.grants` frame that precedes a `signal.deliver`. A decision
  // commits its grant change before its signal is sent, so the frame carries
  // it. The caller sends frame and signal with no await between them, so the
  // sidecar applies the grants first on its ordered per-address lane. Two
  // concurrent sends can land an older load after a newer one; the sidecar
  // keeps the last frame. Only the deployment's own run gets a frame: one for
  // another run id would leak that run's grants to this address.
  async function signalGrantsFrame(
    agentAddress: string,
    placement: AllocatedSidecarTarget,
    runId: string,
  ): Promise<Extract<HubFrame, { type: "run.grants" }> | undefined> {
    if (runId !== parseRunAddress(agentAddress)?.runId) return undefined;
    const loaded = await loadRunGrants(runId);
    if (!loaded.loaded || loaded.stepGrants === null) return undefined;
    const stepGrants = loaded.stepGrants;
    const credentials = await loadRunCredentials(runId, placement);
    return runGrantsFrame(
      agentAddress,
      placement.generation,
      { runId, stepGrants },
      credentials,
    );
  }

  return { loadRunCredentials, currentTriggerGrants, signalGrantsFrame };
}
