import { getLogger } from "@intx/log";

import type { CredentialDelivery } from "@intx/types/credential-delivery";
import { deriveWorkflowRunId } from "@intx/types/workflow-run-id";

import { mergeCredentialDelivery } from "../child/credential-cell";
import type { AuthoritySetData } from "../ipc/control-payloads";
import type { ControlChannelSender } from "../ipc/control-sender";

import {
  type CredentialsSnapshot,
  toCredentialsSnapshotPayload,
} from "./credentials";
import type { WorkflowSupervisorBindings } from "./types";

// The supervisor's category, so log filters keyed on it keep matching.
const logger = getLogger(["workflow-host", "supervisor"]);

/**
 * A grants snapshot for a child, and the authority revision it was read at.
 * `failed` marks a read that threw: a new child then gets no snapshot, and a
 * resend keeps the child's current one.
 */
export type ReadAuthority = {
  snapshot: CredentialsSnapshot | null;
  revision: number;
  failed: boolean;
};

export type DeliverCredentialsOpts = {
  /**
   * The refreshed credential material and per-handle descriptors. The child
   * MERGES this into its cell (materials upsert by credentialId, bindings by
   * consumer-and-handle); it does not evict by omission.
   */
  delivery: CredentialDelivery;
  /**
   * CredentialIds to drop from the child's cell (a deletion or a deliberate
   * revocation). The child removes each id's material and any binding that
   * references it. A pure revocation pairs an empty `delivery` with these ids.
   */
  revoke?: string[];
};

/**
 * The supervisor's mirror of the credentials it delivered, the revision of
 * the authority it hands a child, and the `authority.set` frame built from
 * them.
 */
export function createAuthority(deps: {
  bindings: Pick<
    WorkflowSupervisorBindings,
    | "credentialDelivery"
    | "onRunStart"
    | "anchorRunId"
    | "deploymentMailAddress"
  >;
  requireStepIds: () => readonly string[];
  liveControlSender: () => ControlChannelSender | null;
}) {
  const { bindings, requireStepIds, liveControlSender } = deps;
  // Seeds every spawn and pre-trigger barrier. `deliverCredentials` mutates it,
  // so re-assertion must read this and not the frozen
  // `bindings.credentialDelivery`, which would re-add evicted credentials and
  // drop runtime updates. Normalized with the child's merge so it matches the
  // child's cell. Outside `state` so it survives phase transitions.
  let currentCredentialDelivery: CredentialDelivery | null =
    bindings.credentialDelivery !== undefined
      ? mergeCredentialDelivery(null, bindings.credentialDelivery, undefined)
      : null;
  // Bumped by every grants refresh and every mirror change, also one that
  // reaches no child. A new child whose `authority.set` was built at an older
  // revision gets the frame again once it is the live target, so an update
  // that arrived while it was starting or recycling is not lost.
  let authorityRevision = 0;

  function credentialDelivery(): CredentialDelivery | null {
    return currentCredentialDelivery;
  }

  function getAuthorityRevision(): number {
    return authorityRevision;
  }

  // The next barrier or respawn reads the durable grants even if this
  // refresh misses the child.
  async function deliverGrants(runId: string): Promise<"pushed" | "skipped"> {
    authorityRevision += 1;
    if (liveControlSender() === null) return "skipped";
    try {
      const snapshot = await bindings.onRunStart({
        runId,
        anchorRunId: bindings.anchorRunId,
        stepIds: requireStepIds(),
      });
      if (snapshot === null) {
        logger.warn`deliverGrants: run ${runId} has no grants file; nothing to refresh`;
        return "skipped";
      }
      const sender = liveControlSender();
      if (sender === null) return "skipped";
      await sender.send({
        type: "grants-updated",
        data: { snapshot: toCredentialsSnapshotPayload(snapshot) },
      });
      return "pushed";
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.error`deliverGrants refresh failed for run ${runId}; the durable grants file still governs the next barrier and the next child's authority.set: ${message}`;
      return "skipped";
    }
  }

  async function deliverCredentials(
    opts: DeliverCredentialsOpts,
  ): Promise<void> {
    // Advanced in every phase, so a credential revoked while no child is live
    // stays gone when the next one starts.
    const next = mergeCredentialDelivery(
      currentCredentialDelivery,
      opts.delivery,
      opts.revoke,
    );
    // Before the send: an `authority.set` resend builds its frame from the
    // mirror and re-reads if the revision moved, so it never replaces the
    // child's cell with an older mirror after this frame.
    currentCredentialDelivery = next;
    authorityRevision += 1;
    // Any other phase has a dying or absent child; the next one is seeded from
    // the mirror.
    const sender = liveControlSender();
    if (sender !== null) {
      await sender.send({
        type: "credentials-updated",
        data: {
          delivery: opts.delivery,
          ...(opts.revoke !== undefined ? { revoke: opts.revoke } : {}),
        },
      });
    }
  }

  // The grants snapshot for a child's `authority.set`: the run's own grants
  // file, which is none before the run's first trigger, and none when the read
  // fails, so a new child's step that needs grants fails closed. The revision
  // is read before the grants, so an update during the read counts as newer.
  async function readAuthority(): Promise<ReadAuthority> {
    const revision = authorityRevision;
    try {
      const snapshot = await bindings.onRunStart({
        runId: deriveWorkflowRunId(bindings.deploymentMailAddress),
        anchorRunId: bindings.anchorRunId,
        stepIds: requireStepIds(),
      });
      return { snapshot, revision, failed: false };
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.error`grants read for ${bindings.deploymentMailAddress} failed: ${message}`;
      return { snapshot: null, revision, failed: true };
    }
  }

  // The `authority.set` data. `keep` omits the snapshot, so the child keeps
  // the one it holds and replaces only its material.
  function authorityData(
    snapshot: CredentialsSnapshot | null | "keep",
  ): AuthoritySetData {
    if (snapshot === "keep") return { delivery: currentCredentialDelivery };
    return {
      snapshot:
        snapshot === null ? null : toCredentialsSnapshotPayload(snapshot),
      delivery: currentCredentialDelivery,
    };
  }

  function sendAuthority(
    sender: ControlChannelSender,
    snapshot: CredentialsSnapshot | null | "keep",
  ): Promise<void> {
    return sender.send({
      type: "authority.set",
      data: authorityData(snapshot),
    });
  }

  // Send the live child its whole authority again, for an update that reached
  // the supervisor while that child was starting or recycling. A refresh during
  // the read may already have sent newer grants, so the read repeats until no
  // update lands during it.
  async function resendAuthority(): Promise<void> {
    for (;;) {
      if (liveControlSender() === null) return;
      const { snapshot, revision, failed } = await readAuthority();
      if (revision !== authorityRevision) continue;
      const sender = liveControlSender();
      if (sender === null) return;
      await sendAuthority(sender, failed ? "keep" : snapshot);
      return;
    }
  }

  return {
    credentialDelivery,
    authorityRevision: getAuthorityRevision,
    deliverGrants,
    deliverCredentials,
    readAuthority,
    authorityData,
    sendAuthority,
    resendAuthority,
  };
}
