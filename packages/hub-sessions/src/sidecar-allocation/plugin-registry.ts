import { type } from "arktype";

import {
  registeredSidecarHint,
  SidecarCapabilityDeclaration,
} from "@intx/types";

import type { SidecarProvisioner } from "./contracts";
import {
  matchSidecarCapabilityPolicy,
  type EffectiveSidecarCapabilityPolicy,
  type SidecarCapabilityMismatch,
} from "./capability-policy";

export type SidecarProvisionerSelection =
  | { readonly ok: true; readonly provisioner: SidecarProvisioner }
  | {
      readonly ok: false;
      readonly reason: "no_match";
      readonly mismatches: Readonly<
        Record<string, readonly SidecarCapabilityMismatch[]>
      >;
    }
  | { readonly ok: false; readonly reason: "declined" };

/** An ensure that failed for the probe or deployment being placed. */
export type SidecarProvisionerAttempt = {
  readonly provisionerId: string;
  /**
   * The provisioner's rejection code, or the Hub's own: `ensure_failed` when
   * ensure threw, `ensure_outcome_unknown` when the Hub restarted during it,
   * and `sidecar_reuse_rejected` when the Hub refused the sidecar it named.
   */
  readonly code: string;
  readonly message: string;
  readonly retryable: boolean;
};

export type SidecarProvisionerChoiceContext = {
  /**
   * `resume` places a paused deployment that a wake runs again; it has run
   * before, and continues from the history the Hub holds.
   */
  readonly purpose: "probe" | "deployment" | "resume";
  readonly tenantId: string;
  /**
   * The deployment's anchor run, also when its probe is being placed. Absent
   * for a probe no deployment follows.
   */
  readonly anchorRunId?: string;
  /**
   * The principal who deployed the workflow, which may be a run. Work that
   * asks for registered sidecars never reaches the chooser.
   */
  readonly principalId: string;
  /**
   * The deployer's placement hint. A `registered` one goes to the registered
   * sidecar provisioner without asking the chooser.
   */
  readonly placementHint?: string;
  /** Aborts when the Hub stops waiting for the choice. */
  readonly signal: AbortSignal;
  /** Oldest first. Empty on the first choice. */
  readonly attempts: readonly SidecarProvisionerAttempt[];
};

/**
 * Selects one provisioner from the capability-matched candidates. The Hub
 * asks again after each failed ensure, with that failure added to `attempts`.
 * Returning a provisioner that already failed retries it; returning null
 * fails the probe or deployment, and leaves a resumed deployment paused. State
 * a chooser keeps belongs to one Hub process, and a choice the Hub could not
 * act on is asked for again.
 */
export type SidecarProvisionerChooser = (
  candidates: readonly SidecarProvisioner[],
  context: SidecarProvisionerChoiceContext,
) => SidecarProvisioner | null | Promise<SidecarProvisioner | null>;

export type SidecarPluginRegistry = {
  /** Missing plugins return null so reconciliation can stop fail-closed. */
  getProvisioner(id: string): SidecarProvisioner | null;
  selectProvisioner(
    policy: EffectiveSidecarCapabilityPolicy,
    context: SidecarProvisionerChoiceContext,
  ): Promise<SidecarProvisionerSelection>;
};

export type CreateSidecarPluginRegistryOpts = {
  /** Ordered candidates; the default chooser selects the first match. */
  readonly provisioners: readonly SidecarProvisioner[];
  readonly chooser?: SidecarProvisionerChooser;
  /**
   * The provisioner for registered sidecars. It is the only candidate for
   * work whose placement hint asks for one, matched without the probe rules
   * and chosen as the default chooser would, and never a candidate for other
   * work. Without it, work that asks for one matches no provisioner.
   */
  readonly registeredSidecars?: SidecarProvisioner;
};

/**
 * The first match in registration order. After a failed ensure it never moves
 * to another provisioner: a probe fails, and a deployment or a resume retries
 * the provisioner that failed if the failure was retryable.
 */
export function chooseFirstSidecarProvisioner(
  candidates: readonly SidecarProvisioner[],
  { purpose, attempts }: SidecarProvisionerChoiceContext,
): SidecarProvisioner | null {
  const failed = attempts.at(-1);
  if (failed === undefined) return candidates[0] ?? null;
  if (purpose === "probe" || !failed.retryable) return null;
  return (
    candidates.find((candidate) => candidate.id === failed.provisionerId) ??
    null
  );
}

export function createSidecarPluginRegistry({
  provisioners,
  chooser = chooseFirstSidecarProvisioner,
  registeredSidecars,
}: CreateSidecarPluginRegistryOpts): SidecarPluginRegistry {
  const provisionersById = new Map<string, SidecarProvisioner>();
  for (const provisioner of [
    ...provisioners,
    ...(registeredSidecars !== undefined ? [registeredSidecars] : []),
  ]) {
    validateId(provisioner.id);
    if (provisioner.apiVersion !== 2) {
      throw new Error(
        `Unsupported sidecar provisioner API version for ${provisioner.id}: ${String(provisioner.apiVersion)}`,
      );
    }
    if (provisioner.bindingFingerprint.trim() === "") {
      throw new Error(
        `Sidecar provisioner ${provisioner.id} requires a binding fingerprint`,
      );
    }
    const capabilities = SidecarCapabilityDeclaration.array()(
      provisioner.capabilities,
    );
    if (capabilities instanceof type.errors) {
      throw new Error(
        `Invalid capability declarations on sidecar provisioner ${provisioner.id}: ${capabilities.summary}`,
      );
    }
    if (provisionersById.has(provisioner.id)) {
      throw new Error(`Duplicate sidecar provisioner id: ${provisioner.id}`);
    }
    provisionersById.set(provisioner.id, provisioner);
  }

  return {
    getProvisioner(id) {
      return provisionersById.get(id) ?? null;
    },
    async selectProvisioner(policy, context) {
      const registered = registeredSidecarHint(context.placementHint) !== null;
      // Probe rules keep unapproved code off the operator's capacity, and a
      // registered sidecar runs on its custodian's machine.
      const effectivePolicy = registered
        ? { ...policy, probeRules: [] }
        : policy;
      const mismatches: Record<string, readonly SidecarCapabilityMismatch[]> =
        {};
      const candidates: SidecarProvisioner[] = [];
      for (const provisioner of provisionersById.values()) {
        if ((provisioner === registeredSidecars) !== registered) continue;
        const match = matchSidecarCapabilityPolicy(
          effectivePolicy,
          provisioner.capabilities,
        );
        if (match.ok) {
          candidates.push(provisioner);
        } else {
          mismatches[provisioner.id] = match.mismatches;
        }
      }
      if (candidates.length === 0) {
        return { ok: false, reason: "no_match", mismatches };
      }
      const provisioner = registered
        ? chooseFirstSidecarProvisioner(candidates, context)
        : await chooser(candidates, context);
      if (provisioner === null) return { ok: false, reason: "declined" };
      if (!candidates.includes(provisioner)) {
        throw new Error(
          "Sidecar provisioner chooser returned a provisioner outside the matching candidates",
        );
      }
      return { ok: true, provisioner };
    },
  };
}

export function formatProvisionerMismatches(
  mismatches: Readonly<Record<string, readonly SidecarCapabilityMismatch[]>>,
): string {
  const details = Object.entries(mismatches)
    .sort(([left], [right]) => left.localeCompare(right))
    .flatMap(([provisionerId, failures]) =>
      failures.map(
        ({ capability, expected, actual }) =>
          `${provisionerId}: ${capability} must be ${expected}, was ${actual}`,
      ),
    );
  return details.length === 0
    ? "No sidecar provisioner is registered for this work"
    : `No sidecar provisioner satisfies the deployment (${details.join("; ")})`;
}

function validateId(id: string): void {
  if (id.trim() === "") {
    throw new Error("Sidecar provisioner id must be non-empty");
  }
}
