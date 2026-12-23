// Hub-side install/approve orchestration and gate for a code-sourced workflow
// definition.
//
// This is the production glue that turns a code-sourced workflow install into
// an approved, frozen definition WITHOUT executing any author code on the hub.
// Everything here operates over the inert projection and grant set the sidecar
// returns from a probe:
//
//   1. Resolve the frozen dependency closure for the definition's pin.
//   2. Probe the sidecar for the definition's inert needs-surface projection,
//      its advisory grant set, and the content hash the sidecar shipped.
//   3. RECOMPUTE the wire hash over the RECEIVED projection as tamper-evidence:
//      a shipped hash that differs from the hub recompute is rejected, fail
//      closed, no coercion.
//   4. Reject a projection declaring a trigger type the runtime does not
//      implement, so a deployment that could only ever sit inert never gets
//      approved.
//   5. Reject a grant requirement inside a reserved grant namespace (such
//      as `mail.accept`), so that namespace gets rows only from its fixed
//      sources, and a `mail.accept` walk marker the projection's
//      `mailAccept` does not produce, so the accept surface comes only from
//      the hashed `mailAccept`.
//   6. Reject a declared grant requirement whose conditions a run cannot
//      evaluate, so the frozen requirements only mint grant rows that
//      authorization can evaluate.
//   7. Reject a projection carrying a step the grant walk left no record for,
//      so no deployment can schedule a step whose grants nobody approved.
//   8. Gate the advisory grant set AND the definition's declared grant
//      requirements against the approval policy: an operator `ApprovalSet`
//      requires every grant the probe surfaced and every requirement it
//      declared to be approved or the gate fails, a reviewed definition
//      version must be exactly what the probe reported, while
//      `approve-probed` approves exactly what the probe surfaced.
//   9. Freeze the approved wire hash and grants onto a version row of the
//      definition the selector keys, and return the frozen approved grant set.
//
// The frozen approved set is the single source of truth for the definition's
// grants: the deploy path materializes deploy grants as a SUBSET of it. The
// snapshot records the capability walk, while the wire hash covers the inert
// projection. A reusable artifact binds both to the pinned code and the
// internal cache version.

import { type } from "arktype";
import { and, eq, isNull, or, sql } from "drizzle-orm";

import {
  CREDENTIAL_USE_CONDITIONS_CHECK,
  HUB_CONDITION_REGISTRY,
  RUN_CHILD_CONDITIONS_CHECK,
  validateGrantConditions,
} from "@intx/authz";
import type { DBExecutor } from "@intx/db";
import { workflowDefinition, workflowDefinitionVersion } from "@intx/db/schema";
import { generateId } from "@intx/hub-common";
import {
  GrantWalkSnapshot,
  misplacesSelfRunResource,
  sameGrantWalkSnapshot,
  SELF_RUN_RESOURCE,
  type ApprovalItem,
  type CredentialBinding,
  type GrantRequirement,
} from "@intx/types";
import type {
  PackumentFetcher,
  RegistryConfig,
} from "@intx/tool-packaging/resolve";
import type { WorkflowProjectionDefinition } from "@intx/types/sidecar";
import type { ToolPackageManifest } from "@intx/types/tool-packages";
import { isMailAcceptNamespaceResource } from "@intx/types/mail-accept";
import {
  RESERVED_GRANT_NAMESPACES,
  reservedGrantNamespace,
} from "@intx/types/reserved-namespaces";
import {
  holdsStepPlaceState,
  MAX_MAP_ITEM_INDEX,
  MAX_STEP_PLACE_SEGMENT_BYTES,
  measureStepPlaceKey,
} from "@intx/types/step-place";
import { computeWireDefinitionHash } from "@intx/types/wire-definition-hash";
import type {
  WorkflowDefinitionAssetSource,
  WorkflowDefinitionRegistrySource,
  WorkflowDefinitionSource,
} from "@intx/types/workflow-sources";
import {
  EXECUTABLE_STEP_DESCENT,
  walkStepTree,
} from "@intx/workflow/definition";
import {
  approvalSetFromItems,
  checkCredentialBindings,
  collectHubConsumers,
  collectMailAcceptGrants,
  describeCredentialBindingViolation,
  inertNestedBodies,
  isApprovedGrantRequirement,
  type ApprovalSet,
  type CredentialBindingViolation,
} from "@intx/workflow-deploy";

import {
  buildSourceAssetMounts,
  resolveWorkflowClosure,
  type ResolveAssetAttachmentFn,
} from "./workflow-closure-resolution";
import type { SourceTreeReads } from "./workflow-source-closure";
import { ensureWorkflowDefinitionForAsset } from "./workflow-definition-ensure";
import type {
  SendProbeArgs,
  WorkflowProbeResult,
} from "./ws/sidecar-contracts";
import {
  withCachedWorkflowProbe,
  type WorkflowProbeCache,
} from "./workflow-probe-cache";

type WorkflowProbeRouter = {
  sendProbe(args: SendProbeArgs): Promise<WorkflowProbeResult>;
};

/**
 * The frozen record an approval writes: the definition's asset selector, the
 * approved wire hash (the freeze anchor), the approved surface, and the
 * grant-walk snapshot. The approved surface comes from the probe's capability
 * walk, which the wire hash does not cover, and rides the deploy hand-off in
 * memory; the snapshot is persisted onto a version row. Runs read the copy
 * frozen into their deployment's launch spec. `credentialBindings` and
 * `hubConsumers` come from the projection, so the wire hash fixes them.
 *
 * `approvedGrants` carries both kinds of approved item: the walk's grant-shape
 * strings and the definition's declared grant requirements. The requirements
 * belong in the same record because the run path mints real grant rows from
 * them, so an account of the approval that listed only the walk strings would
 * under-report the authority the definition will actually carry. It is the flat
 * `ApprovalItem` list rather than the gate's partitioned `ApprovalSet` because
 * this record is the input to persistence, and the persisted form is flat.
 */
export type FrozenApproval = {
  readonly assetId: string;
  readonly approvedWireHash: string;
  readonly approvedGrants: readonly ApprovalItem[];
  readonly grantSnapshot: GrantWalkSnapshot;
  readonly credentialBindings: readonly CredentialBinding[];
  readonly hubConsumers: readonly string[];
};

/**
 * Persists a frozen approval and returns the definition and version it was
 * recorded against. Bound to a `DBExecutor` in production via
 * `createDbFrozenApprovalWriter`; a test double records the call.
 */
export type PersistFrozenApprovalFn = (
  approval: FrozenApproval,
) => Promise<{ definitionId: string; definitionVersionId: string }>;

/**
 * The outcome of gating and freezing a probe result. `ok: true` is the frozen
 * approval the deploy hand-off consumes. The `ok: false` arms name the
 * fail-closed paths: unsupported creator provenance from a package-registry
 * tarball, a shipped hash that does not match the hub recompute
 * (tamper-evidence), advisory grants the operator did not approve, declared
 * grant requirements the operator did not approve, a report other than the
 * reviewed definition version, a trigger type the runtime does not implement, a
 * grant requirement inside a reserved namespace, a `mail.accept` walk marker
 * the projection's `mailAccept` does not produce,
 * credential bindings that cannot be delivered, a declared grant requirement
 * whose conditions a run cannot evaluate, and an executable step the grant
 * walk left no record for.
 */
export type ProbeGateResult =
  | {
      readonly ok: true;
      readonly definitionId: string;
      readonly definitionVersionId: string;
      readonly approvedWireHash: string;
      readonly approvedSurface: ApprovalSet;
      /**
       * The inert wire projection the freeze hashed. Rides the ok-arm so the
       * deploy hand-off carries the exact content the frozen hash addresses,
       * never a re-projection of a registry that may have moved since approval.
       */
      readonly projection: WorkflowProjectionDefinition;
    }
  | {
      readonly ok: false;
      readonly reason: "wire_hash_mismatch";
      readonly shippedWireHash: string;
      readonly recomputedWireHash: string;
    }
  | {
      readonly ok: false;
      readonly reason: "grants_not_approved";
      readonly unapprovedGrants: readonly string[];
    }
  | {
      readonly ok: false;
      readonly reason: "grant_requirements_not_approved";
      /**
       * The declared requirements the operator's approval does not cover, in
       * the order the probe declared them. Named in full so the operator can
       * see exactly which authority the definition asked to delegate.
       */
      readonly unapprovedGrantRequirements: readonly GrantRequirement[];
    }
  | {
      readonly ok: false;
      readonly reason: "reviewed_version_mismatch";
      /** What the probe reported differently from the reviewed version. */
      readonly differs: "definition" | "grants";
    }
  | {
      readonly ok: false;
      readonly reason: "creator_requirements_unsupported_for_package_registry_tarball";
      /** Creator-sourced requirements rejected because the package publisher is unknown. */
      readonly creatorGrantRequirements: readonly GrantRequirement[];
    }
  | {
      readonly ok: false;
      readonly reason: "unimplemented_trigger";
      /** The distinct reserved-but-unimplemented trigger types the projection declared. */
      readonly unimplementedTriggerTypes: readonly string[];
    }
  | {
      readonly ok: false;
      readonly reason: "reserved_namespace_grant_requirements";
      /** The declared requirements inside a reserved grant namespace. */
      readonly reservedNamespaceGrantRequirements: readonly GrantRequirement[];
    }
  | {
      readonly ok: false;
      readonly reason: "mail_accept_markers_undeclared";
      /**
       * The reported `mail.accept` markers the projection's `mailAccept` does
       * not produce, in the order the probe reported them.
       */
      readonly undeclaredMailAcceptMarkers: readonly string[];
    }
  | {
      readonly ok: false;
      readonly reason: "credential_bindings_invalid";
      /** Every credential binding problem, in walk order. */
      readonly violations: readonly CredentialBindingViolation[];
      /** One sentence per violation, joined. */
      readonly message: string;
    }
  | {
      readonly ok: false;
      readonly reason: "self_run_resource_misplaced";
      /** Declared requirements that use `self` outside `SELF_RUN_RESOURCE`. */
      readonly grantRequirements: readonly GrantRequirement[];
    }
  | {
      readonly ok: false;
      readonly reason: "grant_requirement_conditions_invalid";
      /** Declared requirements whose conditions fail the check, in declared order. */
      readonly invalidGrantRequirements: readonly InvalidGrantRequirement[];
    }
  | {
      readonly ok: false;
      readonly reason: "step_place_keys_too_long";
      /** Every agent step whose state key is too long, in walk order. */
      readonly overlongStepPlaceKeys: readonly OverlongStepPlaceKey[];
      /** One sentence naming every such step and the limit. */
      readonly message: string;
    }
  | {
      readonly ok: false;
      readonly reason: "steps_without_grant_record";
      /** Every executable step the grant-walk snapshot accounts for nothing at. */
      readonly stepsWithoutGrantRecord: readonly StepWithoutGrantRecord[];
      /**
       * One sentence naming every miss. A deploy that trips this is a defect in
       * the deploy path rather than in the author's workflow, so the sentence
       * carries what whoever maintains that path needs: the step, the position,
       * and the record that was absent.
       */
      readonly message: string;
    };

/**
 * A declared grant requirement whose conditions a run cannot evaluate, with
 * one problem per bad condition entry.
 */
export type InvalidGrantRequirement = {
  readonly requirement: GrantRequirement;
  readonly problems: readonly string[];
};

/**
 * One step the deployment can execute that the probe's grant-walk snapshot
 * carries no record for.
 */
export type StepWithoutGrantRecord = {
  /** The executable step id with no approved grants behind it. */
  readonly stepId: string;
  /**
   * The chain of step ids the executable walk reached `stepId` through,
   * outermost first and `stepId` itself last. Two nested bodies may
   * legitimately carry the same step id, so the chain -- not the id alone --
   * is what names the position in the closure.
   */
  readonly reachedThrough: readonly string[];
  /**
   * The top-level step whose snapshot record was supposed to account for
   * `stepId`. The capability walk folds every nested body's grants into the
   * record of the top-level step that carries the body, so this names the
   * `perStep` key the absent record would have had.
   */
  readonly recordStepId: string;
};

/**
 * An agent step whose place key does not fit in one repo path segment, so
 * the step could not store its state.
 */
export type OverlongStepPlaceKey = {
  /** The chain of step ids the step was reached through, itself last. */
  readonly reachedThrough: readonly string[];
  /** The key; a map's key carries the largest index a map item can have. */
  readonly key: string;
  /** The size of the URL-encoded key. */
  readonly segmentBytes: number;
};

/** A gate outcome that refused the definition. */
export type ProbeGateRefusal = Extract<ProbeGateResult, { ok: false }>;

// A requirement is named by what it asks for and whose authority it draws on.
// Its conditions are left out: they are free-form and can be large, and the
// action, resource, and source are what tell the author which one to change.
// A refusal about the conditions themselves adds the validator's problem
// text instead. That text can quote author values, so it is JSON-encoded to
// keep each problem's bounds unambiguous.
function describeGrantRequirement(requirement: GrantRequirement): string {
  return `${requirement.action} on ${requirement.resource} (${requirement.source})`;
}

// One clause for each reserved namespace the requirements fall in: the
// namespace's source of rows, then the requirements declared inside it.
function describeReservedGrantRequirements(
  requirements: readonly GrantRequirement[],
): string {
  return RESERVED_GRANT_NAMESPACES.flatMap((reserved) => {
    const declared = requirements.filter(
      (requirement) =>
        reservedGrantNamespace(requirement.resource) === reserved,
    );
    return declared.length === 0
      ? []
      : [
          `${reserved.source}; declared: ${declared.map(describeGrantRequirement).join(", ")}`,
        ];
  }).join("; ");
}

/**
 * Name why the gate refused a definition and what it refused, for the error
 * the deploy caller receives. Every refusal starts with its reason code.
 */
export function describeProbeGateRefusal(refusal: ProbeGateRefusal): string {
  switch (refusal.reason) {
    case "wire_hash_mismatch":
      return `wire_hash_mismatch: the shipped hash ${refusal.shippedWireHash} does not match the recomputed hash ${refusal.recomputedWireHash}`;
    case "grants_not_approved":
      return `grants_not_approved: ${refusal.unapprovedGrants.join(", ")}`;
    case "grant_requirements_not_approved":
      return `grant_requirements_not_approved: ${refusal.unapprovedGrantRequirements.map(describeGrantRequirement).join("; ")}`;
    case "reviewed_version_mismatch":
      return refusal.differs === "definition"
        ? "reviewed_version_mismatch: the probe reported another definition than the reviewed version's"
        : "reviewed_version_mismatch: the probe reported other grants than the reviewed version's";
    case "creator_requirements_unsupported_for_package_registry_tarball":
      return `creator_requirements_unsupported_for_package_registry_tarball: a workflow from a package-registry tarball cannot declare creator-sourced grant requirements, because the hub does not know who published the package; declared: ${refusal.creatorGrantRequirements.map(describeGrantRequirement).join("; ")}`;
    case "unimplemented_trigger":
      return `unimplemented_trigger: ${refusal.unimplementedTriggerTypes.join(", ")}`;
    case "reserved_namespace_grant_requirements":
      return `reserved_namespace_grant_requirements: ${describeReservedGrantRequirements(refusal.reservedNamespaceGrantRequirements)}`;
    case "mail_accept_markers_undeclared":
      return `mail_accept_markers_undeclared: the projection's mailAccept does not produce ${refusal.undeclaredMailAcceptMarkers.join(", ")}`;
    case "credential_bindings_invalid":
      return `credential_bindings_invalid: ${refusal.message}`;
    case "grant_requirement_conditions_invalid":
      return `grant_requirement_conditions_invalid: a requirement may carry only conditions a run can evaluate; declared: ${refusal.invalidGrantRequirements.map(({ requirement, problems }) => `${describeGrantRequirement(requirement)} ${JSON.stringify(problems)}`).join("; ")}`;
    case "self_run_resource_misplaced":
      return `self_run_resource_misplaced: a requirement names its own run only as "${SELF_RUN_RESOURCE}"; declared: ${refusal.grantRequirements.map(describeGrantRequirement).join("; ")}`;
    case "step_place_keys_too_long":
      return `step_place_keys_too_long: ${refusal.message}`;
    case "steps_without_grant_record":
      return `steps_without_grant_record: ${refusal.message}`;
    default: {
      const _exhaustive: never = refusal;
      return `unknown gate refusal: ${JSON.stringify(_exhaustive)}`;
    }
  }
}

/**
 * Build the production persistence step of the freeze. Records identity through
 * the selector-keyed ensure helper (a definition keyed by `(assetId,
 * wireHash)`) and keeps the grant-walk snapshot on a version row of that
 * definition. A version already frozen never changes: the same grants resolve
 * to it, and other grants add an inactive version, so the version a caller
 * reviewed keeps what they saw. The grant SET is not written to a version-row
 * column; it travels with the returned frozen approval.
 */
export function createDbFrozenApprovalWriter(
  db: DBExecutor,
): PersistFrozenApprovalFn {
  return async (approval) =>
    // One transaction, so a crash never leaves a new definition without its
    // approved version. It also holds the asset lock the ensure helper takes,
    // which keeps concurrent freezes from choosing the same version number.
    db.transaction(async (tx) => {
      const { definitionId } = await ensureWorkflowDefinitionForAsset(
        tx,
        { assetId: approval.assetId, wireHash: approval.approvedWireHash },
        "probed",
      );
      await tx
        .update(workflowDefinition)
        .set({
          credentialBindings: approval.credentialBindings,
          hubConsumers: approval.hubConsumers,
        })
        .where(
          and(
            eq(workflowDefinition.id, definitionId),
            or(
              isNull(workflowDefinition.credentialBindings),
              isNull(workflowDefinition.hubConsumers),
            ),
          ),
        );
      return {
        definitionId,
        definitionVersionId: await freezeVersion(tx, definitionId, approval),
      };
    });
}

async function freezeVersion(
  tx: DBExecutor,
  definitionId: string,
  { approvedWireHash, grantSnapshot }: FrozenApproval,
): Promise<string> {
  const versions = await tx
    .select({
      id: workflowDefinitionVersion.id,
      version: workflowDefinitionVersion.version,
      grantSnapshot: workflowDefinitionVersion.grantSnapshot,
    })
    .from(workflowDefinitionVersion)
    .where(eq(workflowDefinitionVersion.definitionId, definitionId));
  const same = versions.find(
    (version) =>
      GrantWalkSnapshot.allows(version.grantSnapshot) &&
      sameGrantWalkSnapshot(version.grantSnapshot, grantSnapshot),
  );
  if (same !== undefined) return same.id;

  // The ensure helper creates version "1" before anything reported its grants.
  const unfilled = versions.find((version) => version.grantSnapshot === null);
  if (unfilled !== undefined) {
    await tx
      .update(workflowDefinitionVersion)
      .set({ approvedWireHash, grantSnapshot, createdAt: sql`now()` })
      .where(eq(workflowDefinitionVersion.id, unfilled.id));
    return unfilled.id;
  }

  const id = generateId("workflowDefinitionVersion");
  const numbers = versions
    .map((version) => Number(version.version))
    .filter(Number.isSafeInteger);
  await tx.insert(workflowDefinitionVersion).values({
    id,
    definitionId,
    version: String(Math.max(0, ...numbers) + 1),
    status: "inactive",
    approvedWireHash,
    grantSnapshot,
  });
  return id;
}

/**
 * Approve exactly the grant surface the probe reports, without a pre-walked
 * operator `ApprovalSet` to gate against. Under this mode the gate skips the
 * per-grant and per-requirement membership checks and freezes exactly what the
 * probe advertised.
 *
 * This is the code-sourced analogue of the live-authored self-approve: the hub
 * has no live definition to pre-walk, so the probe's advertised grants ARE the
 * declared surface. It does NOT relax tamper-evidence -- the wire-hash check
 * still runs and can still fail closed.
 */
export type ApproveProbedGrants = { readonly kind: "approve-probed" };

/**
 * A definition version its caller reviewed. The probe must report exactly it:
 * the same wire hash, which also fixes the credential bindings and who gets a
 * Hub token, and the same grants.
 */
export type ReviewedDefinitionVersion = {
  readonly kind: "reviewed-version";
  readonly wireHash: string;
  readonly grantSnapshot: GrantWalkSnapshot;
};

/**
 * How the gate turns the probe's advertised surface into an approved one: an
 * operator `ApprovalSet`, which must hold every advertised grant and declared
 * grant requirement or the gate fails closed; a reviewed definition version,
 * which the probe must report again unchanged; or `approve-probed`, which
 * approves exactly what the probe reported.
 */
export type ProbeApprovalPolicy =
  | ApprovalSet
  | ReviewedDefinitionVersion
  | ApproveProbedGrants;

/**
 * Trigger types the definition vocabulary declares but the runtime does not
 * implement. `schedule` is reserved: no cron parser and no scheduler exist, so
 * a schedule-triggered deployment would hash, deploy, and then never fire --
 * no error, no log, no failed run. Admitting one at the gate is the only way a
 * deployment reaches that state, so the gate refuses it.
 */
const UNIMPLEMENTED_TRIGGER_TYPES: ReadonlySet<string> = new Set(["schedule"]);

// A projected trigger, typed only to its discriminant. `triggers` rides the
// wire projection as `unknown[]` on purpose (the wire envelope does not own
// the trigger vocabulary), so the discriminant is read through a validator
// rather than an assertion. An entry that carries no string `type` is not a
// trigger this gate has an opinion about and is left to the deploy path.
const ProjectedTriggerType = type({ type: "string" });

/**
 * The distinct unimplemented trigger types a projection declares, in first-seen
 * order. Empty when every declared trigger has an implementation behind it.
 */
function collectUnimplementedTriggerTypes(
  triggers: readonly unknown[],
): readonly string[] {
  const found: string[] = [];
  for (const trigger of triggers) {
    const parsed = ProjectedTriggerType(trigger);
    if (parsed instanceof type.errors) continue;
    if (!UNIMPLEMENTED_TRIGGER_TYPES.has(parsed.type)) continue;
    if (found.includes(parsed.type)) continue;
    found.push(parsed.type);
  }
  return found;
}

/**
 * Every `mail.accept` marker the probe reports, in its advisory grants or in
 * any step of its grant-walk snapshot, that the projection's own `mailAccept`
 * does not produce. The expected set comes from the derivation the capability
 * walk uses, run here over the projection the freeze hashes.
 */
function collectUndeclaredMailAcceptMarkers(
  probeResult: WorkflowProbeResult,
): readonly string[] {
  const declared = new Set(
    collectMailAcceptGrants({ mailAccept: probeResult.projection.mailAccept }),
  );
  const reported = [
    ...probeResult.grants,
    ...probeResult.grantWalkSnapshot.perStep.flatMap((step) => step.grants),
  ];
  const found: string[] = [];
  for (const grant of reported) {
    if (!isMailAcceptNamespaceResource(grant)) continue;
    if (declared.has(grant)) continue;
    if (found.includes(grant)) continue;
    found.push(grant);
  }
  return found;
}

const EXECUTABLE_CLOSURE_CONTEXT = "probe gate executable closure: ";

const ProjectedStepKind = type({ kind: "string" });

/**
 * Every agent step in an inline body of the projection whose place key is
 * too long for the repo to hold its state (`MAX_STEP_PLACE_SEGMENT_BYTES`).
 * A nested step's key joins its whole path, so the walk is the executable
 * one: loop bodies, onTrigger bodies and childWorkflow children at every
 * depth the projection nests them.
 *
 * The workflow constructors always emit inline bodies, so every body the
 * runtime runs from a constructed definition is inline here. A hand-built
 * definition can instead carry a `{ ref }` onTrigger or childWorkflow body.
 * The walk does not descend into it, so its steps are not measured here;
 * `stepPlaceKey` still checks their keys when they run.
 *
 * A map's key is measured at `MAX_MAP_ITEM_INDEX`, the largest index its
 * items can have, so every item fits when the map does.
 */
function collectOverlongStepPlaceKeys(
  projection: WorkflowProjectionDefinition,
): readonly OverlongStepPlaceKey[] {
  const overlong: OverlongStepPlaceKey[] = [];
  walkStepTree<unknown, WorkflowProjectionDefinition>({
    tree: projection,
    context: EXECUTABLE_CLOSURE_CONTEXT,
    nestedTrees: (step) => inertNestedBodies(step, EXECUTABLE_STEP_DESCENT),
    visit: ({ step, path }) => {
      const projected = ProjectedStepKind(step);
      if (projected instanceof type.errors) return;
      if (!holdsStepPlaceState(projected.kind)) return;
      const { key, segmentBytes } = measureStepPlaceKey({
        stepPath: path,
        ...(projected.kind === "map" ? { mapIndex: MAX_MAP_ITEM_INDEX } : {}),
      });
      if (segmentBytes > MAX_STEP_PLACE_SEGMENT_BYTES) {
        overlong.push({ reachedThrough: path, key, segmentBytes });
      }
    },
  });
  return overlong;
}

function describeOverlongStepPlaceKeys(
  overlong: readonly OverlongStepPlaceKey[],
): string {
  const steps = overlong
    .map(
      (step) =>
        `${step.reachedThrough.join(" > ")} (key ${JSON.stringify(step.key)}, ${String(step.segmentBytes)} bytes encoded)`,
    )
    .join("; ");
  return `a step stores its state in a directory named for its URL-encoded key, its path of step ids joined with ".", and a directory name is limited to ${String(MAX_STEP_PLACE_SEGMENT_BYTES)} bytes; nest fewer containers or use shorter step ids for: ${steps}`;
}

/** One step the executable walk reached, with where it was reached from. */
type ExecutableReach = StepWithoutGrantRecord;

/**
 * Every step the deployment can execute, walked over the frozen inert
 * projection under `EXECUTABLE_STEP_DESCENT`, each carrying the chain it was
 * reached through and the top-level step whose grant record accounts for it.
 *
 * The descent is the canonical one rather than a local re-derivation on
 * purpose. Sharing `EXECUTABLE_STEP_DESCENT` with the capability walk makes the
 * two sides agree on ONE thing: which primitive kinds are descended into, so a
 * newly-added container kind cannot become reachable here while staying
 * invisible to the walk. It does NOT make the two agree about grants. This
 * function sees only step positions; whether the walk folded the right grants
 * into a record is not observable from the inert projection and is not checked
 * anywhere on this path.
 *
 * The position each step was reached at is the walk's own `path`, for the same
 * reason. The head of that path is the top-level step the entry descends from,
 * which is exactly the `perStep` key the capability walk folds its grants into.
 */
function collectExecutableReaches(
  projection: WorkflowProjectionDefinition,
): readonly ExecutableReach[] {
  const reaches: ExecutableReach[] = [];
  walkStepTree<unknown, WorkflowProjectionDefinition>({
    tree: projection,
    context: EXECUTABLE_CLOSURE_CONTEXT,
    nestedTrees: (step) => inertNestedBodies(step, EXECUTABLE_STEP_DESCENT),
    visit: ({ stepId, path }) => {
      reaches.push({ stepId, recordStepId: path[0], reachedThrough: path });
    },
  });
  return reaches;
}

/**
 * Every executable step the grant-walk snapshot carries no record for.
 *
 * A step's approved-grant record is the snapshot entry keyed by the top-level
 * step it descends from: the capability walk collects one record per top-level
 * step and folds into it the grants of every step that step can run.
 *
 * This is a PRESENCE check and nothing more. An absent record is decisive --
 * it leaves every step of that subtree with no approved grants at all, which
 * is the hole this catches. A present record is not evidence the other way:
 * nothing here opens the record to confirm it actually carries the grants the
 * steps beneath it need. A record present but under-filled passes this check
 * and still refuses those tool calls at run time.
 */
function collectStepsWithoutGrantRecord(
  projection: WorkflowProjectionDefinition,
  snapshot: GrantWalkSnapshot,
): readonly StepWithoutGrantRecord[] {
  const recordedStepIds = new Set(
    snapshot.perStep.map((record) => record.stepId),
  );
  return collectExecutableReaches(projection).filter(
    (reach) => !recordedStepIds.has(reach.recordStepId),
  );
}

function describeStepsWithoutGrantRecord(
  missing: readonly StepWithoutGrantRecord[],
): string {
  const positions = missing
    .map(
      (missed) =>
        `${missed.stepId} (reached through ${missed.reachedThrough.join(" > ")}; expected a grant-walk record keyed by top-level step ${missed.recordStepId})`,
    )
    .join("; ");
  return `the probe's grant-walk snapshot carries no approved-grant record covering ${String(missing.length)} executable step(s): ${positions}. A step outside every record deploys with no approved grants, and its tool calls are refused at run time with nothing on the deploy path reporting it.`;
}

export type GateAndFreezeArgs = {
  /** The definition asset: a workflow source tree or package-registry tarball. */
  readonly assetId: string;
  /** The definition source; the creator-provenance check keys on its format. */
  readonly source: WorkflowDefinitionSource;
  /** The sidecar's inert probe answer: projection, advisory grants, shipped hash. */
  readonly probeResult: WorkflowProbeResult;
  readonly approvals: ProbeApprovalPolicy;
  /** Persistence step for the freeze; `createDbFrozenApprovalWriter` in production. */
  readonly persist: PersistFrozenApprovalFn;
};

/**
 * Gate a probe result and, on approval, freeze it. Operates purely over the
 * inert projection and grant set -- no author code runs here and the capability
 * walk is never re-run.
 *
 * Fails closed on the security-load-bearing checks before it writes anything:
 * a package-registry tarball cannot claim creator authority while package
 * publisher provenance is unavailable, the recomputed wire hash must match the
 * hash the sidecar shipped (tamper-evidence), every advisory grant must be
 * operator-approved, every declared grant requirement must be
 * operator-approved, no declared grant requirement may lie inside the
 * `mail.accept` namespace, and every reported `mail.accept` marker must be one
 * the projection's `mailAccept` produces (the hub is the only trusted layer
 * that sees the requirements and markers before they freeze). It also refuses
 * a projection whose triggers include a reserved-but-unimplemented type -- not
 * a security check, but the layer a pinned closure cannot carry a stale copy
 * of, so it is where a workflow that could only sit inert is caught -- one
 * with an agent step whose place key is too long to name the directory of
 * its state, one whose credential bindings cannot be delivered to a consumer
 * it runs, one declaring a grant requirement whose conditions a run cannot
 * evaluate, and one whose executable closure reaches a step the grant walk
 * left no record for -- the layer holding both halves of the probe answer at
 * once, and a presence check on those records rather than a check that any
 * record's contents are sufficient.
 * Only then does it freeze the recomputed hash onto the version row and return
 * the approved grant set.
 */
export async function gateAndFreezeProbeResult(
  args: GateAndFreezeArgs,
): Promise<ProbeGateResult> {
  const { assetId, source, probeResult, approvals, persist } = args;

  const creatorGrantRequirements =
    source.kind === "asset" && source.package.format === "tarball"
      ? probeResult.grantWalkSnapshot.grantRequirements.filter(
          (requirement) => requirement.source === "creator",
        )
      : [];
  if (creatorGrantRequirements.length > 0) {
    return {
      ok: false,
      reason: "creator_requirements_unsupported_for_package_registry_tarball",
      creatorGrantRequirements,
    };
  }

  // Tamper-evidence: recompute over the RECEIVED projection and compare to the
  // shipped hash. A mismatch means the projection the hub is approving is not
  // the one the sidecar hashed, so reject rather than freeze a hash that does
  // not describe the approved content.
  const recomputedWireHash = await computeWireDefinitionHash(
    probeResult.projection,
  );
  if (recomputedWireHash !== probeResult.wireHash) {
    return {
      ok: false,
      reason: "wire_hash_mismatch",
      shippedWireHash: probeResult.wireHash,
      recomputedWireHash,
    };
  }

  // Reject a trigger type nothing implements. This runs on the projection
  // rather than on the author's definition because `defineWorkflow` is bundled
  // INTO the pinned workflow closure: a closure published before the authoring
  // check carries its own frozen copy and never sees it. The projection's
  // `triggers` are produced by the hub's live->inert projector, so this is the
  // one trigger surface a stale closure cannot carry past. Placed after the
  // wire-hash check so tamper-evidence still decides first -- the projection
  // must be the one the sidecar hashed before its content is reasoned about.
  const unimplementedTriggerTypes = collectUnimplementedTriggerTypes(
    probeResult.projection.triggers,
  );
  if (unimplementedTriggerTypes.length > 0) {
    return {
      ok: false,
      reason: "unimplemented_trigger",
      unimplementedTriggerTypes,
    };
  }

  // Refuse an agent step whose state key is too long. The sidecar would
  // otherwise fail the step only when it runs. Like the trigger check this is
  // an author-definition error an operator cannot approve away.
  const overlongStepPlaceKeys = collectOverlongStepPlaceKeys(
    probeResult.projection,
  );
  if (overlongStepPlaceKeys.length > 0) {
    return {
      ok: false,
      reason: "step_place_keys_too_long",
      overlongStepPlaceKeys,
      message: describeOverlongStepPlaceKeys(overlongStepPlaceKeys),
    };
  }

  // Refuse a grant requirement inside a reserved namespace. Such a namespace
  // gets rows only from fixed sources (for `mail.accept`, the approved
  // `mailAccept` relations); a requirement would materialize a grant outside
  // them (a creator holding `*` satisfies `mail.accept:*`, which admits every
  // sender). Like the trigger check this is an author-definition error an
  // operator cannot approve away, and it runs here because `defineWorkflow`'s
  // own check rides the pinned closure, which a stale or untrusted sidecar
  // can skip. It reads only the grant requirements, not the per-step grants
  // or approvals.
  const reservedNamespaceGrantRequirements =
    probeResult.grantWalkSnapshot.grantRequirements.filter(
      (requirement) => reservedGrantNamespace(requirement.resource) !== null,
    );
  if (reservedNamespaceGrantRequirements.length > 0) {
    return {
      ok: false,
      reason: "reserved_namespace_grant_requirements",
      reservedNamespaceGrantRequirements,
    };
  }

  // Refuse a `mail.accept` marker the projection's own `mailAccept` does not
  // produce. Launch turns these markers into accept-grants, and the walk that
  // reports them runs on the sidecar, which a stale or untrusted sidecar can
  // skip or forge. A namespace-wide or wildcard marker would fail every
  // launch, and a coordinate no `mailAccept` declares would admit a sender
  // nobody authored, so neither may freeze.
  const undeclaredMailAcceptMarkers =
    collectUndeclaredMailAcceptMarkers(probeResult);
  if (undeclaredMailAcceptMarkers.length > 0) {
    return {
      ok: false,
      reason: "mail_accept_markers_undeclared",
      undeclaredMailAcceptMarkers,
    };
  }

  // Refuse credential bindings that cannot be delivered: a binding on a nested
  // body, a binding whose consumer the deployment never runs, a duplicate
  // binding, and a declared action handle with no binding. Like the trigger
  // check this is an author-definition error, so it runs before the operator
  // checks below; an operator cannot approve it away. It runs here, at install
  // and approve, over the projection the freeze hashes -- before any credential
  // is resolved or decrypted. A deployment approved earlier is not re-checked
  // when it respawns. Tool consumers are keyed on the source-ref factory id,
  // the only lineage that delivers bindings today.
  const credentialBindingViolations = checkCredentialBindings(
    probeResult.projection,
  );
  if (credentialBindingViolations.length > 0) {
    return {
      ok: false,
      reason: "credential_bindings_invalid",
      violations: credentialBindingViolations,
      message: credentialBindingViolations
        .map(describeCredentialBindingViolation)
        .join("; "),
    };
  }

  // A requirement that uses `self` anywhere but the whole run resource would
  // be stored literally and match nothing. This is an author error, so it is
  // refused before the operator checks, like the binding check above.
  const misplacedSelf = probeResult.grantWalkSnapshot.grantRequirements.filter(
    (requirement) => misplacesSelfRunResource(requirement.resource),
  );
  if (misplacedSelf.length > 0) {
    return {
      ok: false,
      reason: "self_run_resource_misplaced",
      grantRequirements: misplacedSelf,
    };
  }

  // A requirement's conditions are copied into the grant rows a run mints on
  // its own principal, which the hub, the run child, and the credential gate
  // each evaluate with their own registry. A condition one of them cannot
  // evaluate would throw at every authorization the row reaches there, so it
  // is an author error, refused before the operator checks: an approval match
  // compares conditions, so a malformed one would otherwise read as
  // unapproved.
  const invalidGrantRequirements: InvalidGrantRequirement[] = [];
  for (const requirement of probeResult.grantWalkSnapshot.grantRequirements) {
    const problems = validateGrantConditions(
      {
        resource: requirement.resource,
        action: requirement.action,
        conditions: requirement.conditions ?? null,
        onRunPrincipal: true,
      },
      HUB_CONDITION_REGISTRY,
      // The reserved-namespace check above refuses every `mail.send`
      // requirement, so the mail send check never sees one of these rows.
      [RUN_CHILD_CONDITIONS_CHECK, CREDENTIAL_USE_CONDITIONS_CHECK],
    );
    if (problems.length > 0) {
      invalidGrantRequirements.push({ requirement, problems });
    }
  }
  if (invalidGrantRequirements.length > 0) {
    return {
      ok: false,
      reason: "grant_requirement_conditions_invalid",
      invalidGrantRequirements,
    };
  }

  // Totality: every step the deployment can execute must have an approved-grant
  // record behind it. The two halves of a probe answer are produced
  // independently -- the projection by the hub's live->inert projector, the
  // grant-walk snapshot by the sidecar's capability walk over the live
  // definition -- and nothing until now compared them. A step the walk skipped
  // still projects, still deploys, and is still scheduled; its tool calls are
  // then refused for lack of any grant, and the tool runner turns that refusal
  // into an error tool result rather than a failure, so the run completes
  // having done none of the work. This is the check that makes that
  // unreachable: it is total over the closure and it runs on every deploy,
  // rather than depending on some test happening to invoke a tool from the
  // affected step.
  //
  // Placed after the trigger check and before the operator-policy checks
  // below. A deploy that trips this is a defect in the deploy path, not a
  // decision the operator can make differently, so it must not be reported
  // behind an unapproved-grant message an operator would act on instead.
  //
  // DO NOT move this assertion earlier in this package's history. The record it
  // requires is a claim that the approval covers everything the step can run,
  // and that claim was not kept for a step inside a loop body or a section body
  // until the deploy and runtime producers were made total over the executable
  // closure. Asserted before those producers, the gate would have been
  // enforcing a guarantee the rest of the system did not honour.
  const stepsWithoutGrantRecord = collectStepsWithoutGrantRecord(
    probeResult.projection,
    probeResult.grantWalkSnapshot,
  );
  if (stepsWithoutGrantRecord.length > 0) {
    return {
      ok: false,
      reason: "steps_without_grant_record",
      stepsWithoutGrantRecord,
      message: describeStepsWithoutGrantRecord(stepsWithoutGrantRecord),
    };
  }

  // Gate the advisory grant set. Under an `ApprovalSet` every grant the probe
  // surfaced must appear in the operator's approved set; any miss fails the
  // gate closed. Under `approve-probed` there is no set to gate against -- the
  // probe's surface IS the approved set -- so nothing is ever unapproved.
  // A run mints its rows from the per-step record, which an untrusted sidecar
  // can make differ from the flat list, so both are gated.
  const reportedGrants = [
    ...new Set([
      ...probeResult.grants,
      ...probeResult.grantWalkSnapshot.perStep.flatMap((step) => step.grants),
    ]),
  ];
  if (approvals.kind === "reviewed-version") {
    if (recomputedWireHash !== approvals.wireHash) {
      return {
        ok: false,
        reason: "reviewed_version_mismatch",
        differs: "definition",
      };
    }
    const reviewedGrants = new Set(
      approvals.grantSnapshot.perStep.flatMap((step) => step.grants),
    );
    if (
      !sameGrantWalkSnapshot(
        probeResult.grantWalkSnapshot,
        approvals.grantSnapshot,
      ) ||
      !reportedGrants.every((grant) => reviewedGrants.has(grant))
    ) {
      return {
        ok: false,
        reason: "reviewed_version_mismatch",
        differs: "grants",
      };
    }
  }

  const approvedSet = approvals.kind === "approval-set" ? approvals : undefined;
  const unapprovedGrants =
    approvedSet === undefined
      ? []
      : reportedGrants.filter((grant) => !approvedSet.grants.has(grant));
  if (unapprovedGrants.length > 0) {
    return { ok: false, reason: "grants_not_approved", unapprovedGrants };
  }

  // Gate the DECLARED grant requirements. These ride the walk snapshot rather
  // than the flattened `grants`, and the walk never surfaces them, so the
  // filter above cannot see them -- yet the run path materializes each one into
  // a real grant row on the run principal, and a wildcard row reaches gates no
  // walk-derived row can address. They therefore need the operator's decision
  // on exactly the same terms the advertised grants do. Under `approve-probed`
  // the probe's surface IS the approved surface, so there is nothing to gate
  // against and the requirements ride into the approval below.
  const declaredRequirements = probeResult.grantWalkSnapshot.grantRequirements;
  const unapprovedGrantRequirements =
    approvedSet === undefined
      ? []
      : declaredRequirements.filter(
          (requirement) =>
            !isApprovedGrantRequirement(approvedSet, requirement),
        );
  if (unapprovedGrantRequirements.length > 0) {
    return {
      ok: false,
      reason: "grant_requirements_not_approved",
      unapprovedGrantRequirements,
    };
  }

  // Freeze: the approved surface is exactly what the workflow advertised (all
  // of it now operator-approved), pinned to the recomputed hash. Persisting the
  // hash is the freeze; the approved surface is returned for the deploy
  // hand-off. The declared requirements join the walk's grant strings in that
  // surface under every policy, so the record the hand-off and any audit read
  // describes every kind of authority the freeze will mint.
  const approvedGrants: readonly ApprovalItem[] = [
    ...reportedGrants,
    ...declaredRequirements,
  ];
  const { definitionId, definitionVersionId } = await persist({
    assetId,
    approvedWireHash: recomputedWireHash,
    approvedGrants,
    grantSnapshot: probeResult.grantWalkSnapshot,
    credentialBindings: probeResult.projection.credentialBindings ?? [],
    hubConsumers: collectHubConsumers(probeResult.projection),
  });

  return {
    ok: true,
    definitionId,
    definitionVersionId,
    approvedWireHash: recomputedWireHash,
    approvedSurface: approvalSetFromItems(approvedGrants),
    projection: probeResult.projection,
  };
}

type InstallAndApproveCommonArgs = {
  /** The `interchange.workflow` entry-module path the sidecar evaluates to project the definition. */
  readonly entry: string;
  /** The definition asset: a workflow source tree or package-registry tarball. */
  readonly assetId: string;
  readonly approvals: ProbeApprovalPolicy;
  /** The sidecar router carrying the probe transport. */
  readonly router: WorkflowProbeRouter;
  /** Executor the freeze writes through. */
  readonly db: DBExecutor;
  /** Optional durable handoff invoked before the approval gate writes. */
  readonly onProbeResult?: (result: WorkflowProbeResult) => Promise<void>;
  readonly cache?: WorkflowProbeCache;
  readonly assetCommitSha?: string;
};

/** Install a definition published to an npm registry. */
export type InstallAndApproveRegistryArgs = InstallAndApproveCommonArgs & {
  readonly source: WorkflowDefinitionRegistrySource;
  /** A `name@range` spec for the workflow definition package. */
  readonly pin: string;
  /** URL and credentials for the registry `source` names. */
  readonly registryConfig: RegistryConfig;
  /** Test seam for packument fetches, threaded to closure resolution. Omitted in production. */
  readonly fetchPackument?: PackumentFetcher;
};

/**
 * Install a definition published as a tarball inside a hub `package-registry`
 * asset. The caller mints the asset-read closures (`readBlob`/`listBlobs`) and
 * `resolveAttachment`; this glue never imports the asset service, so hub-service
 * ownership stays at the caller.
 */
export type InstallAndApproveAssetTarballArgs = InstallAndApproveCommonArgs & {
  readonly source: WorkflowDefinitionAssetSource;
  /** A `name@range` spec for the workflow definition package. */
  readonly pin: string;
  /** Reads a blob at `path` from the asset the definition is sourced from. */
  readonly readBlob: (path: string) => Promise<Uint8Array>;
  /** Lists the blob names directly under `dir` in that asset. */
  readonly listBlobs: (dir: string) => Promise<string[]>;
  /** Resolves each asset the closure references to the pack the probe delivers. */
  readonly resolveAttachment: ResolveAssetAttachmentFn;
};

/**
 * Install a definition whose package lives as a git subtree of a hub asset at a
 * pinned commit. The caller binds a `SourceTreeReads` to that commit and
 * supplies the npm `registryConfig` for the external deps; there is no
 * `name@range` pin (the member is selected from `source.package.packageName`).
 * `resolveAttachment` delivers the same git pack the tarball arm does, so the
 * sidecar checks the subtree out of it.
 */
export type InstallAndApproveAssetSourceArgs = InstallAndApproveCommonArgs & {
  readonly source: WorkflowDefinitionAssetSource;
  /** Git-tree reads pinned to `source.package.commitSha`. */
  readonly reads: SourceTreeReads;
  /**
   * The registry name external deps are stamped with in the frozen closure.
   * Must be a name the sidecar's registry map is keyed by (its npm registry).
   */
  readonly registryName: string;
  /** URL and credentials for the npm registry external deps resolve against. */
  readonly registryConfig: RegistryConfig;
  /** Test seam for packument fetches, threaded to closure resolution. Omitted in production. */
  readonly fetchPackument?: PackumentFetcher;
  /** Resolves each asset the closure references to the pack the probe delivers. */
  readonly resolveAttachment: ResolveAssetAttachmentFn;
};

export type InstallAndApproveArgs =
  | InstallAndApproveRegistryArgs
  | InstallAndApproveAssetTarballArgs
  | InstallAndApproveAssetSourceArgs;

// Both asset arms carry an identical `source` field type, so narrow on the
// source's own `package.format` discriminant rather than adding a redundant
// discriminant to the args.
function isAssetSourceInstallArgs(
  args: InstallAndApproveArgs,
): args is InstallAndApproveAssetSourceArgs {
  return (
    args.source.kind === "asset" && args.source.package.format === "source"
  );
}

function isAssetTarballInstallArgs(
  args: InstallAndApproveArgs,
): args is InstallAndApproveAssetTarballArgs {
  return (
    args.source.kind === "asset" && args.source.package.format === "tarball"
  );
}

/**
 * The frozen hand-off `installAndApproveWorkflowDefinition` produces. It carries
 * the gate outcome plus the two values the source-ref deploy frame needs and
 * must NOT recompute at deploy: the inert `projection` the freeze hashed and the
 * frozen dependency `closure` the pin resolved to. Re-resolving either at deploy
 * would reintroduce the non-determinism the freeze eliminates -- a registry that
 * moved between approve and deploy would pin different bytes and project
 * differently, failing the child re-verify -- so both ride from approve verbatim.
 */
export type InstallAndApproveResult = {
  readonly approval: ProbeGateResult;
  readonly projection: WorkflowProjectionDefinition;
  readonly closure: ToolPackageManifest;
  readonly grantSnapshot: GrantWalkSnapshot;
  readonly artifactId?: string;
  readonly assetCommitSha?: string;
};

/**
 * The install/approve orchestration entrypoint the end-to-end flow drives:
 * resolve the frozen closure, probe the sidecar, then gate and freeze the
 * result. This is production glue, not test-only wiring.
 *
 * Returns the gate outcome alongside the inert projection and the frozen
 * closure so the deploy hand-off consumes them verbatim rather than re-probing
 * or re-resolving.
 */
export async function installAndApproveWorkflowDefinition(
  args: InstallAndApproveArgs,
): Promise<InstallAndApproveResult> {
  async function probe(closure: ToolPackageManifest) {
    const assets =
      isAssetSourceInstallArgs(args) || isAssetTarballInstallArgs(args)
        ? await buildSourceAssetMounts(closure, args.resolveAttachment)
        : [];
    const result = await args.router.sendProbe({
      source: args.source,
      closure,
      entry: args.entry,
      ...(assets.length > 0 ? { assets } : {}),
    });
    await args.onProbeResult?.(result);
    return result;
  }
  async function validate(
    probeResult: WorkflowProbeResult,
    closure: ToolPackageManifest,
  ): Promise<InstallAndApproveResult> {
    const approval = await gateAndFreezeProbeResult({
      assetId: args.assetId,
      source: args.source,
      probeResult,
      approvals: args.approvals,
      persist: createDbFrozenApprovalWriter(args.db),
    });
    return {
      approval,
      projection: probeResult.projection,
      closure,
      grantSnapshot: probeResult.grantWalkSnapshot,
      ...(args.assetCommitSha !== undefined
        ? { assetCommitSha: args.assetCommitSha }
        : {}),
    };
  }
  if (args.cache === undefined) {
    const closure = await resolveInstallClosure(args);
    return validate(await probe(closure), closure);
  }
  if (args.assetCommitSha === undefined) {
    throw new Error("A cached workflow probe requires a pinned asset commit");
  }
  const { value, artifactId } = await withCachedWorkflowProbe({
    cache: args.cache,
    revision: {
      assetId: args.assetId,
      assetCommitSha: args.assetCommitSha,
      source: args.source,
      entry: args.entry,
      ...("pin" in args ? { pin: args.pin } : {}),
    },
    resolveClosure: () => resolveInstallClosure(args),
    probe,
    validate,
    // A refused probe is returned to the caller but never reused. One that
    // only differs from the version this caller reviewed answered correctly,
    // so others may.
    passed: (result) =>
      result.approval.ok ||
      result.approval.reason === "reviewed_version_mismatch",
  });
  return artifactId === undefined ? value : { ...value, artifactId };
}

async function resolveInstallClosure(
  args: InstallAndApproveArgs,
): Promise<ToolPackageManifest> {
  let closure: ToolPackageManifest;
  if (isAssetSourceInstallArgs(args)) {
    closure = await resolveWorkflowClosure({
      source: args.source,
      reads: args.reads,
      registryName: args.registryName,
      registryConfig: args.registryConfig,
      ...(args.fetchPackument !== undefined
        ? { fetchPackument: args.fetchPackument }
        : {}),
    });
  } else if (isAssetTarballInstallArgs(args)) {
    closure = await resolveWorkflowClosure({
      source: args.source,
      pin: args.pin,
      readBlob: args.readBlob,
      listBlobs: args.listBlobs,
    });
  } else {
    closure = await resolveWorkflowClosure({
      source: args.source,
      pin: args.pin,
      registryConfig: args.registryConfig,
      ...(args.fetchPackument !== undefined
        ? { fetchPackument: args.fetchPackument }
        : {}),
    });
  }

  return closure;
}
