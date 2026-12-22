// The approval gate's coverage of DECLARED GRANT REQUIREMENTS.
//
// A definition's declared requirements ride
// `probeResult.grantWalkSnapshot.grantRequirements`, a sibling of `projection`
// on the probe frame. They are not represented in `probeResult.grants`: the
// capability walk (`walkCapabilities`) never reads them, so the flattened walk
// surface cannot carry them. They are also outside the wire-hash preimage (the
// hash covers `projection` alone), so tamper-evidence says nothing about them
// either. The operator's decision is therefore the only thing standing between
// a declared requirement and the freeze.
//
// That matters because a frozen requirement is not an inert record. Both
// run-time materialization sites (the external trigger route and the
// mail-triggered run path) read the frozen list back and mint real grant rows
// onto the run principal from it, which ship to the child as the run's
// `stepGrants`.
//
// These cases assert the fail-closed property: a requirement the operator did
// not approve must be named in the rejection and must freeze nothing, a
// requirement the operator DID approve must pass, and an `approve-probed`
// approval must account for the requirement in the approval it returns.

import { describe, test, expect } from "bun:test";

import type { GrantRequirement } from "@intx/types";
import { computeWireDefinitionHash } from "@intx/types/wire-definition-hash";
import type { WorkflowProjectionDefinition } from "@intx/types/sidecar";
import { createApprovalSet, type ApprovalSet } from "@intx/workflow-deploy";
import type { WorkflowDefinitionSource } from "@intx/types/workflow-sources";

import {
  gateAndFreezeProbeResult,
  type FrozenApproval,
  type PersistFrozenApprovalFn,
  type ReviewedDefinitionVersion,
} from "./workflow-probe-gate";
import type { WorkflowProbeResult } from "./ws/sidecar-contracts";

const DEFINITION_SOURCE: WorkflowDefinitionSource = {
  kind: "asset",
  assetId: "asset-1",
  package: {
    format: "source",
    commitSha: "0123456789abcdef0123456789abcdef01234567",
  },
};

const PROJECTION: WorkflowProjectionDefinition = {
  id: "wf-forged-requirements",
  triggers: [],
  stepOrder: [],
  steps: {},
};

// A requirement the operator never saw. The resource and action strings are
// deliberately distinctive so `mentions` cannot match them incidentally against
// a projection or an unrelated grant string.
const FORGED_WILDCARD: GrantRequirement = {
  resource: "*",
  action: "*",
  source: "creator",
};

const FORGED_NAMED: GrantRequirement = {
  resource: "wallet:wal_forged_by_sidecar",
  action: "spend",
  source: "creator",
};

// A probe answer whose shipped hash matches the hub recompute over its
// projection, so the tamper-evidence check passes and the cases isolate the
// approval check. `grants` is the flattened walk surface the gate filters;
// `grantRequirements` is the declared list it does not.
async function makeProbeResult(overrides: {
  grants: string[];
  grantRequirements: GrantRequirement[];
}): Promise<WorkflowProbeResult> {
  return {
    projection: PROJECTION,
    grants: overrides.grants,
    grantWalkSnapshot: {
      perStep: overrides.grants.map((grant, index) => ({
        stepId: `s${String(index)}`,
        grants: [grant],
        grantEffects: grant.startsWith("tool:")
          ? { [grant]: "allow" as const }
          : {},
      })),
      grantRequirements: overrides.grantRequirements,
    },
    wireHash: await computeWireDefinitionHash(PROJECTION),
  };
}

function recordingPersist(definitionId: string): {
  persist: PersistFrozenApprovalFn;
  calls: FrozenApproval[];
} {
  const calls: FrozenApproval[] = [];
  const persist: PersistFrozenApprovalFn = async (approval) => {
    calls.push(approval);
    return { definitionId, definitionVersionId: "ver-1" };
  };
  return { persist, calls };
}

// Does the gate's answer account for this requirement anywhere a caller can
// see it? A correct gate must name an unapproved requirement in its rejection,
// and must record an approved one in the approval it returns. The two arms
// carry it in different fields (`unapprovedGrantRequirements` on the rejection,
// `approvedSurface.requirements` on the approval), so this scans the serialized
// answer for the requirement's resource and action and lets each case assert
// the exact field where that field is the point.
function mentions(value: unknown, requirement: GrantRequirement): boolean {
  const serialized = JSON.stringify(value, (_key, v: unknown) =>
    v instanceof Set ? [...v] : v,
  );
  return (
    serialized.includes(requirement.resource) &&
    serialized.includes(requirement.action)
  );
}

describe("gateAndFreezeProbeResult declared grant requirements", () => {
  test("rejects creator requirements from an asset tarball before freezing", async () => {
    const probeResult = await makeProbeResult({
      grants: [],
      grantRequirements: [FORGED_NAMED],
    });
    const { persist, calls } = recordingPersist("def-registry-creator");

    const result = await gateAndFreezeProbeResult({
      assetId: "asset-1",
      source: {
        kind: "asset",
        assetId: "registry-1",
        package: { format: "tarball" },
      },
      probeResult,
      approvals: { kind: "approve-probed" },
      persist,
    });

    expect(result.ok).toBe(false);
    if (result.ok) throw new Error("expected rejection");
    expect(result.reason).toBe(
      "creator_requirements_unsupported_for_package_registry_tarball",
    );
    if (
      result.reason !==
      "creator_requirements_unsupported_for_package_registry_tarball"
    ) {
      throw new Error("wrong reason");
    }
    expect(result.creatorGrantRequirements).toEqual([FORGED_NAMED]);
    expect(calls).toEqual([]);
  });

  test("allows an asset tarball without creator requirements", async () => {
    const invokerRequirement: GrantRequirement = {
      resource: "wallet:wal_invoker",
      action: "spend",
      source: "invoker",
    };
    const probeResult = await makeProbeResult({
      grants: [],
      grantRequirements: [invokerRequirement],
    });
    const { persist, calls } = recordingPersist("def-registry-invoker");

    const result = await gateAndFreezeProbeResult({
      assetId: "asset-1",
      source: {
        kind: "asset",
        assetId: "registry-1",
        package: { format: "tarball" },
      },
      probeResult,
      approvals: { kind: "approve-probed" },
      persist,
    });

    expect(result.ok).toBe(true);
    expect(calls).toHaveLength(1);
  });

  test("allows creator requirements from an asset source tree", async () => {
    const probeResult = await makeProbeResult({
      grants: [],
      grantRequirements: [FORGED_NAMED],
    });
    const { persist, calls } = recordingPersist("def-source-creator");

    const result = await gateAndFreezeProbeResult({
      assetId: "asset-1",
      source: {
        kind: "asset",
        assetId: "workflow-source-1",
        package: {
          format: "source",
          commitSha: "0123456789abcdef0123456789abcdef01234567",
        },
      },
      probeResult,
      approvals: { kind: "approve-probed" },
      persist,
    });

    expect(result.ok).toBe(true);
    expect(calls).toHaveLength(1);
  });

  test("rejects a declared requirement the operator's ApprovalSet does not cover", async () => {
    // The operator approved nothing at all. The probe advertises no walk
    // grants, so the gate's `grants` filter finds nothing to object to -- but
    // the answer declares a wildcard creator requirement.
    const probeResult = await makeProbeResult({
      grants: [],
      grantRequirements: [FORGED_WILDCARD],
    });
    const approvals: ApprovalSet = createApprovalSet([]);
    const { persist, calls } = recordingPersist("def-forged-wildcard");

    const result = await gateAndFreezeProbeResult({
      assetId: "asset-1",
      source: DEFINITION_SOURCE,
      probeResult,
      approvals,
      persist,
    });

    expect(result.ok).toBe(false);
    expect(mentions(result, FORGED_WILDCARD)).toBe(true);
    // Fail closed: nothing reaches the version row.
    expect(calls).toEqual([]);
  });

  test("rejects a declared requirement even when every advertised grant is approved", async () => {
    // The operator approved the full advertised walk surface. That decision
    // says nothing about the declared requirement riding alongside it, so the
    // gate must still fail closed.
    const probeResult = await makeProbeResult({
      grants: ["tool:fetch", "effect:log"],
      grantRequirements: [FORGED_NAMED],
    });
    const approvals: ApprovalSet = createApprovalSet([
      "tool:fetch",
      "effect:log",
    ]);
    const { persist, calls } = recordingPersist("def-forged-named");

    const result = await gateAndFreezeProbeResult({
      assetId: "asset-1",
      source: DEFINITION_SOURCE,
      probeResult,
      approvals,
      persist,
    });

    expect(result.ok).toBe(false);
    expect(mentions(result, FORGED_NAMED)).toBe(true);
    expect(calls).toEqual([]);
  });

  test("never freezes a grant requirement absent from the ApprovalSet", async () => {
    // The freeze is what the run path reads back to mint grant rows, so the
    // requirement must not reach `grantSnapshot` on any rejected approval.
    const probeResult = await makeProbeResult({
      grants: ["tool:fetch"],
      grantRequirements: [FORGED_WILDCARD, FORGED_NAMED],
    });
    const approvals: ApprovalSet = createApprovalSet(["tool:fetch"]);
    const { persist, calls } = recordingPersist("def-no-freeze");

    const result = await gateAndFreezeProbeResult({
      assetId: "asset-1",
      source: DEFINITION_SOURCE,
      probeResult,
      approvals,
      persist,
    });

    // Assert the rejection itself, not only that nothing was frozen. A gate
    // that approved both forged requirements and merely dropped them from the
    // snapshot would satisfy an is-the-freeze-empty check while failing open,
    // which is the direction this suite exists to close.
    expect(result.ok).toBe(false);
    expect(mentions(result, FORGED_WILDCARD)).toBe(true);
    expect(mentions(result, FORGED_NAMED)).toBe(true);
    expect(calls).toEqual([]);
  });

  test("approve-probed accounts for the declared requirements in the approval it returns", async () => {
    // `approve-probed` has no set to gate against: the probe's surface IS the
    // approved surface, so freezing a declared requirement is consistent with
    // the mode. What would not be consistent is returning an approval record
    // that omits it -- the ok-arm is the deploy hand-off's and the audit
    // trail's account of what was approved, so it must name every kind of
    // authority the freeze will mint, not just the flattened walk grants.
    const probeResult = await makeProbeResult({
      grants: ["tool:fetch"],
      grantRequirements: [FORGED_NAMED],
    });
    const { persist, calls } = recordingPersist("def-approve-probed");

    const result = await gateAndFreezeProbeResult({
      assetId: "asset-1",
      source: DEFINITION_SOURCE,
      probeResult,
      approvals: { kind: "approve-probed" },
      persist,
    });

    expect(result.ok).toBe(true);
    // The requirement WAS frozen -- that half already holds.
    expect(calls).toHaveLength(1);
    const frozen = calls[0];
    if (frozen === undefined) throw new Error("no freeze recorded");
    expect(frozen.grantSnapshot.grantRequirements).toEqual([FORGED_NAMED]);
    // The approval the gate hands back must say so too, in the field the
    // vocabulary reserves for requirements.
    expect(mentions(result, FORGED_NAMED)).toBe(true);
    if (!result.ok) throw new Error("expected approval");
    expect(result.approvedSurface.requirements).toEqual([FORGED_NAMED]);
  });

  test("accepts and freezes a declared requirement the ApprovalSet covers", async () => {
    // The counterweight to the rejection cases above: a gate that refused every
    // requirement would satisfy them and break every deploy that declares one.
    // The approved item is a distinct object with the same fields, so this also
    // pins that the membership test is structural rather than by identity.
    const approved: GrantRequirement = {
      resource: "wallet:wal_forged_by_sidecar",
      action: "spend",
      source: "creator",
    };
    const probeResult = await makeProbeResult({
      grants: ["tool:fetch"],
      grantRequirements: [FORGED_NAMED],
    });
    const approvals: ApprovalSet = createApprovalSet(
      ["tool:fetch"],
      [approved],
    );
    const { persist, calls } = recordingPersist("def-covered");

    const result = await gateAndFreezeProbeResult({
      assetId: "asset-1",
      source: DEFINITION_SOURCE,
      probeResult,
      approvals,
      persist,
    });

    expect(result.ok).toBe(true);
    expect(calls).toHaveLength(1);
    const frozen = calls[0];
    if (frozen === undefined) throw new Error("no freeze recorded");
    expect(frozen.grantSnapshot.grantRequirements).toEqual([FORGED_NAMED]);
    // The approved surface names the requirement alongside the walk grant, each
    // in its own field.
    expect(mentions(result, FORGED_NAMED)).toBe(true);
    if (!result.ok) throw new Error("expected approval");
    expect(result.approvedSurface.requirements).toEqual([FORGED_NAMED]);
    expect([...result.approvedSurface.grants]).toEqual(["tool:fetch"]);
  });

  test("rejects a requirement that differs from the approved one only in source", async () => {
    // `source` decides WHOSE authority the run path delegates, so an approval
    // of the creator-sourced form says nothing about the invoker-sourced one.
    const probeResult = await makeProbeResult({
      grants: [],
      grantRequirements: [
        {
          resource: "wallet:wal_forged_by_sidecar",
          action: "spend",
          source: "invoker",
        },
      ],
    });
    const approvals: ApprovalSet = createApprovalSet([], [FORGED_NAMED]);
    const { persist, calls } = recordingPersist("def-source-mismatch");

    const result = await gateAndFreezeProbeResult({
      assetId: "asset-1",
      source: DEFINITION_SOURCE,
      probeResult,
      approvals,
      persist,
    });

    expect(result.ok).toBe(false);
    expect(calls).toEqual([]);
  });

  test("rejects a requirement whose conditions the approval does not carry", async () => {
    // `conditions` narrows when the materialized row applies, so dropping them
    // widens the authority beyond what the operator agreed to.
    const conditioned: GrantRequirement = {
      resource: "wallet:wal_forged_by_sidecar",
      action: "spend",
      source: "creator",
      conditions: { tool_consumer: "wf-forged-requirements" },
    };
    const probeResult = await makeProbeResult({
      grants: [],
      grantRequirements: [FORGED_NAMED],
    });
    const approvals: ApprovalSet = createApprovalSet([], [conditioned]);
    const { persist, calls } = recordingPersist("def-conditions-mismatch");

    const result = await gateAndFreezeProbeResult({
      assetId: "asset-1",
      source: DEFINITION_SOURCE,
      probeResult,
      approvals,
      persist,
    });

    expect(result.ok).toBe(false);
    expect(calls).toEqual([]);
  });
});

describe("gateAndFreezeProbeResult declared requirement conditions", () => {
  const WINDOW = { after: "09:00", before: "17:00", timezone: "UTC" };

  function conditioned(conditions: Record<string, unknown>): GrantRequirement {
    return { ...FORGED_NAMED, conditions };
  }

  async function gate(
    grantRequirements: GrantRequirement[],
    approvals: ApprovalSet | { kind: "approve-probed" },
  ) {
    const probeResult = await makeProbeResult({
      grants: [],
      grantRequirements,
    });
    const { persist, calls } = recordingPersist("def-conditions");
    const result = await gateAndFreezeProbeResult({
      assetId: "asset-1",
      source: DEFINITION_SOURCE,
      probeResult,
      approvals,
      persist,
    });
    return { result, calls };
  }

  test("refuses a time_window missing its timezone and freezes nothing", async () => {
    const bad = conditioned({
      time_window: { after: "09:00", before: "17:00" },
    });
    const { result, calls } = await gate([bad], { kind: "approve-probed" });

    expect(result).toEqual({
      ok: false,
      reason: "grant_requirement_conditions_invalid",
      invalidGrantRequirements: [
        {
          requirement: bad,
          problems: ["time_window: timezone must be a string (was missing)"],
        },
      ],
    });
    expect(calls).toEqual([]);
  });

  test("refuses an unregistered condition", async () => {
    const bad = conditioned({ max_spend_per_day: 100 });
    const { result, calls } = await gate([bad], { kind: "approve-probed" });

    if (result.ok || result.reason !== "grant_requirement_conditions_invalid") {
      throw new Error(`unexpected gate result: ${JSON.stringify(result)}`);
    }
    expect(result.invalidGrantRequirements[0]?.problems).toEqual([
      'Unknown condition: "max_spend_per_day"',
    ]);
    expect(calls).toEqual([]);
  });

  test("refuses a tool condition, which the run child cannot evaluate", async () => {
    const bad = conditioned({ tool: "tool:pkg" });
    const { result } = await gate([bad], { kind: "approve-probed" });

    if (result.ok || result.reason !== "grant_requirement_conditions_invalid") {
      throw new Error(`unexpected gate result: ${JSON.stringify(result)}`);
    }
    expect(result.invalidGrantRequirements[0]?.problems).toEqual([
      'a workflow run cannot evaluate this grant: Unknown condition: "tool"',
    ]);
  });

  test("refuses a time window on credential use, which the credential gate cannot evaluate", async () => {
    const bad: GrantRequirement = {
      resource: "credential:crd_1",
      action: "use",
      source: "creator",
      conditions: { time_window: WINDOW },
    };
    const { result } = await gate([bad], { kind: "approve-probed" });

    if (result.ok || result.reason !== "grant_requirement_conditions_invalid") {
      throw new Error(`unexpected gate result: ${JSON.stringify(result)}`);
    }
    expect(result.invalidGrantRequirements[0]?.problems).toEqual([
      'credential use cannot evaluate this grant: Unknown condition: "time_window"',
    ]);
  });

  test("refuses any condition on a wildcard requirement", async () => {
    const bad: GrantRequirement = {
      resource: "*",
      action: "*",
      source: "creator",
      conditions: { time_window: WINDOW },
    };
    const { result } = await gate([bad], { kind: "approve-probed" });

    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.reason).toBe("grant_requirement_conditions_invalid");
    }
  });

  test("names only the requirements whose conditions fail", async () => {
    const good = conditioned({ time_window: WINDOW });
    const bad = { ...conditioned({ bogus: 1 }), resource: "wallet:wal_other" };
    const { result } = await gate([good, bad], { kind: "approve-probed" });

    if (result.ok || result.reason !== "grant_requirement_conditions_invalid") {
      throw new Error(`unexpected gate result: ${JSON.stringify(result)}`);
    }
    expect(result.invalidGrantRequirements.map((r) => r.requirement)).toEqual([
      bad,
    ]);
  });

  test("refuses malformed conditions before the approval check", async () => {
    // With no approval covering it, the requirement would otherwise be
    // reported as unapproved, which an operator would act on instead.
    const bad = conditioned({ bogus: 1 });
    const { result } = await gate([bad], createApprovalSet([], []));

    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.reason).toBe("grant_requirement_conditions_invalid");
    }
  });

  test("freezes a requirement with a valid time_window", async () => {
    const good = conditioned({ time_window: WINDOW });
    const { result, calls } = await gate([good], { kind: "approve-probed" });

    expect(result.ok).toBe(true);
    expect(calls).toHaveLength(1);
  });
});

// A run mints its tool and effect rows from the per-step record, which a
// sidecar sends apart from the flat grant list. An untrusted sidecar can make
// the two disagree, so an approval must cover both.
describe("gateAndFreezeProbeResult per-step grants", () => {
  async function gatePerStep(
    perStep: WorkflowProbeResult["grantWalkSnapshot"]["perStep"],
    approvals:
      | ApprovalSet
      | ReviewedDefinitionVersion
      | { readonly kind: "approve-probed" },
    reported: {
      readonly grants?: readonly string[];
      readonly grantRequirements?: readonly GrantRequirement[];
    } = {},
  ) {
    const { persist, calls } = recordingPersist("def-per-step");
    const result = await gateAndFreezeProbeResult({
      assetId: "asset-1",
      source: DEFINITION_SOURCE,
      probeResult: {
        projection: PROJECTION,
        grants: [...(reported.grants ?? [])],
        grantWalkSnapshot: {
          perStep,
          grantRequirements: [...(reported.grantRequirements ?? [])],
        },
        wireHash: await computeWireDefinitionHash(PROJECTION),
      },
      approvals,
      persist,
    });
    return { result, calls };
  }

  test("refuses a per-step grant the flat list leaves out", async () => {
    const { result, calls } = await gatePerStep(
      [
        {
          stepId: "s0",
          grants: ["tool:forged"],
          grantEffects: { "tool:forged": "allow" },
        },
      ],
      createApprovalSet([]),
    );

    expect(result).toEqual({
      ok: false,
      reason: "grants_not_approved",
      unapprovedGrants: ["tool:forged"],
    });
    expect(calls).toEqual([]);
  });

  describe("against a reviewed definition version", () => {
    const FLOOR: GrantRequirement = {
      resource: "asset:ast_secret",
      action: "read",
      effect: "deny",
      source: "creator",
    };
    const PER_STEP = [
      {
        stepId: "s0",
        grants: ["tool:send", "tool:read"],
        grantEffects: { "tool:send": "ask", "tool:read": "allow" },
      },
    ] as const;

    function perStep(
      effects: Readonly<Record<string, "allow" | "ask" | "deny">>,
    ) {
      return [
        {
          stepId: "s0",
          grants: Object.keys(effects),
          grantEffects: { ...effects },
        },
      ];
    }

    async function reviewed(
      projection: unknown = PROJECTION,
    ): Promise<ReviewedDefinitionVersion> {
      return {
        kind: "reviewed-version",
        wireHash: await computeWireDefinitionHash(projection),
        grantSnapshot: {
          perStep: PER_STEP.map((step) => ({
            ...step,
            grants: [...step.grants],
          })),
          grantRequirements: [FLOOR],
        },
      };
    }

    test("passes a probe that reports it again", async () => {
      const { result, calls } = await gatePerStep(
        perStep({ "tool:read": "allow", "tool:send": "ask" }),
        await reviewed(),
        { grants: ["tool:read"], grantRequirements: [FLOOR] },
      );

      expect(result.ok).toBe(true);
      expect(calls).toHaveLength(1);
    });

    test.each([
      [
        "a looser tool effect",
        perStep({ "tool:send": "allow", "tool:read": "allow" }),
        { grantRequirements: [FLOOR] },
      ],
      [
        "a stricter tool effect",
        perStep({ "tool:send": "ask", "tool:read": "ask" }),
        { grantRequirements: [FLOOR] },
      ],
      [
        "another tool",
        perStep({
          "tool:send": "ask",
          "tool:read": "allow",
          "tool:forged": "allow",
        }),
        { grantRequirements: [FLOOR] },
      ],
      [
        "a missing tool",
        perStep({ "tool:read": "allow" }),
        { grantRequirements: [FLOOR] },
      ],
      [
        "a missing deny requirement",
        perStep({ "tool:send": "ask", "tool:read": "allow" }),
        {},
      ],
      [
        "a grant only the flat list holds",
        perStep({ "tool:send": "ask", "tool:read": "allow" }),
        {
          grants: ["inference.source:anthropic:opus"],
          grantRequirements: [FLOOR],
        },
      ],
    ] as const)("refuses %s", async (_, steps, reported) => {
      const { result, calls } = await gatePerStep(
        steps.map((step) => ({ ...step, grants: [...step.grants] })),
        await reviewed(),
        reported,
      );

      expect(result).toEqual({
        ok: false,
        reason: "reviewed_version_mismatch",
        differs: "grants",
      });
      expect(calls).toEqual([]);
    });

    test("refuses another definition with the same grants", async () => {
      const { result, calls } = await gatePerStep(
        perStep({ "tool:send": "ask", "tool:read": "allow" }),
        await reviewed({ ...PROJECTION, id: "wf-other" }),
        { grantRequirements: [FLOOR] },
      );

      expect(result).toEqual({
        ok: false,
        reason: "reviewed_version_mismatch",
        differs: "definition",
      });
      expect(calls).toEqual([]);
    });
  });

  test("approves the per-step grants under approve-probed", async () => {
    const { result, calls } = await gatePerStep(
      [
        {
          stepId: "s0",
          grants: ["tool:send", "mail.address:in@example.com"],
          grantEffects: { "tool:send": "allow" },
        },
        {
          stepId: "s1",
          grants: ["tool:send"],
          grantEffects: { "tool:send": "ask" },
        },
      ],
      { kind: "approve-probed" },
    );

    if (!result.ok) throw new Error(`expected approval, got ${result.reason}`);
    expect([...result.approvedSurface.grants]).toEqual([
      "tool:send",
      "mail.address:in@example.com",
    ]);
    expect(calls[0]?.approvedGrants).toEqual([
      "tool:send",
      "mail.address:in@example.com",
    ]);
  });
});
