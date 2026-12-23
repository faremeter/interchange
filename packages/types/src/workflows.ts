// Status vocabulary for the first-class workflow definition model, kept in its
// own workflow-scoped module.
export const workflowDefinitionStatuses = [
  "probed",
  "deployed",
  "stopped",
] as const;
export type WorkflowDefinitionStatus =
  (typeof workflowDefinitionStatuses)[number];

export const workflowDefinitionVersionStatuses = [
  "active",
  "inactive",
  "failed",
] as const;
export type WorkflowDefinitionVersionStatus =
  (typeof workflowDefinitionVersionStatuses)[number];

import { type } from "arktype";

import "./doc-meta";
import { CredentialBinding } from "./credentials";
import { grantEffects, GrantRequirement } from "./grants";
import { registeredSidecarHint, SidecarLabel } from "./sidecar-registration";
import { StepStateImport } from "./step-state-snapshot";
import { WorkflowLifecyclePolicy } from "./workflow-lifecycle";
import { WorkflowDefinitionSource } from "./workflow-sources";

const WorkflowDefinitionStatusType = type.enumerated(
  ...workflowDefinitionStatuses,
);
const WorkflowDefinitionVersionStatusType = type.enumerated(
  ...workflowDefinitionVersionStatuses,
);

const ReportedGrants = type("string[]").describe(
  "The grants the probe reported the workflow's steps use.",
);
const ReportedToolEffects = type({
  "[string]": type.enumerated(...grantEffects),
}).describe(
  "The effect each tool grant runs with. `ask` needs approval for each call.",
);
const ReportedGrantRequirements = GrantRequirement.array().describe(
  "The grant requirements the probe reported the workflow declares.",
);

// One entry in a definition's version history. The grant fields are absent
// from a version no probe has reported yet.
export const WorkflowDefinitionVersion = type({
  id: "string",
  version: "string",
  status: WorkflowDefinitionVersionStatusType,
  "grants?": ReportedGrants,
  "toolEffects?": ReportedToolEffects,
  "grantRequirements?": ReportedGrantRequirements,
  createdAt: "string",
});

// The first-class workflow definition, as returned by the definition routes.
export const WorkflowDefinitionResponse = type({
  id: "string",
  tenantId: "string",
  name: "string",
  "description?": "string | null",
  currentVersion: "string",
  "lifecycle?": WorkflowLifecyclePolicy,
  status: WorkflowDefinitionStatusType.describe(
    "Lifecycle state of the definition: `probed` (saved by a probe and never deployed), `deployed` (a launchable version is active) or `stopped` (deactivated).",
  ),
  createdAt: "string",
  updatedAt: "string",
});

export const UpdateWorkflowDefinitionLifecycle = type({
  lifecycle: WorkflowLifecyclePolicy,
}).onUndeclaredKey("reject");

export const WorkflowDeploymentStatus = type.enumerated(
  "deployed",
  "pending",
  "recovering",
  "unlinked",
  "releasing",
  "released",
  "failed",
  "destroy_failed",
);
export type WorkflowDeploymentStatus = typeof WorkflowDeploymentStatus.infer;

export const WorkflowDeploymentResponse = type({
  id: "string",
  tenantId: "string",
  definitionAssetId: "string",
  status: WorkflowDeploymentStatus.describe(
    "Deployment lifecycle status. `recovering` means the Hub is replacing deployment capacity, or removing the copy of a paused deployment. `unlinked` means a paused deployment holds no capacity until a wake places it again. `failed` is a terminal allocation failure with no infrastructure. `destroy_failed` means automatic cleanup stopped. Read `GET /api/tenants/:tenantId/workflows/runs/:runId/lifecycle` for the allocation's failure code and message.",
  ),
  createdAt: "string",
});
export type WorkflowDeploymentResponse =
  typeof WorkflowDeploymentResponse.infer;

// Response for the run-trigger path. The trigger fires a mail at the
// deployment address; the run id is minted by the supervisor on the
// sidecar side and is not known synchronously here, so the caller
// correlates the downstream RunStarted via the returned messageId.
export const WorkflowRunTriggerResponse = type({
  runId: "string",
  address: "string",
  messageId: "string",
});
export type WorkflowRunTriggerResponse =
  typeof WorkflowRunTriggerResponse.infer;

export const WorkflowRunListResponse = type({
  runIds: "string[]",
});
export type WorkflowRunListResponse = typeof WorkflowRunListResponse.infer;

// Request body for the general workflow deploy. The definition is CODE-SOURCED:
// `source` names where its bytes come from and `entry` the `interchange.workflow`
// module the sidecar evaluates; the hub installs + probes + gates + freezes it
// and deploys by source-ref. The caller supplies the ordered catalog offerings
// from which the Hub resolves the inference chain. `pin` selects the definition
// package for the `registry` and asset-`tarball` variants (asset-`source`
// selects by `packageName`). The `source` union is validated at this boundary.
// `stepState` starts agent steps from exported state, keyed by the key of
// each step's place.
const SourceOfferingIds = type("string > 0")
  .array()
  .atLeastLength(1)
  .narrow(
    (offeringIds, ctx) =>
      new Set(offeringIds).size === offeringIds.length ||
      ctx.mustBe("a list of unique catalog offering ids"),
  );

const PlacementHint = type("0 < string <= 256")
  // A label no registered sidecar can carry would only exhaust provisioning.
  .narrow((hint, ctx) => {
    const label = registeredSidecarHint(hint)?.label;
    return (
      label === undefined ||
      SidecarLabel.allows(label) ||
      ctx.mustBe("'registered:' followed by a sidecar label")
    );
  });

export const DeployWorkflowRequest = type({
  source: WorkflowDefinitionSource,
  entry: type("string > 0").configure({
    doc: "Path of the `interchange.workflow` entry module that the sidecar evaluates, relative to the root of the definition package.",
  }),
  sourceOfferingIds: SourceOfferingIds,
  defaultSourceOfferingId: type("string > 0").configure({
    doc: "The catalog offering whose inference source starts active. It must be one of `sourceOfferingIds`; the other offerings are the failover chain.",
  }),
  "pin?": "string > 0",
  "stepState?": StepStateImport,
  "placementHint?": PlacementHint.configure({
    doc: "Where the deployer would like the deployment to run. 'registered' places it on a registered sidecar that may run it, and 'registered:<label>' on one carrying that label. The deployment then acts for the user who made it. A run may ask for one only when its own deployment did, and whatever a run deploys, with this hint or without it, acts for the same person as the run's own deployment. Once a deployment has been placed on a tenant's sidecar, neither it nor anything its runs deploy after that is placed on a person's own sidecar. A workflow that delegates its creator's authority runs on one only when it acts for its creator. The Hub passes any other hint unread to the sidecar provisioner chooser and provisioners, which may ignore it.",
  }),
  "definitionVersionId?": type("string > 0").configure({
    doc: "A definition version a probe of the same workflow asset returned. The deployment's own probe must report exactly that definition with the same grants, tool effects and grant requirements; otherwise the deployment fails with `definition_version_mismatch`. It does not pin the workflow's code; the source's `commitSha` does. Without one, the deployment gets whatever its probe reports.",
  }),
});
export type DeployWorkflowRequest = typeof DeployWorkflowRequest.infer;

// Request body for a probe. It is placed as a deployment with the same body
// would be.
export const ProbeWorkflowRequest = type({
  source: WorkflowDefinitionSource,
  entry: "string > 0",
  "pin?": "string > 0",
  "placementHint?": PlacementHint.configure({
    doc: "Where the probe should run, read as a deployment's placement hint.",
  }),
});
export type ProbeWorkflowRequest = typeof ProbeWorkflowRequest.infer;

// A definition version with the access its probe reported.
export const ProbedDefinitionVersionResponse = type({
  definitionVersionId: "string",
  definitionId: "string",
  version: "string",
  grants: ReportedGrants,
  toolEffects: ReportedToolEffects,
  grantRequirements: ReportedGrantRequirements,
  credentialBindings: CredentialBinding.array().describe(
    "The credentials the probe reported the workflow binds. The Hub sends their secrets to the sidecar that runs the deployment.",
  ),
  hubConsumers: type("string[]").describe(
    "The tools and actions the probe reported declare `interchange.hub`, as `tool:<id>` and `action:<handler>`. Each gets a token for the Hub API that acts with the run's grants, and the Hub sends it to the sidecar that runs the deployment.",
  ),
  createdAt: type("string").describe("When a probe first reported this."),
});
export type ProbedDefinitionVersionResponse =
  typeof ProbedDefinitionVersionResponse.infer;

export const ProbeWorkflowResponse = ProbedDefinitionVersionResponse.merge({
  answeredBy: type
    .enumerated("operator", "tenant", "principal")
    .describe(
      "Who holds the sidecar that answered this probe: the operator, the tenant, or one principal. A sidecar can report anything, so an answer is as trustworthy as whoever holds it. The Hub does not store this.",
    ),
  "answeredByPrincipalId?": "string",
});
export type ProbeWorkflowResponse = typeof ProbeWorkflowResponse.infer;

// Request body for signal delivery. `signalId` is caller-supplied and
// stable: the workflow-run state machine dedups on `observedSignalIds`,
// so a server-generated id would defeat idempotent retries. Reject an
// empty id at the boundary rather than letting a blank value reach the
// supervisor.
export const DeliverSignalRequest = type({
  runId: "string > 0",
  signalName: "string > 0",
  signalId: "string > 0",
  "payload?": "unknown",
  // Addresses one onTrigger relay park. Absent, delivery stays
  // name-FIFO and does not complete a correlated park.
  "correlationId?": "string > 0",
});
export type DeliverSignalRequest = typeof DeliverSignalRequest.infer;
