import {
  boolean,
  integer,
  jsonb,
  pgTable,
  text,
  timestamp,
} from "drizzle-orm/pg-core";

import { principal } from "./principals";
import { workflowRun } from "./workflow-run";
import { workflowDefinitionArtifact } from "./workflow-definition-artifacts";

/**
 * Inputs a generation's first deploy launches the workflow from. All but
 * `tenantSidecarsOnly` are immutable.
 * Secrets are deliberately excluded: source offering ids are resolved against
 * the current catalog and principal authority when a generation is launched.
 */
export const workflowRunLaunchSpec = pgTable("workflow_run_launch_spec", {
  anchorRunId: text("anchor_run_id")
    .primaryKey()
    .references(() => workflowRun.id, { onDelete: "cascade" }),
  schemaVersion: integer("schema_version").notNull().default(1),
  sessionId: text("session_id").notNull(),
  deploymentDomain: text("deployment_domain").notNull(),
  sourceAuthorityPrincipalId: text("source_authority_principal_id")
    .notNull()
    .references(() => principal.id, { onDelete: "restrict" }),
  frozenApprovalBundle: jsonb("frozen_approval_bundle").notNull(),
  definitionArtifactId: text("definition_artifact_id").references(
    () => workflowDefinitionArtifact.id,
    { onDelete: "restrict" },
  ),
  grantSnapshot: jsonb("grant_snapshot"),
  sourceOfferingIds: jsonb("source_offering_ids").notNull(),
  defaultSourceOfferingId: text("default_source_offering_id").notNull(),
  // The deployer's placement hint, kept so every later placement of this
  // deployment passes the same one to its provisioner.
  placementHint: text("placement_hint"),
  // The person a deployment on registered sidecars acts for: its deployer,
  // or the person the deploying run acts for. Whoever runs those machines can
  // act as the run, so it may hold no authority that person lacks, and
  // neither may anything it deploys, wherever that runs.
  actingForPrincipalId: text("acting_for_principal_id").references(
    () => principal.id,
    { onDelete: "restrict" },
  ),
  // Set once this deployment, or the one that deployed it, was placed on a
  // tenant's sidecar. Whoever runs that machine can write the history the
  // deployment resumes from and deploy code with its token, so neither may
  // reach a person's own machine.
  tenantSidecarsOnly: boolean("tenant_sidecars_only").notNull().default(false),
  createdAt: timestamp("created_at").notNull().defaultNow(),
});
