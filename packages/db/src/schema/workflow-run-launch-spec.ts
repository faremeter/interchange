import { integer, jsonb, pgTable, text, timestamp } from "drizzle-orm/pg-core";

import { principal } from "./principals";
import { workflowRun } from "./workflow-run";
import { workflowDefinitionArtifact } from "./workflow-definition-artifacts";

/**
 * Immutable inputs a generation's first deploy launches the workflow from.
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
  createdAt: timestamp("created_at").notNull().defaultNow(),
});
