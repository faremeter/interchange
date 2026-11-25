import { sql } from "drizzle-orm";
import {
  check,
  index,
  integer,
  jsonb,
  pgTable,
  text,
  timestamp,
  uniqueIndex,
} from "drizzle-orm/pg-core";

import { bytea } from "./column-types";
import { workflowRun } from "./workflow-run";

export const workflowRunDispatchStatuses = [
  "pending",
  "acknowledged",
  "abandoned",
  "settled",
  "failed",
] as const;

export type WorkflowRunDispatchStatus =
  (typeof workflowRunDispatchStatuses)[number];

// These outcomes can still be resolved from Git. Abandoned deliveries cannot
// be retried; stopping their workflow does not prove whether it accepted them.
export const unresolvedWorkflowRunDispatchStatuses = [
  "pending",
  "acknowledged",
  "abandoned",
] as const;

export const workflowRunDispatchKinds = ["mail", "signal"] as const;
export type WorkflowRunDispatchKind = (typeof workflowRunDispatchKinds)[number];

/**
 * Hub-owned delivery state for one inbound workflow message. The raw payload
 * remains durable until the workflow-run Git claim-check reaches `consumed`;
 * a sidecar-local enqueue acknowledgement alone does not settle the row.
 */
export const workflowRunDispatch = pgTable(
  "workflow_run_dispatch",
  {
    id: text("id").primaryKey(),
    anchorRunId: text("anchor_run_id")
      .notNull()
      .references(() => workflowRun.id, { onDelete: "cascade" }),
    messageId: text("message_id").notNull(),
    // The row's identity within its anchor run. A mail row's key is derived
    // from its sender and Message-ID (`deriveDeliveryKey`), so two senders'
    // mail with one Message-ID are two rows; a signal row's key is its signal
    // id. A mail row that predates the key and has no sender keeps its
    // Message-ID as its key.
    deliveryKey: text("delivery_key").notNull(),
    kind: text("kind")
      .$type<WorkflowRunDispatchKind>()
      .notNull()
      .default("mail"),
    senderAddress: text("sender_address"),
    rawMessage: bytea("raw_message").notNull(),
    stepGrants: jsonb("step_grants").notNull(),
    status: text("status")
      .$type<WorkflowRunDispatchStatus>()
      .notNull()
      .default("pending"),
    acknowledgedGeneration: integer("acknowledged_generation"),
    attemptCount: integer("attempt_count").notNull().default(0),
    nextAttemptAt: timestamp("next_attempt_at").defaultNow(),
    deliveryLeaseId: text("delivery_lease_id"),
    deliveryLeaseExpiresAt: timestamp("delivery_lease_expires_at"),
    failureCode: text("failure_code"),
    failureMessage: text("failure_message"),
    createdAt: timestamp("created_at").notNull().defaultNow(),
    updatedAt: timestamp("updated_at").notNull().defaultNow(),
    acknowledgedAt: timestamp("acknowledged_at"),
    settledAt: timestamp("settled_at"),
  },
  (t) => [
    uniqueIndex("workflow_run_dispatch_anchor_delivery_key_idx").on(
      t.anchorRunId,
      t.deliveryKey,
    ),
    index("workflow_run_dispatch_delivery_idx")
      .on(t.nextAttemptAt, t.createdAt)
      .where(sql`${t.status} = 'pending'`),
    index("workflow_run_dispatch_anchor_status_idx").on(
      t.anchorRunId,
      t.status,
    ),
    // Dispatch outcomes are projected by a sweep that runs every second, and
    // settled rows are kept, so it reaches deployments through this index.
    index("workflow_run_dispatch_unresolved_anchor_idx")
      .on(t.anchorRunId)
      .where(
        sql`${t.status} in ('pending', 'acknowledged') or (${t.status} = 'abandoned' and ${t.nextAttemptAt} is not null)`,
      ),
    // A receive finds the mail its commits consumed by Message-ID, under the
    // allocation lock, so the lookup must not read the deployment's backlog.
    // Not partial: the lookup is a prepared statement, and its generic plan
    // cannot prove a predicate on a parameter, so it would skip the index.
    index("workflow_run_dispatch_anchor_message_id_idx").on(
      t.anchorRunId,
      t.messageId,
    ),
    check(
      "workflow_run_dispatch_status_check",
      sql`${t.status} in ('pending', 'acknowledged', 'abandoned', 'settled', 'failed')`,
    ),
    check(
      "workflow_run_dispatch_kind_check",
      sql`${t.kind} in ('mail', 'signal')`,
    ),
    check(
      "workflow_run_dispatch_attempt_count_check",
      sql`${t.attemptCount} >= 0`,
    ),
    check(
      "workflow_run_dispatch_acknowledged_generation_check",
      sql`${t.acknowledgedGeneration} is null or ${t.acknowledgedGeneration} >= 0`,
    ),
    check(
      "workflow_run_dispatch_acknowledged_state_check",
      sql`${t.status} <> 'acknowledged' or ${t.acknowledgedGeneration} is not null`,
    ),
    check(
      "workflow_run_dispatch_pending_schedule_check",
      sql`${t.status} <> 'pending' or ${t.nextAttemptAt} is not null`,
    ),
    // A deliverable mail dispatch must carry the hub-verified sender that
    // its inbound frame is stamped with; signals have no sender. Abandoned
    // and terminal (settled/failed) mail rows are exempt because they are never
    // re-dispatched and so never reconstruct a frame -- this is what lets a
    // migration fail legacy in-flight mail in place rather than delete it.
    check(
      "workflow_run_dispatch_mail_sender_check",
      sql`${t.kind} <> 'mail' or ${t.status} in ('abandoned', 'settled', 'failed') or ${t.senderAddress} is not null`,
    ),
  ],
);
