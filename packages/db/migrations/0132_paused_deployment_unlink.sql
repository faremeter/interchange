ALTER TABLE "sidecar_allocation" DROP CONSTRAINT "sidecar_allocation_status_check";--> statement-breakpoint
DROP INDEX "sidecar_allocation_dispatchable_anchor_idx";--> statement-breakpoint
ALTER TABLE "workflow_run" ADD COLUMN "standby_release_capacity" boolean DEFAULT false NOT NULL;--> statement-breakpoint
CREATE INDEX "sidecar_allocation_dispatchable_anchor_idx" ON "sidecar_allocation" USING btree ("anchor_run_id") WHERE "sidecar_allocation"."status" in ('pending', 'provisioning', 'allocated', 'replacing', 'unlinked');--> statement-breakpoint
ALTER TABLE "sidecar_allocation" ADD CONSTRAINT "sidecar_allocation_status_check" CHECK ("sidecar_allocation"."status" in ('pending', 'provisioning', 'allocated', 'replacing', 'unlinked', 'releasing', 'destroy_failed', 'released', 'failed'));