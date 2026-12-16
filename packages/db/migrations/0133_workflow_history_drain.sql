ALTER TABLE "sidecar_allocation" ADD COLUMN "history_draining_generation" integer;--> statement-breakpoint
ALTER TABLE "sidecar_allocation" ADD COLUMN "history_draining_since" timestamp;--> statement-breakpoint
ALTER TABLE "sidecar_allocation" ADD COLUMN "history_closed_generation" integer;--> statement-breakpoint
ALTER TABLE "sidecar_allocation" ADD CONSTRAINT "sidecar_allocation_history_drain_check" CHECK (("sidecar_allocation"."history_draining_generation" is null) = ("sidecar_allocation"."history_draining_since" is null));