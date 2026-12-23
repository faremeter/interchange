ALTER TABLE "sidecar" ADD COLUMN "scope" text;--> statement-breakpoint
ALTER TABLE "workflow_probe" ADD COLUMN "principal_id" text NOT NULL DEFAULT 'unrecorded';--> statement-breakpoint
ALTER TABLE "workflow_probe" ALTER COLUMN "principal_id" DROP DEFAULT;
