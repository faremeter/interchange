ALTER TABLE "sidecar" ADD COLUMN "labels" text[] DEFAULT '{}' NOT NULL;--> statement-breakpoint
ALTER TABLE "sidecar" ADD COLUMN "registered_by_principal_id" text;--> statement-breakpoint
ALTER TABLE "workflow_probe" ADD COLUMN "tenant_sidecars_only" boolean DEFAULT false NOT NULL;--> statement-breakpoint
ALTER TABLE "workflow_run_launch_spec" ADD COLUMN "acting_for_principal_id" text;--> statement-breakpoint
ALTER TABLE "workflow_run_launch_spec" ADD COLUMN "tenant_sidecars_only" boolean DEFAULT false NOT NULL;--> statement-breakpoint
ALTER TABLE "sidecar" ADD CONSTRAINT "sidecar_registered_by_principal_id_principal_id_fk" FOREIGN KEY ("registered_by_principal_id") REFERENCES "public"."principal"("id") ON DELETE set null ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "workflow_run_launch_spec" ADD CONSTRAINT "workflow_run_launch_spec_acting_for_principal_id_principal_id_fk" FOREIGN KEY ("acting_for_principal_id") REFERENCES "public"."principal"("id") ON DELETE restrict ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "sidecar_live_custodian_tenant_idx" ON "sidecar" USING btree ("custodian_tenant_id") WHERE "sidecar"."retired_at" is null and "sidecar"."custodian_tenant_id" is not null;