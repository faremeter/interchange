ALTER TABLE "workflow_probe" DROP CONSTRAINT "workflow_probe_sidecar_id_sidecar_id_fk";
--> statement-breakpoint
ALTER TABLE "sidecar" ADD COLUMN "custodian_tenant_id" text;--> statement-breakpoint
ALTER TABLE "sidecar" ADD COLUMN "custodian_principal_id" text;--> statement-breakpoint
ALTER TABLE "sidecar" ADD CONSTRAINT "sidecar_custodian_tenant_id_tenant_id_fk" FOREIGN KEY ("custodian_tenant_id") REFERENCES "public"."tenant"("id") ON DELETE restrict ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "sidecar" ADD CONSTRAINT "sidecar_custodian_principal_id_principal_id_fk" FOREIGN KEY ("custodian_principal_id") REFERENCES "public"."principal"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "workflow_probe" ADD CONSTRAINT "workflow_probe_sidecar_id_sidecar_id_fk" FOREIGN KEY ("sidecar_id") REFERENCES "public"."sidecar"("id") ON DELETE set null ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "sidecar" ADD CONSTRAINT "sidecar_custodian_principal_has_tenant" CHECK ("sidecar"."custodian_principal_id" is null or "sidecar"."custodian_tenant_id" is not null);