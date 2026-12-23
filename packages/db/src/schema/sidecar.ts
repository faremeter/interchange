import { sql } from "drizzle-orm";
import {
  check,
  index,
  integer,
  pgTable,
  text,
  timestamp,
} from "drizzle-orm/pg-core";

import { bytea } from "./column-types";
import { principal } from "./principals";
import { tenant } from "./tenants";

export const sidecar = pgTable(
  "sidecar",
  {
    id: text("id").primaryKey(),
    // Provisioned probe/allocation identities exist before their infrastructure
    // connects, so they do not have an endpoint until registration completes.
    url: text("url"),
    // SHA-256 digest of the sidecar's bearer token, presented on the
    // WebSocket handshake and matched against this column. Only the digest
    // is stored; the raw token is never persisted.
    tokenHashSha256: bytea("token_hash_sha256").notNull().unique(),
    // The provisioner binding that minted this identity, and the adapter
    // manifest the sidecar last reported loading, or until it does, the one
    // its ensure carried. Reuse matches them, including on a sidecar that
    // hosts nothing.
    provisionerId: text("provisioner_id").notNull(),
    provisionerApiVersion: integer("provisioner_api_version")
      .$type<2>()
      .notNull(),
    provisionerBindingFingerprint: text(
      "provisioner_binding_fingerprint",
    ).notNull(),
    adapterManifestDigest: text("adapter_manifest_digest").notNull(),
    // An opaque value from the provisioner, so it can tell from the Hub's
    // list alone whom an idle sidecar serves.
    scope: text("scope"),
    // Who controls the machine (see `SidecarCustodian`): neither for the
    // operator, the tenant alone for a tenant's sidecar, both for a
    // principal's. Fixed for the identity's life, because what the Hub
    // already sent it cannot be taken back. Deleting a principal custodian
    // deletes the sidecar, since clearing it would hand the sidecar to the
    // whole tenant.
    custodianTenantId: text("custodian_tenant_id").references(() => tenant.id, {
      onDelete: "restrict",
    }),
    custodianPrincipalId: text("custodian_principal_id").references(
      () => principal.id,
      { onDelete: "cascade" },
    ),
    // Set by the custodian at registration; placement hints select by them.
    labels: text("labels").array().notNull().default([]),
    // Who registered the sidecar. It takes work only while they are active
    // and still hold the grant that let them register it, so deactivating
    // them revokes it, as does deleting the registrar of a tenant's sidecar.
    registeredByPrincipalId: text("registered_by_principal_id").references(
      () => principal.id,
      { onDelete: "set null" },
    ),
    // Set once the Hub knows no sidecar runs with this identity, or once a
    // registered sidecar is unregistered. Migration 0110 also set it on every
    // sidecar then hosting nothing current, some of which may still have been
    // running.
    retiredAt: timestamp("retired_at", { withTimezone: true }),
    // Set while this sidecar's work gets no reconnect window, even after a
    // Hub restart: for good once its provisioner ends it, and while a
    // registered sidecar is revoked.
    reconnectWindowEndedAt: timestamp("reconnect_window_ended_at", {
      withTimezone: true,
    }),
    status: text("status", {
      enum: ["online", "offline", "error"],
    })
      .notNull()
      .default("online"),
    lastHeartbeat: timestamp("last_heartbeat", { withTimezone: true }),
    createdAt: timestamp("created_at", { withTimezone: true })
      .notNull()
      .defaultNow(),
    updatedAt: timestamp("updated_at", { withTimezone: true })
      .notNull()
      .defaultNow(),
  },
  // Retired rows pile up, so lookups of live sidecars must not scan them.
  (t) => [
    index("sidecar_live_binding_idx")
      .on(
        t.provisionerId,
        t.provisionerApiVersion,
        t.provisionerBindingFingerprint,
      )
      .where(sql`${t.retiredAt} is null`),
    // Placement and listing look up a tenant's registered sidecars.
    index("sidecar_live_custodian_tenant_idx")
      .on(t.custodianTenantId)
      .where(
        sql`${t.retiredAt} is null and ${t.custodianTenantId} is not null`,
      ),
    check(
      "sidecar_custodian_principal_has_tenant",
      sql`${t.custodianPrincipalId} is null or ${t.custodianTenantId} is not null`,
    ),
  ],
);
