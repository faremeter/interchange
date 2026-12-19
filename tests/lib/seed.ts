// Fixture seeding helpers for the real-database resolution tests.
//
// These insert rows through the real drizzle client, so they honor the
// schema's NOT NULL / FK / unique / CHECK constraints — the things the
// old query-introspection mocks silently bypassed. Helpers fill
// required columns the resolvers never read with deterministic values
// derived from the row id, so a test only specifies the fields its
// assertions actually depend on.

import { and, eq, isNull } from "drizzle-orm";

import type { DB } from "@intx/db";
import {
  createPrincipalKeyStore,
  insertRunPrincipal,
  recordRunPrincipalKey,
} from "@intx/db";
import { deriveRunPrincipalId } from "@intx/hub-common";
import type { WorkflowRunCredentialRefs } from "@intx/db/schema";
import { signalName, TenantSlug, type GrantWalkSnapshot } from "@intx/types";
import { createNoopCredentialCipher } from "@intx/crypto";
import {
  approval,
  asset,
  credential,
  grant,
  model,
  modelOffering,
  modelProvider,
  oauthClient,
  principal,
  provider,
  runToken,
  sidecar,
  sidecarAllocation,
  signalCorrelation,
  tenant,
  wallet,
  workflowDefinition,
  workflowRun,
  workflowRunLaunchSpec,
} from "@intx/db/schema";

type Db = DB["db"];

export type SeedTenant = {
  id: string;
  parentId?: string | null;
};

/**
 * Derive a tenant slug from a tenant id.
 *
 * `tenant_slug_dns_label_check` constrains the slug to a single DNS label,
 * and a tenant id carries a `tnt_` prefix whose underscore is not a legal
 * label character, so every underscore becomes a hyphen. Substitution is
 * the whole of the derivation, so it refuses any id whose derived slug the
 * constraint would refuse: one that runs past 63 characters, one that
 * begins or ends with a hyphen (an id that begins or ends with an
 * underscore), or one that keeps a character outside letters, digits and
 * hyphens. Refusing here names the seed call that supplied the id;
 * returning the slug instead reports a constraint violation raised by an
 * insert, on a column the failing test's assertions never read.
 *
 * The gate is `TenantSlug`, the grammar the tenant create route admits, so
 * it cannot drift from the constraint. Callers also pass ids that are not
 * tenant ids, so nothing here assumes a `tnt_` prefix; only the derived
 * slug is checked.
 *
 * Two ids can still derive one slug — `tnt_a_b` and `tnt_a-b` both give
 * `tnt-a-b` — and that stays unchecked: `slug` is UNIQUE, so the collision
 * already surfaces as a unique violation naming the duplicated slug.
 */
export function tenantSlugFromId(id: string): string {
  const slug = id.replaceAll("_", "-");
  try {
    return TenantSlug.assert(slug);
  } catch (cause) {
    const reason = cause instanceof Error ? cause.message : String(cause);
    throw new Error(
      `tenantSlugFromId: id ${JSON.stringify(id)} derives the slug ` +
        `${JSON.stringify(slug)}, which is not a legal DNS label: ${reason}`,
      { cause },
    );
  }
}

/**
 * Insert a set of tenants honoring the immediate self-referential
 * `parent_id` FK: a row is inserted only once its parent already
 * exists, so callers can pass a tree in any order. `slug` is derived from
 * the id and `domain` from the slug, satisfying their NOT NULL + UNIQUE
 * constraints.
 *
 * The domain comes from the lowercased SLUG rather than from the id because
 * that is the chain the tenant create route builds. Deriving it from the id
 * instead put an underscore back into a domain whose slug had just had one
 * substituted out, giving fixtures a slug/domain pair no real tenant can
 * hold.
 */
export async function seedTenants(
  db: Db,
  tenants: SeedTenant[],
): Promise<void> {
  let remaining = [...tenants];
  const inserted = new Set<string>();
  while (remaining.length > 0) {
    const ready = remaining.filter(
      (t) =>
        t.parentId === undefined ||
        t.parentId === null ||
        inserted.has(t.parentId),
    );
    if (ready.length === 0) {
      throw new Error(
        `seedTenants: unresolvable parent references among ${remaining
          .map((t) => t.id)
          .join(", ")}`,
      );
    }
    for (const t of ready) {
      const slug = tenantSlugFromId(t.id);
      await db.insert(tenant).values({
        id: t.id,
        name: t.id,
        slug,
        domain: `${slug.toLowerCase()}.example.test`,
        parentId: t.parentId ?? null,
      });
      inserted.add(t.id);
    }
    remaining = remaining.filter((t) => !inserted.has(t.id));
  }
}

export type SeedAsset = {
  id: string;
  tenantId: string;
  kind: string;
  name: string;
  displayName?: string | null;
  creatorPrincipalId?: string | null;
};

export async function seedAsset(db: Db, a: SeedAsset): Promise<void> {
  await db.insert(asset).values({
    id: a.id,
    tenantId: a.tenantId,
    kind: a.kind,
    name: a.name,
    displayName: a.displayName ?? null,
    creatorPrincipalId: a.creatorPrincipalId ?? null,
  });
}

export type SeedPrincipal = {
  id: string;
  tenantId: string;
  kind?: "user" | "agent" | "workflow";
  refId?: string;
  status?: "active" | "suspended" | "invited" | "deactivated";
};

export async function seedPrincipal(db: Db, p: SeedPrincipal): Promise<void> {
  await db.insert(principal).values({
    id: p.id,
    tenantId: p.tenantId,
    kind: p.kind ?? "user",
    refId: p.refId ?? p.id,
    status: p.status ?? "active",
  });
}

/**
 * Mint the active `principal_key` a principal carries in production. INTR-164
 * mints a key in the same transaction a principal is created, so every real
 * principal has one; `seedPrincipal` inserts the row directly and bypasses that
 * path, so a fixture whose principal must SIGN (for example, the caller of a
 * hub-originated mail trigger) mints the key explicitly here. Seals the seed
 * with the noop cipher -- the same fallback `createApp` uses when no
 * `PRINCIPAL_KEY_ENCRYPTION_KEY` is configured -- so the app's key store reads
 * it back. Returns the hex-encoded public key so a test can verify signatures
 * against it. The principal row must already exist.
 */
export async function seedPrincipalKey(
  db: Db,
  principalId: string,
): Promise<string> {
  const keyStore = createPrincipalKeyStore({
    db,
    cipher: createNoopCredentialCipher(),
  });
  return keyStore.generate(principalId);
}

export type SeedProvider = {
  id: string;
  tenantId: string;
  name: string;
  plugin?: string;
  apiBaseUrl?: string;
};

export async function seedProvider(db: Db, p: SeedProvider): Promise<void> {
  await db.insert(provider).values({
    id: p.id,
    tenantId: p.tenantId,
    name: p.name,
    plugin: p.plugin ?? "test-plugin",
    apiBaseUrl: p.apiBaseUrl ?? null,
  });
}

export type SeedOAuthClient = {
  id: string;
  tenantId: string;
  providerId: string;
  name?: string;
  clientId?: string;
  clientSecret?: string;
};

export async function seedOAuthClient(
  db: Db,
  c: SeedOAuthClient,
): Promise<void> {
  await db.insert(oauthClient).values({
    id: c.id,
    tenantId: c.tenantId,
    providerId: c.providerId,
    name: c.name ?? c.id,
    clientId: c.clientId ?? `${c.id}-client`,
    clientSecret: c.clientSecret ?? `${c.id}-secret`,
  });
}

export type SeedCredential = {
  id: string;
  tenantId: string;
  providerId: string;
  name: string;
  type?: "api_key" | "oauth_token" | "certificate" | "other";
  secret?: string;
  refreshSecret?: string | null;
  status?: "active" | "expired" | "revoked" | "error";
  principalId?: string | null;
  scopes?: string[] | null;
  oauthClientId?: string | null;
};

export async function seedCredential(db: Db, c: SeedCredential): Promise<void> {
  await db.insert(credential).values({
    id: c.id,
    tenantId: c.tenantId,
    providerId: c.providerId,
    name: c.name,
    type: c.type ?? "api_key",
    secret: c.secret ?? `${c.id}-secret`,
    refreshSecret: c.refreshSecret ?? null,
    status: c.status ?? "active",
    principalId: c.principalId ?? null,
    scopes: c.scopes ?? null,
    oauthClientId: c.oauthClientId ?? null,
  });
}

export type SeedWallet = {
  id: string;
  tenantId: string;
  name?: string;
  backendType?: "crypto" | "fiat" | "credits";
  currency?: string;
};

export async function seedWallet(db: Db, w: SeedWallet): Promise<void> {
  await db.insert(wallet).values({
    id: w.id,
    tenantId: w.tenantId,
    name: w.name ?? w.id,
    backendType: w.backendType ?? "credits",
    currency: w.currency ?? "USD",
  });
}

export type SeedModel = {
  id: string;
  tenantId: string;
  canonicalName: string;
  displayName?: string | null;
  description?: string | null;
  disabled?: boolean;
};

export async function seedModel(db: Db, m: SeedModel): Promise<void> {
  await db.insert(model).values({
    id: m.id,
    tenantId: m.tenantId,
    canonicalName: m.canonicalName,
    displayName: m.displayName ?? null,
    description: m.description ?? null,
    disabled: m.disabled ?? false,
  });
}

export type SeedModelProvider = {
  id: string;
  tenantId: string;
  name: string;
  plugin?: "anthropic" | "openai" | "openai-compatible" | "google-genai";
  baseURL?: string;
  // The schema's XOR check requires exactly one of these; callers supply one.
  credentialId?: string | null;
  walletId?: string | null;
  disabled?: boolean;
};

export async function seedModelProvider(
  db: Db,
  p: SeedModelProvider,
): Promise<void> {
  await db.insert(modelProvider).values({
    id: p.id,
    tenantId: p.tenantId,
    name: p.name,
    plugin: p.plugin ?? "anthropic",
    baseURL: p.baseURL ?? "https://api.anthropic.com",
    credentialId: p.credentialId ?? null,
    walletId: p.walletId ?? null,
    disabled: p.disabled ?? false,
  });
}

export type SeedModelOffering = {
  id: string;
  tenantId: string;
  modelId: string;
  providerId: string;
  priority?: number;
  capabilities?: string[];
  deploymentTags?: string[];
  quirks?: Record<string, unknown>;
  disabled?: boolean;
};

export async function seedModelOffering(
  db: Db,
  o: SeedModelOffering,
): Promise<void> {
  await db.insert(modelOffering).values({
    id: o.id,
    tenantId: o.tenantId,
    modelId: o.modelId,
    providerId: o.providerId,
    priority: o.priority ?? 0,
    capabilities: o.capabilities ?? [],
    deploymentTags: o.deploymentTags ?? [],
    quirks: o.quirks ?? null,
    disabled: o.disabled ?? false,
  });
}

export type SeedWorkflowRun = {
  id: string;
  tenantId: string;
  anchorRunId?: string | null;
  definitionId?: string;
  principalId?: string | null;
  address?: string | null;
  // The key the deployment's sidecar minted, recorded as the active key of
  // the run principal.
  publicKey?: string | null;
  status?: "deployed" | "running" | "completed" | "failed" | "cancelled";
  credentialRefs?: WorkflowRunCredentialRefs | null;
  createdAt?: Date;
  endedAt?: Date | null;
};

// definition_id is NOT NULL on workflow_run. When a caller does not care which
// definition a seeded run anchors on, anchor it on a per-tenant throwaway
// definition created once, so the test need not seed one itself.
async function ensureSeedDefinition(db: Db, tenantId: string): Promise<string> {
  const id = `wfd_seed_${tenantId}`;
  await db
    .insert(workflowDefinition)
    .values({ id, tenantId, name: `seed-def-${tenantId}` })
    .onConflictDoNothing({ target: workflowDefinition.id });
  return id;
}

export async function seedWorkflowRun(
  db: Db,
  r: SeedWorkflowRun,
): Promise<void> {
  const definitionId =
    r.definitionId ?? (await ensureSeedDefinition(db, r.tenantId));
  await db.insert(workflowRun).values({
    id: r.id,
    tenantId: r.tenantId,
    // Only a deployment anchor holds a key, so a keyed run is its own anchor
    // unless the caller names one.
    anchorRunId: r.anchorRunId ?? (r.publicKey != null ? r.id : null),
    definitionId,
    principalId: r.principalId ?? null,
    address: r.address ?? null,
    status: r.status ?? "running",
    ...(r.credentialRefs !== undefined
      ? { credentialRefs: r.credentialRefs }
      : {}),
    ...(r.createdAt !== undefined ? { createdAt: r.createdAt } : {}),
    ...(r.endedAt !== undefined ? { endedAt: r.endedAt } : {}),
  });
  if (r.publicKey != null) {
    await seedRunPrincipalKey(
      db,
      r.tenantId,
      r.id,
      r.publicKey,
      r.createdAt,
      r.credentialRefs,
    );
  }
}

/**
 * Make `publicKey` the active key of the run's principal, as a deploy records
 * it, with `credentialRefs` when the run has none yet: empty ones unless
 * given, and none for null, as a deploy recorded before empty refs. The run
 * must be a deployment anchor. The run principal is the one a test already
 * seeded for the run, or the one deploy would have created.
 */
export async function seedRunPrincipalKey(
  db: Db,
  tenantId: string,
  runId: string,
  publicKey: string,
  createdAt: Date = new Date(),
  credentialRefs: WorkflowRunCredentialRefs | null = {
    credentialIds: [],
    bindings: [],
  },
): Promise<void> {
  await insertRunPrincipal(db, {
    id: await deriveRunPrincipalId(tenantId, runId),
    tenantId,
    runId,
    createdAt,
  });
  if (!(await recordRunPrincipalKey(db, tenantId, runId, publicKey))) {
    throw new Error(`Run ${runId} is not a deployment anchor`);
  }
  if (credentialRefs === null) return;
  await db
    .update(workflowRun)
    .set({ credentialRefs })
    .where(and(eq(workflowRun.id, runId), isNull(workflowRun.credentialRefs)));
}

export type SeedWorkflowRunLaunchSpec = {
  anchorRunId: string;
  sourceAuthorityPrincipalId: string;
  grantSnapshot: GrantWalkSnapshot | null;
  placementHint?: string;
  actingForPrincipalId?: string;
  tenantSidecarsOnly?: boolean;
};

// Freeze a grant-walk snapshot into a deployment's launch spec, the way a
// production deploy does. The mail-triggered materializer and the HTTP
// trigger route both read the run's grants from it. The anchor run row must
// already exist.
export async function seedWorkflowRunLaunchSpec(
  db: Db,
  s: SeedWorkflowRunLaunchSpec,
): Promise<void> {
  await db.insert(workflowRunLaunchSpec).values({
    anchorRunId: s.anchorRunId,
    sessionId: `ses_${s.anchorRunId}`,
    deploymentDomain: "seed.example",
    sourceAuthorityPrincipalId: s.sourceAuthorityPrincipalId,
    frozenApprovalBundle: {},
    grantSnapshot: s.grantSnapshot,
    sourceOfferingIds: [],
    defaultSourceOfferingId: "offering",
    placementHint: s.placementHint ?? null,
    actingForPrincipalId: s.actingForPrincipalId ?? null,
    tenantSidecarsOnly: s.tenantSidecarsOnly ?? false,
  });
}

export type SeedAllocation = {
  tenantId: string;
  anchorRunId: string;
  sidecarId: string;
  allocationId: string;
  generation: number;
};

/**
 * Give a deployment anchor a sidecar and an `allocated` sidecar allocation
 * whose ensure the sidecar accepted at `generation`, so hub paths that need a
 * provisioned deployment take it. The anchor run row must already exist.
 */
export async function seedAllocation(db: Db, a: SeedAllocation): Promise<void> {
  await db.insert(sidecar).values({
    id: a.sidecarId,
    tokenHashSha256: new Uint8Array(32),
    provisionerId: "test",
    provisionerApiVersion: 2,
    provisionerBindingFingerprint: "test:1",
    adapterManifestDigest: "1".repeat(64),
  });
  await db.insert(sidecarAllocation).values({
    id: a.allocationId,
    tenantId: a.tenantId,
    anchorRunId: a.anchorRunId,
    sidecarId: a.sidecarId,
    generation: a.generation,
    ensureAcceptedGeneration: a.generation,
    status: "allocated",
    provisionerId: "test",
    provisionerApiVersion: 2,
    provisionerBindingFingerprint: "test:1",
    adapterManifestDigest: "1".repeat(64),
    maxDisconnectedMs: 900_000,
  });
}

export type SeedGrant = {
  id: string;
  tenantId: string;
  resource: string;
  action: string;
  principalId?: string | null;
  roleId?: string | null;
  effect?: "allow" | "deny" | "ask";
  origin?: "system" | "role" | "creator" | "invoker";
  conditions?: Record<string, unknown> | null;
  expiresAt?: Date | null;
};

export async function seedGrant(db: Db, g: SeedGrant): Promise<void> {
  await db.insert(grant).values({
    id: g.id,
    tenantId: g.tenantId,
    resource: g.resource,
    action: g.action,
    principalId: g.principalId ?? null,
    roleId: g.roleId ?? null,
    effect: g.effect ?? "allow",
    origin: g.origin ?? "creator",
    conditions: g.conditions ?? null,
    expiresAt: g.expiresAt ?? null,
  });
}

/**
 * Insert a run token row for a principal. The hash and the sealed copy are
 * placeholders: a test that seeds one checks the row's lifecycle, not
 * authentication with it.
 */
export async function seedRunToken(
  db: Db,
  t: { id: string; principalId: string; consumer?: string },
): Promise<void> {
  await db.insert(runToken).values({
    id: t.id,
    principalId: t.principalId,
    consumer: t.consumer ?? "action:seeded",
    tokenHashSha256: new TextEncoder().encode(t.id.padEnd(32, "-")),
    sealedToken: "sealed",
  });
}

/**
 * Insert the correlation and pending approval rows a parked run registers,
 * as the register co-write leaves them. The run and its anchor must exist.
 */
export async function seedPendingApproval(
  db: Db,
  a: {
    correlationId: string;
    tenantId: string;
    anchorRunId: string;
    runId: string;
  },
): Promise<void> {
  const agentAddress = `${a.anchorRunId}@seed.example`;
  await db.insert(signalCorrelation).values({
    correlationId: a.correlationId,
    tenantId: a.tenantId,
    anchorRunId: a.anchorRunId,
    agentAddress,
    runId: a.runId,
    signalName: signalName(a.correlationId),
    kind: "approval",
  });
  await db.insert(approval).values({
    id: `apr_${a.correlationId}`,
    tenantId: a.tenantId,
    anchorRunId: a.anchorRunId,
    runId: a.runId,
    agentAddress,
    correlationId: a.correlationId,
    status: "pending",
    toolDefinition: {
      name: "charge_card",
      description: "Charge the customer's card",
      inputSchema: { type: "object" },
    },
    toolArguments: { amount: 100 },
  });
}
