import {
  afterAll,
  beforeAll,
  beforeEach,
  describe,
  expect,
  test,
} from "bun:test";

import { eq } from "drizzle-orm";

import {
  auditSenderKeys,
  createPrincipalKeyStore,
  recordRunPrincipalKey,
  resolveSenderKey,
  resolveFrameSenderKey,
  retireRunPrincipalKey,
  senderCoordinates,
  type PrincipalKeyStore,
} from "@intx/db";
import {
  tenant as tenantTable,
  workflowDefinition,
  workflowRunLaunchSpec,
} from "@intx/db/schema";
import { createTestCredentialCipher } from "@intx/test-harness/crypto";
import {
  createTestDb,
  harnessDbEnvAvailable,
  type TestDb,
} from "@intx/test-harness/db-harness";
import {
  seedAsset,
  seedPrincipal,
  seedWorkflowRun,
  seedWorkflowRunLaunchSpec,
  tenantSlugFromId,
} from "@intx/test-harness/seed";

const cipher = createTestCredentialCipher();
const RUN_PUBLIC_KEY = "ab".repeat(32);

describe.skipIf(!harnessDbEnvAvailable())("resolveSenderKey (real DB)", () => {
  let h: TestDb;
  let store: PrincipalKeyStore;

  beforeAll(async () => {
    h = await createTestDb();
  });

  afterAll(async () => {
    await h.close();
  });

  beforeEach(async () => {
    await h.reset();
    store = createPrincipalKeyStore({ db: h.db, cipher });
  });

  async function seedTenant(id: string, domain: string): Promise<void> {
    await h.db.insert(tenantTable).values({
      id,
      name: id,
      slug: tenantSlugFromId(id),
      domain,
      parentId: null,
    });
  }

  test("resolves a run address to the key recorded on its deployment anchor", async () => {
    await seedTenant("tnt_run", "run.localhost");
    const address = "run_deadbeef@run.localhost";
    await seedWorkflowRun(h.db, {
      id: "run_deadbeef",
      tenantId: "tnt_run",
      address,
      publicKey: RUN_PUBLIC_KEY,
      status: "running",
    });

    expect(await resolveSenderKey(h.db, store, address)).toEqual({
      source: "run",
      publicKey: RUN_PUBLIC_KEY,
      // The seeded anchor holds a key but has not reconciled its principal, so
      // it resolves for the send path with a null principal.
      principalId: null,
      assetId: null,
      tenantId: "tnt_run",
    });
  });

  test("resolves a reconciled run sender to principal + asset + tenant coordinates", async () => {
    await seedTenant("tnt_coord", "coord.localhost");
    await seedPrincipal(h.db, {
      id: "prn_run_owner",
      tenantId: "tnt_coord",
      kind: "workflow",
      refId: "run_coord001",
      status: "active",
    });
    await seedAsset(h.db, {
      id: "ast_coord",
      tenantId: "tnt_coord",
      kind: "workflow",
      name: "ast_coord",
    });
    await h.db.insert(workflowDefinition).values({
      id: "wfd_coord",
      tenantId: "tnt_coord",
      name: "wfd_coord",
      assetId: "ast_coord",
    });
    const address = "run_coord001@coord.localhost";
    // A reconciled anchor: key recorded at ack, principal minted at first
    // trigger. This is the run sender the admission gate keys on.
    await seedWorkflowRun(h.db, {
      id: "run_coord001",
      tenantId: "tnt_coord",
      definitionId: "wfd_coord",
      principalId: "prn_run_owner",
      address,
      publicKey: RUN_PUBLIC_KEY,
      status: "running",
    });

    const resolution = await resolveSenderKey(h.db, store, address);
    expect(resolution).toEqual({
      source: "run",
      publicKey: RUN_PUBLIC_KEY,
      principalId: "prn_run_owner",
      assetId: "ast_coord",
      tenantId: "tnt_coord",
    });
    expect(resolution === null ? null : senderCoordinates(resolution)).toEqual([
      { coordType: "principal", id: "prn_run_owner" },
      { coordType: "asset", id: "ast_coord" },
      { coordType: "tenant", id: "tnt_coord" },
    ]);
  });

  test("a reconciled run whose definition has no asset yields no asset coordinate", async () => {
    await seedTenant("tnt_noasset", "noasset.localhost");
    await seedPrincipal(h.db, {
      id: "prn_run_noasset",
      tenantId: "tnt_noasset",
      kind: "workflow",
      refId: "run_noasset01",
      status: "active",
    });
    const address = "run_noasset01@noasset.localhost";
    // The default seed definition carries no asset.
    await seedWorkflowRun(h.db, {
      id: "run_noasset01",
      tenantId: "tnt_noasset",
      principalId: "prn_run_noasset",
      address,
      publicKey: RUN_PUBLIC_KEY,
      status: "running",
    });

    const resolution = await resolveSenderKey(h.db, store, address);
    expect(resolution).toMatchObject({ source: "run", assetId: null });
    expect(resolution === null ? null : senderCoordinates(resolution)).toEqual([
      { coordType: "principal", id: "prn_run_noasset" },
      { coordType: "tenant", id: "tnt_noasset" },
    ]);
  });

  test("a run on registered sidecars yields no asset coordinate", async () => {
    await seedTenant("tnt_reg", "reg.localhost");
    await seedPrincipal(h.db, {
      id: "prn_reg_deployer",
      tenantId: "tnt_reg",
      kind: "user",
    });
    await seedPrincipal(h.db, {
      id: "prn_run_reg",
      tenantId: "tnt_reg",
      kind: "workflow",
      refId: "run_reg001",
      status: "active",
    });
    await seedAsset(h.db, {
      id: "ast_reg",
      tenantId: "tnt_reg",
      kind: "workflow",
      name: "ast_reg",
    });
    await h.db.insert(workflowDefinition).values({
      id: "wfd_reg",
      tenantId: "tnt_reg",
      name: "wfd_reg",
      assetId: "ast_reg",
    });
    const address = "run_reg001@reg.localhost";
    await seedWorkflowRun(h.db, {
      id: "run_reg001",
      tenantId: "tnt_reg",
      definitionId: "wfd_reg",
      principalId: "prn_run_reg",
      address,
      publicKey: RUN_PUBLIC_KEY,
      status: "running",
    });
    await seedWorkflowRunLaunchSpec(h.db, {
      anchorRunId: "run_reg001",
      sourceAuthorityPrincipalId: "prn_reg_deployer",
      grantSnapshot: null,
    });
    const coordinates = async () => {
      const resolution = await resolveSenderKey(h.db, store, address);
      return resolution === null ? null : senderCoordinates(resolution);
    };

    expect(await coordinates()).toContainEqual({
      coordType: "asset",
      id: "ast_reg",
    });
    await h.db
      .update(workflowRunLaunchSpec)
      .set({ placementHint: "registered" })
      .where(eq(workflowRunLaunchSpec.anchorRunId, "run_reg001"));
    expect(await coordinates()).toEqual([
      { coordType: "principal", id: "prn_run_reg" },
      { coordType: "tenant", id: "tnt_reg" },
    ]);
  });

  test("a keyed run with no principal resolves its key but fails closed on coordinates", async () => {
    await seedTenant("tnt_ackwin", "ackwin.localhost");
    const address = "run_ackwin01@ackwin.localhost";
    // An anchor past deploy ack (key recorded) but before its first trigger
    // mints and reconciles its principal: it CAN sign, yet has no principal.
    await seedWorkflowRun(h.db, {
      id: "run_ackwin01",
      tenantId: "tnt_ackwin",
      address,
      publicKey: RUN_PUBLIC_KEY,
      status: "deployed",
    });

    const resolution = await resolveSenderKey(h.db, store, address);
    // The key still resolves, so the send path is unaffected.
    expect(resolution).toEqual({
      source: "run",
      publicKey: RUN_PUBLIC_KEY,
      principalId: null,
      assetId: null,
      tenantId: "tnt_ackwin",
    });
    // Admission fails closed: no principal means no coordinate set.
    expect(
      resolution === null ? null : senderCoordinates(resolution),
    ).toBeNull();
  });

  test("returns null for a run whose deploy has not been acked yet", async () => {
    await seedTenant("tnt_preack", "preack.localhost");
    const address = "run_preack01@preack.localhost";
    // A deployed-but-not-yet-acked anchor carries an address, and its run
    // principal holds no key; that is the expected pre-ack state, not an error.
    await seedWorkflowRun(h.db, {
      id: "run_preack01",
      tenantId: "tnt_preack",
      address,
      publicKey: null,
      status: "deployed",
    });

    expect(await resolveSenderKey(h.db, store, address)).toBeNull();
  });

  test("resolves a run to the key its replacement sidecar recorded, not the retired one", async () => {
    await seedTenant("tnt_rotate", "rotate.localhost");
    const address = "run_rotate01@rotate.localhost";
    await seedWorkflowRun(h.db, {
      id: "run_rotate01",
      tenantId: "tnt_rotate",
      address,
      publicKey: RUN_PUBLIC_KEY,
      status: "running",
    });

    // Replacing the sidecar retires the key the old sidecar held.
    await retireRunPrincipalKey(h.db, "tnt_rotate", "run_rotate01");
    expect(await resolveSenderKey(h.db, store, address)).toBeNull();

    const rotated = "cd".repeat(32);
    await recordRunPrincipalKey(h.db, "tnt_rotate", "run_rotate01", rotated);
    expect(await resolveSenderKey(h.db, store, address)).toMatchObject({
      source: "run",
      publicKey: rotated,
    });
  });

  test("returns null for an unknown run address", async () => {
    expect(
      await resolveSenderKey(h.db, store, "run_missing@nowhere.localhost"),
    ).toBeNull();
  });

  test("resolves a user address to the principal's hub key", async () => {
    await seedTenant("tnt_user", "user.localhost");
    await seedPrincipal(h.db, {
      id: "prn_user",
      tenantId: "tnt_user",
      kind: "user",
      refId: "usr_alice",
      status: "active",
    });
    const publicKey = await store.generate("prn_user");

    const resolution = await resolveSenderKey(
      h.db,
      store,
      "usr_alice@user.localhost",
    );
    expect(resolution).toEqual({
      source: "user",
      publicKey,
      principalId: "prn_user",
      tenantId: "tnt_user",
    });
    expect(resolution === null ? null : senderCoordinates(resolution)).toEqual([
      { coordType: "principal", id: "prn_user" },
      { coordType: "tenant", id: "tnt_user" },
    ]);
  });

  test("returns null for an address that matches no user principal", async () => {
    await seedTenant("tnt_nouser", "nouser.localhost");
    expect(
      await resolveSenderKey(h.db, store, "usr_ghost@nouser.localhost"),
    ).toBeNull();
  });

  test("returns null for a malformed address", async () => {
    expect(await resolveSenderKey(h.db, store, "no-at-sign")).toBeNull();
    expect(await resolveSenderKey(h.db, store, "@empty-local")).toBeNull();
    expect(await resolveSenderKey(h.db, store, "empty-domain@")).toBeNull();
  });

  test("matches the stored domain and refId case-insensitively", async () => {
    // The stored domain derives from an unnormalized slug (mixed case), while an
    // inbound From is lowercased when parsed. Resolution must still succeed.
    await seedTenant("tnt_case", "Acme.Localhost");
    await seedPrincipal(h.db, {
      id: "prn_case",
      tenantId: "tnt_case",
      kind: "user",
      refId: "USR_Case",
      status: "active",
    });
    const publicKey = await store.generate("prn_case");
    await seedWorkflowRun(h.db, {
      id: "run_caseabc0",
      tenantId: "tnt_case",
      address: "run_caseabc0@Acme.Localhost",
      publicKey: RUN_PUBLIC_KEY,
      status: "running",
    });

    expect(
      await resolveSenderKey(h.db, store, "usr_case@acme.localhost"),
    ).toEqual({
      source: "user",
      publicKey,
      principalId: "prn_case",
      tenantId: "tnt_case",
    });
    expect(
      await resolveSenderKey(h.db, store, "run_caseabc0@acme.localhost"),
    ).toEqual({
      source: "run",
      publicKey: RUN_PUBLIC_KEY,
      principalId: null,
      assetId: null,
      tenantId: "tnt_case",
    });
  });

  test("prefers the exact canonical refId when a case-variant refId collides", async () => {
    // A refId is a case-sensitively-unique betterAuth id that can carry
    // uppercase, so two principals in one tenant can hold case-variant refIds.
    // Seed the mixed-case variant first; the lowercased inbound address must
    // still resolve to the exact (canonical lowercase) principal's key.
    await seedTenant("tnt_case", "case.localhost");
    await seedPrincipal(h.db, {
      id: "prn_variant",
      tenantId: "tnt_case",
      kind: "user",
      refId: "USR_Alice",
      status: "active",
    });
    await store.generate("prn_variant");
    await seedPrincipal(h.db, {
      id: "prn_exact",
      tenantId: "tnt_case",
      kind: "user",
      refId: "usr_alice",
      status: "active",
    });
    const keyExact = await store.generate("prn_exact");

    expect(
      await resolveSenderKey(h.db, store, "usr_alice@case.localhost"),
    ).toEqual({
      source: "user",
      publicKey: keyExact,
      principalId: "prn_exact",
      tenantId: "tnt_case",
    });
  });

  test("prefers the exact refId even when the tenant's stored domain is mixed-case", async () => {
    // A legacy tenant whose stored domain was never lowercased (creation
    // lowercases new ones; existing rows are left as stored). The exact-refId
    // preference must still fire -- the domain is matched case-insensitively --
    // so a mixed-case stored domain does not force the ambiguous ci fallback.
    await seedTenant("tnt_legacy", "Acme.Localhost");
    await seedPrincipal(h.db, {
      id: "prn_legacy_variant",
      tenantId: "tnt_legacy",
      kind: "user",
      refId: "USR_Alice",
      status: "active",
    });
    await store.generate("prn_legacy_variant");
    await seedPrincipal(h.db, {
      id: "prn_legacy_exact",
      tenantId: "tnt_legacy",
      kind: "user",
      refId: "usr_alice",
      status: "active",
    });
    const keyExact = await store.generate("prn_legacy_exact");

    expect(
      await resolveSenderKey(h.db, store, "usr_alice@acme.localhost"),
    ).toEqual({
      source: "user",
      publicKey: keyExact,
      principalId: "prn_legacy_exact",
      tenantId: "tnt_legacy",
    });
  });

  test("throws when a user address is ambiguous with no canonical refId", async () => {
    // Two principals in one tenant with case-variant refIds, neither equal to
    // the lowercased inbound localPart, so no canonical row disambiguates them.
    // Rather than attribute the sender to an arbitrary principal, it fails loud.
    await seedTenant("tnt_amb", "amb.localhost");
    await seedPrincipal(h.db, {
      id: "prn_v1",
      tenantId: "tnt_amb",
      kind: "user",
      refId: "Usr_Alice",
      status: "active",
    });
    await store.generate("prn_v1");
    await seedPrincipal(h.db, {
      id: "prn_v2",
      tenantId: "tnt_amb",
      kind: "user",
      refId: "USR_ALICE",
      status: "active",
    });
    await store.generate("prn_v2");

    await expect(
      resolveSenderKey(h.db, store, "usr_alice@amb.localhost"),
    ).rejects.toThrow(/ambiguous/);
  });

  test("throws for a user principal with no active key", async () => {
    await seedTenant("tnt_keyless", "keyless.localhost");
    await seedPrincipal(h.db, {
      id: "prn_keyless",
      tenantId: "tnt_keyless",
      kind: "user",
      refId: "usr_keyless",
      status: "active",
    });
    // The principal exists but was never minted a key -- an INTR-164 invariant
    // break -- so resolution fails loudly rather than returning null.
    await expect(
      resolveSenderKey(h.db, store, "usr_keyless@keyless.localhost"),
    ).rejects.toThrow(/no active key/);
  });

  test("resolveFrameSenderKey returns the key, and degrades a fault to null", async () => {
    // A resolvable sender yields its hex key. A resolution FAULT -- here a
    // keyless principal, the INTR-164 break that makes resolveSenderKey throw --
    // degrades to null instead, so a resolution fault never blocks the send
    // path (the recipient then resolves the sender as unverifiable).
    await seedTenant("tnt_frame", "frame.localhost");
    await seedPrincipal(h.db, {
      id: "prn_frame_ok",
      tenantId: "tnt_frame",
      kind: "user",
      refId: "usr_ok",
      status: "active",
    });
    const publicKey = await store.generate("prn_frame_ok");
    expect(
      await resolveFrameSenderKey(h.db, store, "usr_ok@frame.localhost"),
    ).toBe(publicKey);

    await seedPrincipal(h.db, {
      id: "prn_frame_keyless",
      tenantId: "tnt_frame",
      kind: "user",
      refId: "usr_keyless2",
      status: "active",
    });
    await expect(
      resolveSenderKey(h.db, store, "usr_keyless2@frame.localhost"),
    ).rejects.toThrow(/no active key/);
    expect(
      await resolveFrameSenderKey(h.db, store, "usr_keyless2@frame.localhost"),
    ).toBeNull();
  });

  test("audit: reports no unresolved senders when every sender has a key", async () => {
    // Stand up a mixed population of senders that COULD sign -- two acked runs,
    // one deployed-but-not-yet-acked run (the legitimate address-set, key-null
    // row), and two active user principals across a lower- and a mixed-case
    // domain -- then sweep. The bin/ audit runs this same sweep against live
    // data; here it runs against seeds.
    await seedTenant("tnt_a", "a.localhost");
    await seedTenant("tnt_b", "B.Localhost");

    await seedPrincipal(h.db, {
      id: "prn_a1",
      tenantId: "tnt_a",
      kind: "user",
      refId: "usr_a1",
      status: "active",
    });
    await store.generate("prn_a1");
    await seedPrincipal(h.db, {
      id: "prn_b1",
      tenantId: "tnt_b",
      kind: "user",
      refId: "usr_b1",
      status: "active",
    });
    await store.generate("prn_b1");

    await seedWorkflowRun(h.db, {
      id: "run_a1",
      tenantId: "tnt_a",
      address: "run_a1@a.localhost",
      publicKey: RUN_PUBLIC_KEY,
      status: "running",
    });
    await seedWorkflowRun(h.db, {
      id: "run_a2",
      tenantId: "tnt_a",
      address: "run_a2@a.localhost",
      publicKey: "cd".repeat(32),
      status: "completed",
    });
    await seedWorkflowRun(h.db, {
      id: "run_a3",
      tenantId: "tnt_a",
      address: "run_a3@a.localhost",
      publicKey: null,
      status: "deployed",
    });

    const report = await auditSenderKeys(h.db, store);
    // The pre-ack run (run_a3) is excluded from the sweep, so two runs and two
    // users are checked and none is unresolvable.
    expect(report).toEqual({
      runsChecked: 2,
      usersChecked: 2,
      unresolved: [],
    });
  });

  test("audit: reports a signing sender that has no durable key", async () => {
    await seedTenant("tnt_hole", "hole.localhost");
    // A run past the pre-ack window whose key was never recorded: the exact
    // unresolvable-signed-sender hole the audit exists to find.
    await seedWorkflowRun(h.db, {
      id: "run_hole",
      tenantId: "tnt_hole",
      address: "run_hole@hole.localhost",
      publicKey: null,
      status: "running",
    });

    const report = await auditSenderKeys(h.db, store);
    expect(report.unresolved).toEqual([
      { address: "run_hole@hole.localhost", kind: "run" },
    ]);
  });

  test("audit: ignores a run that failed before its deploy was acked", async () => {
    await seedTenant("tnt_failed", "failed.localhost");
    // A deploy that fails before ack flips the anchor deployed -> failed while
    // the public key is still null and the address is kept. It never signed, so
    // the audit must NOT flag it -- the boundary is not merely "past deployed".
    await seedWorkflowRun(h.db, {
      id: "run_failedanchor",
      tenantId: "tnt_failed",
      address: "run_failedanchor@failed.localhost",
      publicKey: null,
      status: "failed",
    });

    const report = await auditSenderKeys(h.db, store);
    expect(report).toEqual({
      runsChecked: 0,
      usersChecked: 0,
      unresolved: [],
    });
  });
});
