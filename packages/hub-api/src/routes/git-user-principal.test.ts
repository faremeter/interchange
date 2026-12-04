import { describe, expect, test } from "bun:test";

import { createInMemoryGrantStore, HUB_CONDITION_REGISTRY } from "@intx/authz";
import type { GrantRule } from "@intx/types/authz";

import {
  createRepoDirectoryReads,
  type RepoId,
  type RepoStore,
  type UserPrincipal,
} from "@intx/hub-sessions";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

import {
  makeRefSource,
  makeUploadPackStore,
  resolveAuthzVerdict,
} from "./git-user-principal";

const PRINCIPAL_ID = "prn_caller";
const TENANT_ID = "tnt_a";
const RESOURCE = "asset:a1";

function readGrant(
  effect: GrantRule["effect"],
  tool: string | null,
): GrantRule {
  return {
    id: `grant-${effect}-${tool ?? "any"}`,
    resource: RESOURCE,
    action: "read",
    effect,
    origin: "system",
    conditions: tool === null ? null : { tool },
    expiresAt: null,
    roleId: null,
    principalId: PRINCIPAL_ID,
  };
}

async function verdictFor(grants: GrantRule[], consumer: string | undefined) {
  const authz = await resolveAuthzVerdict({
    grantStore: createInMemoryGrantStore(grants),
    conditionRegistry: HUB_CONDITION_REGISTRY,
    principalId: PRINCIPAL_ID,
    tenantId: TENANT_ID,
    resource: RESOURCE,
    action: "createPack",
    consumer,
  });
  return authz.effect;
}

describe("resolveAuthzVerdict with a consumer", () => {
  const scopedDeny = [readGrant("allow", null), readGrant("deny", "action:a")];

  test("a deny scoped to the consumer overrides an unscoped allow", async () => {
    expect(await verdictFor(scopedDeny, "action:a")).toBe("deny");
  });

  test("a deny scoped to another consumer does not apply", async () => {
    expect(await verdictFor(scopedDeny, "action:b")).toBe("allow");
  });

  test("a deny scoped to a consumer does not apply without one", async () => {
    expect(await verdictFor(scopedDeny, undefined)).toBe("allow");
  });

  test("an unscoped deny applies to every consumer", async () => {
    const grants = [readGrant("allow", null), readGrant("deny", null)];
    expect(await verdictFor(grants, "action:a")).toBe("deny");
    expect(await verdictFor(grants, undefined)).toBe("deny");
  });
});

describe("git substrate adapters", () => {
  const repoId: RepoId = { kind: "skill", id: "ast_1" };
  const principal: UserPrincipal = {
    kind: "user",
    principalId: PRINCIPAL_ID,
    tenantId: TENANT_ID,
    authz: { effect: "allow", resource: RESOURCE, grantVerb: "read" },
    tokenClaims: {
      refPattern: "refs/heads/*",
      actions: ["resolveRef", "createPack"],
      expiresAt: Date.now() + 60_000,
    },
  };

  test("makeRefSource and makeUploadPackStore pass { durable: true } on ref reads", async () => {
    const listOpts: ({ durable?: boolean } | undefined)[] = [];
    const headOpts: ({ durable?: boolean } | undefined)[] = [];
    const directoryReads = createRepoDirectoryReads(createNodeStorageRuntime());
    const stub: Pick<
      RepoStore,
      "directoryReads" | "listRefs" | "resolveHead" | "getRepoDir"
    > = {
      directoryReads,
      listRefs: async (_p, _id, opts) => {
        listOpts.push(opts);
        return [];
      },
      resolveHead: async (_p, _id, opts) => {
        headOpts.push(opts);
        return null;
      },
      getRepoDir: () => "/tmp/repo",
    };
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- stub exercising only directoryReads, listRefs, resolveHead, getRepoDir
    const repoStore = stub as unknown as RepoStore;

    const refSource = makeRefSource(repoStore, principal);
    await refSource.listRefs(principal, repoId);
    await refSource.resolveHead(principal, repoId);

    const uploadPackStore = makeUploadPackStore(repoStore, principal);
    expect(uploadPackStore.directoryReads).toBe(directoryReads);
    await uploadPackStore.listRefs(principal, repoId);

    expect(listOpts).toEqual([{ durable: true }, { durable: true }]);
    expect(headOpts).toEqual([{ durable: true }]);
  });
});
