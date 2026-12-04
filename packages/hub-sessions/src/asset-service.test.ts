import { describe, test, expect, beforeEach } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import type { DB } from "@intx/db";
import { asset as assetTable } from "@intx/db/schema";
import { generateKeyPair } from "@intx/crypto";
import type { KeyPair } from "@intx/types/key-pair";
import type { StorageRuntime } from "@intx/storage-isogit";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";
import { createRootedStorageRuntime } from "@intx/storage-isogit/testing";
import git from "isomorphic-git";

import {
  AssetServiceError,
  createAssetService,
  type AssetService,
} from "./asset-service";
import { createRepoStore } from "./repo-store";
import type { AuthorizeFn, Principal, RepoStore } from "./repo-store";
import { skillKindHandler, skillAuthorize } from "./skill-kind";
import { workflowKindHandler, workflowAuthorize } from "./workflow-kind";

// ---------------------------------------------------------------------------
// DB stub
//
// Mirrors the mocking style used by hub-session-orchestrator.test.ts: a
// minimal in-memory store routed by drizzle table identity. Captures the
// rows passed to insert/values so the test can assert column-level shape,
// and raises a typed Postgres unique-violation error (SQLSTATE "23505") to
// exercise the AssetService's translation of duplicates into typed domain
// errors.
//
// Drizzle does not surface the driver error directly: it wraps the
// postgres-js error (which carries `code`) as the `cause` of a
// DrizzleQueryError, so the SQLSTATE sits on `.cause`, not on the
// top-level error. The violation fixtures mirror that wrapping so the
// stub reproduces the shape the service must walk to find the code.
//
// The where-clauses passed by drizzle's `eq` are opaque values; rather
// than inspect them, the stub exposes a `nextFindFirstAssetId` setter
// that the tests use to tell the stub which id the next query targets.
// ---------------------------------------------------------------------------

type AssetRow = {
  id: string;
  tenantId: string;
  kind: string;
  name: string;
  displayName: string | null;
  creatorPrincipalId: string | null;
  createdAt: Date;
  updatedAt: Date;
};

// A postgres-js-style driver error: carries the SQLSTATE on `code`.
class PostgresError extends Error {
  readonly code: string;
  constructor(code: string, message: string) {
    super(message);
    this.code = code;
  }
}

// A DrizzleQueryError-style wrapper: the SQLSTATE lives on `.cause`, not on
// the top-level error. This is the shape Drizzle actually throws, so the
// service must walk the cause chain to recover the code.
class UniqueViolation extends Error {
  constructor(constraint: string) {
    const driver = new PostgresError(
      "23505",
      `duplicate key value violates unique constraint "${constraint}"`,
    );
    super(`Failed query: insert`, { cause: driver });
  }
}

type DBStub = {
  db: DB["db"];
  assets: AssetRow[];
  nextFindFirstAssetId: (id: string) => void;
};

function makeDB(): DBStub {
  const assets: AssetRow[] = [];

  let lastFindFirstId: string | null = null;

  function insertReturning(table: unknown, row: AssetRow): Promise<unknown[]> {
    if (table === assetTable) {
      if (
        assets.some(
          (a) =>
            a.tenantId === row.tenantId &&
            a.kind === row.kind &&
            a.name === row.name,
        )
      ) {
        return Promise.reject(new UniqueViolation("asset_tenant_kind_name"));
      }
      assets.push(row);
      return Promise.resolve([row]);
    }
    throw new Error(`unexpected insert table`);
  }

  function findFirstAsset(): Promise<AssetRow | undefined> {
    if (lastFindFirstId === null) {
      return Promise.resolve(undefined);
    }
    const match = assets.find((a) => a.id === lastFindFirstId);
    lastFindFirstId = null;
    return Promise.resolve(match);
  }

  /* eslint-disable @typescript-eslint/no-unsafe-type-assertion --
   * drizzle PgDatabase type cannot be structurally satisfied in tests */
  const db = {
    insert(t: unknown) {
      return {
        values(row: AssetRow) {
          return {
            returning: () => insertReturning(t, row),
          };
        },
      };
    },
    query: {
      asset: {
        findFirst: (_args: { where: unknown }) => findFirstAsset(),
      },
    },
  } as unknown as DB["db"];
  /* eslint-enable @typescript-eslint/no-unsafe-type-assertion */

  return {
    db,
    assets,
    nextFindFirstAssetId: (id) => {
      lastFindFirstId = id;
    },
  };
}

// ---------------------------------------------------------------------------
// RepoStore fixture
//
// The skill kind handler runs against a real on-disk RepoStore so the
// validatePush -> path_violation translation is exercised end-to-end.
// ---------------------------------------------------------------------------

const tempDirs: string[] = [];

async function makeTempDir(prefix: string): Promise<string> {
  const d = await fs.promises.mkdtemp(path.join(os.tmpdir(), prefix));
  tempDirs.push(d);
  return d;
}

let signingKey: KeyPair;

async function createSkillRepoStore(
  runtime: StorageRuntime,
  dataDir: string,
): Promise<RepoStore> {
  if (signingKey === undefined) {
    signingKey = await generateKeyPair();
  }
  const authorize: AuthorizeFn = (principal, repoId, ref, action) => {
    if (repoId.kind === "workflow") {
      return workflowAuthorize(principal, repoId, ref, action);
    }
    return skillAuthorize(principal, repoId, ref, action);
  };
  return createRepoStore({
    runtime,
    dataDir,
    signingKey,
    handlers: { skill: skillKindHandler, workflow: workflowKindHandler },
    authorize,
  });
}

const HUB: Principal = { kind: "hub" };

const VALID_SKILL_TREE = {
  files: {
    "greet/SKILL.md":
      "---\nname: greet\ndescription: Say hello in a chosen language\n---\n\nbody\n",
  },
  message: "initial",
};

const INVALID_SKILL_TREE = {
  files: {
    // Reserved name "anthropic" is rejected by the kind handler's
    // arktype frontmatter schema; the substrate translates the
    // rejection into a "path_violation:"-prefixed Error message.
    "anthropic/SKILL.md":
      "---\nname: anthropic\ndescription: reserved-name skill\n---\n\nbody\n",
  },
  message: "initial",
};

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe("AssetService", () => {
  let dbFixture: DBStub;
  let repoStore: RepoStore;
  let service: AssetService;

  beforeEach(async () => {
    dbFixture = makeDB();
    repoStore = await createSkillRepoStore(
      createNodeStorageRuntime(),
      await makeTempDir("asset-svc-"),
    );
    service = createAssetService({ db: dbFixture.db, repoStore });
  });

  describe("createAsset", () => {
    test("inserts the asset row and initializes the skill repo", async () => {
      const asset = await service.createAsset({
        tenantId: "tnt_1",
        kind: "skill",
        name: "greet",
        displayName: "Greeting skill",
        creatorPrincipalId: "prn_1",
      });

      expect(asset.kind).toBe("skill");
      expect(asset.tenantId).toBe("tnt_1");
      expect(asset.name).toBe("greet");
      expect(asset.displayName).toBe("Greeting skill");
      expect(asset.creatorPrincipalId).toBe("prn_1");
      expect(asset.id).toMatch(/^ast_/);

      expect(dbFixture.assets).toHaveLength(1);
      const inserted = dbFixture.assets[0];
      if (inserted === undefined) throw new Error("unreachable");
      expect(inserted.id).toBe(asset.id);

      // initRepo creates the on-disk repo so subsequent writeTree calls
      // succeed without ENOENT. Writing a tree against the new repo is
      // the cheapest way to assert the repo exists; the substrate would
      // throw at the first git operation otherwise.
      const out = await repoStore.writeTree(
        HUB,
        { kind: "skill", id: asset.id },
        "refs/heads/main",
        VALID_SKILL_TREE,
      );
      expect(out.commitSha).toMatch(/^[0-9a-f]{40}$/);
    });

    test.each([["workflow-run"]] as const)("rejects kind %s", async (kind) => {
      const err = await service
        .createAsset({
          tenantId: "tnt_1",
          kind,
          name: "x",
        })
        .catch((e: unknown) => e);

      expect(err).toBeInstanceOf(AssetServiceError);
      if (!(err instanceof AssetServiceError)) throw new Error("unreachable");
      expect(err.reason).toBe("unsupported_kind");
      expect(dbFixture.assets).toHaveLength(0);
    });

    test("creates a workflow asset and inits its repo", async () => {
      const asset = await service.createAsset({
        tenantId: "tnt_1",
        kind: "workflow",
        name: "nightly-report",
      });
      expect(asset.kind).toBe("workflow");
      expect(asset.name).toBe("nightly-report");
      expect(dbFixture.assets).toHaveLength(1);

      // A workflow asset is a codebase: a package.json declaring an
      // interchange.workflow entry plus source files. The static
      // workflow.json envelope form is retired and rejected at the push
      // boundary, so push the codebase shape the workflow handler accepts.
      const out = await repoStore.writeTree(
        HUB,
        { kind: "workflow", id: asset.id },
        "refs/heads/main",
        {
          files: {
            "package.json": JSON.stringify({
              name: "@fixture/nightly-report",
              version: "1.0.0",
              interchange: { workflow: "./index.js" },
            }),
            "index.js": "export const workflow = {};",
          },
          message: "initial",
        },
      );
      expect(out.commitSha).toMatch(/^[0-9a-f]{40}$/);
    });

    test("accepts a valid lowercase-kebab name", async () => {
      const asset = await service.createAsset({
        tenantId: "tnt_1",
        kind: "skill",
        name: "my-skills",
      });
      expect(asset.name).toBe("my-skills");
      expect(dbFixture.assets).toHaveLength(1);
    });

    test.each([
      [".", "single dot"],
      ["..", "double dot"],
      ["my skill", "embedded space"],
      ["skills/greet", "embedded slash"],
    ])("rejects name %p (%s) as invalid_name", async (badName) => {
      const err = await service
        .createAsset({
          tenantId: "tnt_1",
          kind: "skill",
          name: badName,
        })
        .catch((e: unknown) => e);

      expect(err).toBeInstanceOf(AssetServiceError);
      if (!(err instanceof AssetServiceError)) throw new Error("unreachable");
      expect(err.reason).toBe("invalid_name");
      expect(dbFixture.assets).toHaveLength(0);
    });

    test("surfaces duplicate (tenantId, kind, name) as duplicate_asset", async () => {
      await service.createAsset({
        tenantId: "tnt_1",
        kind: "skill",
        name: "greet",
      });

      const err = await service
        .createAsset({
          tenantId: "tnt_1",
          kind: "skill",
          name: "greet",
        })
        .catch((e: unknown) => e);

      expect(err).toBeInstanceOf(AssetServiceError);
      if (!(err instanceof AssetServiceError)) throw new Error("unreachable");
      expect(err.reason).toBe("duplicate_asset");
      expect(dbFixture.assets).toHaveLength(1);
    });

    test("detects a unique violation whose SQLSTATE is nested under .cause", async () => {
      // Regression guard for the DrizzleQueryError wrapping: Drizzle
      // re-wraps the postgres-js driver error as its `.cause`, so the
      // SQLSTATE never appears on the top-level error. A check that only
      // inspected the top-level `code` would miss it and let the raw
      // error escape as a 500. Build a db whose insert rejects with a
      // multi-level wrapped error and assert the duplicate path still
      // fires.
      const wrapped = new Error("Failed query: insert into asset", {
        cause: new Error("driver layer", {
          cause: new PostgresError(
            "23505",
            'duplicate key value violates unique constraint "asset_tenant_kind_name"',
          ),
        }),
      });
      /* eslint-disable @typescript-eslint/no-unsafe-type-assertion --
       * drizzle PgDatabase type cannot be structurally satisfied in tests */
      const db = {
        insert(_t: unknown) {
          return {
            values(_row: unknown) {
              return {
                returning: () => Promise.reject(wrapped),
              };
            },
          };
        },
      } as unknown as DB["db"];
      /* eslint-enable @typescript-eslint/no-unsafe-type-assertion */

      const wrappedService = createAssetService({ db, repoStore });
      const err = await wrappedService
        .createAsset({
          tenantId: "tnt_1",
          kind: "skill",
          name: "greet",
        })
        .catch((e: unknown) => e);

      expect(err).toBeInstanceOf(AssetServiceError);
      if (!(err instanceof AssetServiceError)) throw new Error("unreachable");
      expect(err.reason).toBe("duplicate_asset");
    });
  });

  describe("populateAsset", () => {
    test("happy path writes the tree and returns commitSha", async () => {
      const asset = await service.createAsset({
        tenantId: "tnt_1",
        kind: "skill",
        name: "greet",
      });

      dbFixture.nextFindFirstAssetId(asset.id);
      const out = await service.populateAsset({
        assetId: asset.id,
        ref: "refs/heads/main",
        tree: VALID_SKILL_TREE,
        principal: HUB,
      });
      expect(out.commitSha).toMatch(/^[0-9a-f]{40}$/);
    });

    test("surfaces an unknown assetId as not_found", async () => {
      dbFixture.nextFindFirstAssetId("ast_missing");
      const err = await service
        .populateAsset({
          assetId: "ast_missing",
          ref: "refs/heads/main",
          tree: VALID_SKILL_TREE,
          principal: HUB,
        })
        .catch((e: unknown) => e);

      expect(err).toBeInstanceOf(AssetServiceError);
      if (!(err instanceof AssetServiceError)) throw new Error("unreachable");
      expect(err.reason).toBe("not_found");
    });

    test("translates path_violation: error from validatePush", async () => {
      const asset = await service.createAsset({
        tenantId: "tnt_1",
        kind: "skill",
        name: "greet",
      });

      dbFixture.nextFindFirstAssetId(asset.id);
      const err = await service
        .populateAsset({
          assetId: asset.id,
          ref: "refs/heads/main",
          tree: INVALID_SKILL_TREE,
          principal: HUB,
        })
        .catch((e: unknown) => e);

      expect(err).toBeInstanceOf(AssetServiceError);
      if (!(err instanceof AssetServiceError)) throw new Error("unreachable");
      expect(err.reason).toBe("path_violation");
      expect(err.message).toContain("path_violation:");
    });
  });

  describe("readAssetBlob / listAssetBlobs", () => {
    test("readAssetBlob returns the bytes of a blob at HEAD", async () => {
      const asset = await service.createAsset({
        tenantId: "tnt_1",
        kind: "skill",
        name: "greet",
      });

      dbFixture.nextFindFirstAssetId(asset.id);
      await service.populateAsset({
        assetId: asset.id,
        ref: "refs/heads/main",
        tree: VALID_SKILL_TREE,
        principal: HUB,
      });

      dbFixture.nextFindFirstAssetId(asset.id);
      const bytes = await service.readAssetBlob({
        assetId: asset.id,
        path: "greet/SKILL.md",
      });
      const text = new TextDecoder().decode(bytes);
      expect(text).toContain("name: greet");
    });

    test("reads blobs from a repo store on a runtime other than the host filesystem", async () => {
      const virtualDataDir = `/intx-asset-svc-${crypto.randomUUID()}`;
      const rooted = createAssetService({
        db: dbFixture.db,
        repoStore: await createSkillRepoStore(
          createRootedStorageRuntime(await makeTempDir("asset-svc-rooted-")),
          virtualDataDir,
        ),
      });
      const asset = await rooted.createAsset({
        tenantId: "tnt_1",
        kind: "skill",
        name: "greet",
      });
      dbFixture.nextFindFirstAssetId(asset.id);
      await rooted.populateAsset({
        assetId: asset.id,
        ref: "refs/heads/main",
        tree: VALID_SKILL_TREE,
        principal: HUB,
      });

      dbFixture.nextFindFirstAssetId(asset.id);
      const bytes = await rooted.readAssetBlob({
        assetId: asset.id,
        path: "greet/SKILL.md",
      });
      dbFixture.nextFindFirstAssetId(asset.id);
      const names = await rooted.listAssetBlobs({
        assetId: asset.id,
        dir: "greet",
      });

      expect(new TextDecoder().decode(bytes)).toContain("name: greet");
      expect(names).toEqual(["SKILL.md"]);
      expect(fs.existsSync(virtualDataDir)).toBe(false);
    });

    test("listAssetBlobs returns only blob entries (skips subtrees)", async () => {
      const asset = await service.createAsset({
        tenantId: "tnt_1",
        kind: "skill",
        name: "greet",
      });

      dbFixture.nextFindFirstAssetId(asset.id);
      await service.populateAsset({
        assetId: asset.id,
        ref: "refs/heads/main",
        tree: VALID_SKILL_TREE,
        principal: HUB,
      });

      dbFixture.nextFindFirstAssetId(asset.id);
      const names = await service.listAssetBlobs({
        assetId: asset.id,
        dir: "",
      });
      // The only root entry produced by VALID_SKILL_TREE is the
      // `greet/` subtree. listAssetBlobs filters to blob entries so
      // callers iterating the result can readBlob each name without a
      // per-entry type check; the subtree is excluded by design.
      expect(names).not.toContain("greet");
    });

    test("readAssetBlob throws not_found on a missing asset", async () => {
      dbFixture.nextFindFirstAssetId("ast_missing");
      const err = await service
        .readAssetBlob({ assetId: "ast_missing", path: "x" })
        .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(AssetServiceError);
      if (!(err instanceof AssetServiceError)) throw new Error("unreachable");
      expect(err.reason).toBe("not_found");
    });

    test("readAssetBlob throws not_found on a missing path", async () => {
      const asset = await service.createAsset({
        tenantId: "tnt_1",
        kind: "skill",
        name: "greet",
      });
      dbFixture.nextFindFirstAssetId(asset.id);
      await service.populateAsset({
        assetId: asset.id,
        ref: "refs/heads/main",
        tree: VALID_SKILL_TREE,
        principal: HUB,
      });

      dbFixture.nextFindFirstAssetId(asset.id);
      const err = await service
        .readAssetBlob({
          assetId: asset.id,
          path: "does-not-exist",
        })
        .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(AssetServiceError);
      if (!(err instanceof AssetServiceError)) throw new Error("unreachable");
      expect(err.reason).toBe("not_found");

      dbFixture.nextFindFirstAssetId(asset.id);
      const dirErr = await service
        .readAssetBlob({
          assetId: asset.id,
          path: "greet",
        })
        .catch((e: unknown) => e);
      expect(dirErr).toBeInstanceOf(AssetServiceError);
      if (!(dirErr instanceof AssetServiceError)) {
        throw new Error("unreachable");
      }
      expect(dirErr.reason).toBe("not_found");
    });

    test("readAssetBlob and listAssetBlobs read refs durably and propagate storage errors", async () => {
      const asset = await service.createAsset({
        tenantId: "tnt_1",
        kind: "skill",
        name: "greet",
      });
      dbFixture.nextFindFirstAssetId(asset.id);
      await service.populateAsset({
        assetId: asset.id,
        ref: "refs/heads/main",
        tree: VALID_SKILL_TREE,
        principal: HUB,
      });

      const resolveOpts: ({ durable?: boolean } | undefined)[] = [];
      const trackingStore: RepoStore = {
        ...repoStore,
        resolveRef: (principal, repoId, ref, opts) => {
          resolveOpts.push(opts);
          return repoStore.resolveRef(principal, repoId, ref, opts);
        },
      };
      const trackedService = createAssetService({
        db: dbFixture.db,
        repoStore: trackingStore,
      });

      dbFixture.nextFindFirstAssetId(asset.id);
      await trackedService.readAssetBlob({
        assetId: asset.id,
        path: "greet/SKILL.md",
      });
      dbFixture.nextFindFirstAssetId(asset.id);
      await trackedService.listAssetBlobs({
        assetId: asset.id,
        dir: "greet",
      });
      expect(resolveOpts).toEqual([{ durable: true }, { durable: true }]);

      // A storage read error during blob lookup must propagate rather than
      // turning into AssetServiceError("not_found"). Only the `greet` tree's
      // read fails: a failed commit read propagates on any lookup.
      const ioError = Object.assign(new Error("storage read failed"), {
        code: "EIO",
      });
      const gitFs = repoStore.directoryReads.gitFs;
      if (!("promises" in gitFs)) {
        throw new Error("expected a promise-based FsClient");
      }
      const repoId = { kind: "skill", id: asset.id } as const;
      const repoDir = repoStore.getRepoDir(repoId);
      const tip = await repoStore.resolveRef(HUB, repoId, "refs/heads/main");
      if (tip === null) throw new Error("asset ref missing");
      const { commit } = await git.readCommit({
        fs: gitFs,
        dir: repoDir,
        oid: tip,
      });
      const { tree } = await git.readTree({
        fs: gitFs,
        dir: repoDir,
        oid: commit.tree,
      });
      const greetOid = tree.find((entry) => entry.path === "greet")?.oid;
      if (greetOid === undefined) throw new Error("greet tree missing");
      const greetObject = `/objects/${greetOid.slice(0, 2)}/${greetOid.slice(2)}`;
      const origReadFile = gitFs.promises.readFile.bind(gitFs.promises);
      const failingReadStore: RepoStore = {
        ...repoStore,
        directoryReads: {
          ...repoStore.directoryReads,
          gitFs: {
            promises: {
              ...gitFs.promises,
              readFile: async (...args: Parameters<typeof origReadFile>) => {
                if (
                  typeof args[0] === "string" &&
                  args[0].endsWith(greetObject)
                ) {
                  throw ioError;
                }
                return origReadFile(...args);
              },
            },
          },
        },
      };
      const failingService = createAssetService({
        db: dbFixture.db,
        repoStore: failingReadStore,
      });
      dbFixture.nextFindFirstAssetId(asset.id);
      await expect(
        failingService.readAssetBlob({
          assetId: asset.id,
          path: "greet/SKILL.md",
        }),
      ).rejects.toBe(ioError);
    });

    test("listAssetBlobs throws not_found on a non-directory path", async () => {
      const asset = await service.createAsset({
        tenantId: "tnt_1",
        kind: "skill",
        name: "greet",
      });
      dbFixture.nextFindFirstAssetId(asset.id);
      await service.populateAsset({
        assetId: asset.id,
        ref: "refs/heads/main",
        tree: VALID_SKILL_TREE,
        principal: HUB,
      });

      dbFixture.nextFindFirstAssetId(asset.id);
      const err = await service
        .listAssetBlobs({
          assetId: asset.id,
          dir: "missing-dir",
        })
        .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(AssetServiceError);
      if (!(err instanceof AssetServiceError)) throw new Error("unreachable");
      expect(err.reason).toBe("not_found");
    });

    test("listAssetBlobs rejects malformed dir arguments at the boundary", async () => {
      const asset = await service.createAsset({
        tenantId: "tnt_1",
        kind: "skill",
        name: "greet",
      });
      dbFixture.nextFindFirstAssetId(asset.id);
      await service.populateAsset({
        assetId: asset.id,
        ref: "refs/heads/main",
        tree: VALID_SKILL_TREE,
        principal: HUB,
      });

      const malformedDirs = [
        "/",
        "/tarballs",
        "tarballs/",
        "a//b",
        "a/./b",
        "a/../b",
      ];
      for (const dir of malformedDirs) {
        const err = await service
          .listAssetBlobs({ assetId: asset.id, dir })
          .catch((e: unknown) => e);
        expect(err).toBeInstanceOf(AssetServiceError);
        if (!(err instanceof AssetServiceError)) {
          throw new Error("unreachable");
        }
        expect(err.reason).toBe("path_violation");
      }

      for (const blobPath of ["", ...malformedDirs]) {
        const err = await service
          .readAssetBlob({ assetId: asset.id, path: blobPath })
          .catch((e: unknown) => e);
        expect(err).toBeInstanceOf(AssetServiceError);
        if (!(err instanceof AssetServiceError)) {
          throw new Error("unreachable");
        }
        expect(err.reason).toBe("path_violation");
      }
    });
  });
});
