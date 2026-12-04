// In-process service for creating and populating skill-asset repos.
//
// Three responsibilities are layered here, mirroring the substrate's
// own layering (DB row, repo bookkeeping, content validation):
//
//   createAsset    inserts the asset row and initializes an empty
//                  skill-kind repo via RepoStore.initRepo.
//   populateAsset  drives RepoStore.writeTree, which runs the kind
//                  handler's validatePush before advancing the ref.
//                  Content rejections surface as AssetValidationError.
//
// The factory is closure-based to match createAgentRepoStore and
// createRepoStore. There is no class because there is no per-instance
// mutable state — every method is a pure function over the deps.

import { eq } from "drizzle-orm";
import git from "isomorphic-git";
import { type DB, pgErrorCode, PG_UNIQUE_VIOLATION } from "@intx/db";
import { asset as assetTable } from "@intx/db/schema";
import { generateId } from "@intx/hub-common";
import { getLogger } from "@intx/log";
import type { RepoKind } from "@intx/types/repo";

import type {
  InitRepoOpts,
  Principal,
  RepoStore,
  TreeContent,
} from "./repo-store";

const logger = getLogger(["hub-sessions", "asset-service"]);

export type Asset = {
  id: string;
  tenantId: string;
  kind: RepoKind;
  name: string;
  displayName: string | null;
  creatorPrincipalId: string | null;
  createdAt: Date;
  updatedAt: Date;
};

export type CreateAssetParams = {
  tenantId: string;
  /** Accepted kinds: "skill", "package-registry", "workflow". */
  kind: RepoKind;
  name: string;
  displayName?: string;
  creatorPrincipalId?: string;
  /** Forwarded verbatim to `repoStore.initRepo`. Lets the REST route
   * layer ship a per-asset `.gitignore` body (OS/editor cruft + build
   * artefacts + `keys/`) in the genesis tree without the service
   * encoding policy for any one consumer. When omitted, the substrate
   * default body applies. */
  initOpts?: InitRepoOpts;
};

export type PopulateAssetParams = {
  assetId: string;
  ref: string;
  tree: TreeContent;
  /** The principal authorized to write the kind. The substrate's
   * authorize gate uses this; the kind handler also relies on it
   * (e.g. skillAuthorize only permits `kind: "hub"` writes). */
  principal: Principal;
};

export interface AssetService {
  createAsset(params: CreateAssetParams): Promise<Asset>;
  populateAsset(params: PopulateAssetParams): Promise<{ commitSha: string }>;
  /**
   * In-process blob read. Resolves the asset's row, then reads the blob
   * at `path` from the commit pointed to by `ref` (defaults to
   * `refs/heads/main`). Throws `AssetServiceError("not_found", ...)`
   * when the asset, ref, or path do not exist.
   */
  readAssetBlob(params: ReadAssetBlobParams): Promise<Uint8Array>;
  /**
   * Enumerate the immediate child entry names at `dir` in the asset's
   * commit tree. `dir` is a repo-root-relative POSIX directory path
   * (no trailing slash, no leading slash); pass the empty string to
   * list the root. Throws `AssetServiceError("not_found", ...)` when
   * the asset or ref do not exist, or when `dir` is not a directory.
   */
  listAssetBlobs(params: ListAssetBlobsParams): Promise<string[]>;
}

export type ReadAssetBlobParams = {
  assetId: string;
  path: string;
  /** Defaults to `refs/heads/main`. */
  ref?: string;
};

export type ListAssetBlobsParams = {
  assetId: string;
  /** Empty string lists the tree root. */
  dir: string;
  /** Defaults to `refs/heads/main`. */
  ref?: string;
};

/**
 * Default ref the read API resolves against when callers do not
 * supply one. The smart-HTTP route and the REST tarball routes both
 * push to this ref so it carries the published-asset HEAD.
 */
export const DEFAULT_ASSET_REF = "refs/heads/main";

/** Discriminator for AssetServiceError variants. Lets callers branch
 * without instanceof gymnastics across the different error subclasses. */
export type AssetServiceErrorReason =
  | "unsupported_kind"
  | "duplicate_asset"
  | "duplicate_attachment"
  | "invalid_name"
  | "invalid_reference"
  | "not_found"
  | "path_violation";

// A skill is an asset kind, and its `SKILL.md` frontmatter is validated on push
// and indexed under the pushed ref, but nothing consumes that index and no
// session path mounts a skill asset into an agent workspace. A skill
// asset is therefore recorded and validated, not materialized and not
// executed. An asset name is a segment of the asset's Git URL, so names must be
// lowercase-kebab: lowercase letters, digits, hyphens, with no leading or
// trailing hyphen. The sole enforcement site is the createAsset check below,
// which rejects a bad name as `invalid_name`.
export const ASSET_NAME_PATTERN = /^[a-z0-9]+(?:-[a-z0-9]+)*$/;

export class AssetServiceError extends Error {
  readonly reason: AssetServiceErrorReason;

  constructor(
    reason: AssetServiceErrorReason,
    message: string,
    cause?: unknown,
  ) {
    super(message, cause === undefined ? undefined : { cause });
    this.name = "AssetServiceError";
    this.reason = reason;
  }
}

/**
 * Validate and split a relative asset path at the `readAssetBlob` and
 * `listAssetBlobs` boundaries before any tree walk begins. `listAssetBlobs`
 * accepts `""` for the tree root; anything else must be a relative path with
 * no leading slash, no trailing slash, no empty segment (`//`), and no `.`
 * or `..` segment.
 */
function parseAssetRelativePath(
  rawPath: string,
  opts: {
    label: "readAssetBlob" | "listAssetBlobs";
    field: "path" | "dir";
    allowEmpty: boolean;
  },
): string[] {
  const { label, field, allowEmpty } = opts;
  if (rawPath === "") {
    if (allowEmpty) return [];
    throw new AssetServiceError(
      "path_violation",
      `${label}: ${field} must be a non-empty relative path; got ${JSON.stringify(rawPath)}`,
    );
  }
  if (rawPath.startsWith("/")) {
    throw new AssetServiceError(
      "path_violation",
      `${label}: ${field} must be a relative path${allowEmpty ? ' or "" for root' : ""}; got ${JSON.stringify(rawPath)}`,
    );
  }
  if (rawPath.endsWith("/")) {
    throw new AssetServiceError(
      "path_violation",
      `${label}: ${field} must not end with a trailing slash; got ${JSON.stringify(rawPath)}`,
    );
  }
  const segments = rawPath.split("/");
  for (const segment of segments) {
    if (segment === "") {
      throw new AssetServiceError(
        "path_violation",
        `${label}: ${field} contains an empty segment ("//"): ${JSON.stringify(rawPath)}`,
      );
    }
    if (segment === "." || segment === "..") {
      throw new AssetServiceError(
        "path_violation",
        `${label}: ${field} contains a ${JSON.stringify(segment)} segment: ${JSON.stringify(rawPath)}`,
      );
    }
  }
  return segments;
}

function rowToAsset(row: typeof assetTable.$inferSelect): Asset {
  // The schema stores `kind` as plain text. RepoKind is an arktype
  // enum; narrow by exhaustive check so an out-of-band kind value
  // loudly fails rather than silently mistypes the returned shape.
  let narrowed: RepoKind;
  switch (row.kind) {
    case "skill":
      narrowed = "skill";
      break;
    case "package-registry":
      narrowed = "package-registry";
      break;
    case "workflow":
      narrowed = "workflow";
      break;
    default:
      throw new Error(
        `asset row ${row.id} has unknown kind ${JSON.stringify(row.kind)}`,
      );
  }
  return {
    id: row.id,
    tenantId: row.tenantId,
    kind: narrowed,
    name: row.name,
    displayName: row.displayName,
    creatorPrincipalId: row.creatorPrincipalId,
    createdAt: row.createdAt,
    updatedAt: row.updatedAt,
  };
}

export function createAssetService(deps: {
  // only the drizzle handle is needed, not the connection pool — symmetric
  // with createHubSessionLookups and its sibling services.
  db: DB["db"];
  repoStore: RepoStore;
}): AssetService {
  const { db, repoStore } = deps;

  async function createAsset(params: CreateAssetParams): Promise<Asset> {
    if (
      params.kind !== "skill" &&
      params.kind !== "package-registry" &&
      params.kind !== "workflow"
    ) {
      throw new AssetServiceError(
        "unsupported_kind",
        `createAsset rejects kind ${JSON.stringify(params.kind)}: the asset service handles "skill", "package-registry", and "workflow" assets; other repo kinds are managed by their respective subsystems`,
      );
    }

    if (!ASSET_NAME_PATTERN.test(params.name)) {
      throw new AssetServiceError(
        "invalid_name",
        `createAsset rejects name ${JSON.stringify(
          params.name,
        )}: must be lowercase-kebab (letters, digits, hyphens; no leading or trailing hyphen)`,
      );
    }

    const id = generateId("asset");
    const now = new Date();
    const insertRow = {
      id,
      tenantId: params.tenantId,
      kind: params.kind,
      name: params.name,
      displayName: params.displayName ?? null,
      creatorPrincipalId: params.creatorPrincipalId ?? null,
      createdAt: now,
      updatedAt: now,
    };

    // Init the repo before the row insert so a repo-init failure leaves
    // no orphan row in the database. initRepo is idempotent and the
    // generated id is locally unique, so a follow-up failure of the row
    // insert (duplicate, FK violation, etc.) leaves at worst an empty
    // unreferenced repo directory — harmless and reused on retry of a
    // logically identical asset. The asset-service db handle does not
    // expose transactions in the current narrowing, so this ordering is
    // the safest cross-cutting fix without widening the dep surface.
    //
    // Note: each failed insert with a fresh `id` does leave its own
    // orphan repo directory on disk. The directories carry no asset
    // row and no traffic, so they are inert; a periodic GC walker
    // that drops on-disk repos with no matching row is a follow-up.
    await repoStore.initRepo({ kind: params.kind, id }, params.initOpts);

    let inserted: typeof assetTable.$inferSelect;
    try {
      const rows = await db.insert(assetTable).values(insertRow).returning();
      const row = rows[0];
      if (row === undefined) {
        throw new Error("insert into asset returned no rows");
      }
      inserted = row;
    } catch (err) {
      if (pgErrorCode(err) === PG_UNIQUE_VIOLATION) {
        throw new AssetServiceError(
          "duplicate_asset",
          `asset (tenantId=${params.tenantId}, kind=${params.kind}, name=${params.name}) already exists`,
          err,
        );
      }
      throw err;
    }

    logger.debug`created asset ${id} (kind=${params.kind}, tenant=${params.tenantId}, name=${params.name})`;

    return rowToAsset(inserted);
  }

  async function populateAsset(
    params: PopulateAssetParams,
  ): Promise<{ commitSha: string }> {
    // The asset row carries `kind`. We must read it before writing so
    // the RepoId is shaped correctly; without it, callers could write
    // against the wrong kind handler.
    const row = await db.query.asset.findFirst({
      where: eq(assetTable.id, params.assetId),
    });
    if (row === undefined) {
      throw new AssetServiceError(
        "not_found",
        `populateAsset: asset ${params.assetId} not found`,
      );
    }
    const assetRow = rowToAsset(row);

    try {
      return await repoStore.writeTree(
        params.principal,
        { kind: assetRow.kind, id: assetRow.id },
        params.ref,
        params.tree,
      );
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      if (msg.startsWith("path_violation:")) {
        throw new AssetServiceError("path_violation", msg, err);
      }
      throw err;
    }
  }

  async function resolveAssetRowOrThrow(
    assetId: string,
    label: string,
  ): Promise<Asset> {
    const row = await db.query.asset.findFirst({
      where: eq(assetTable.id, assetId),
    });
    if (row === undefined) {
      throw new AssetServiceError(
        "not_found",
        `${label}: asset ${assetId} not found`,
      );
    }
    return rowToAsset(row);
  }

  async function resolveCommitTreeOid(
    asset: Asset,
    ref: string,
    label: string,
  ): Promise<{ dir: string; treeOid: string }> {
    const dir = repoStore.getRepoDir({ kind: asset.kind, id: asset.id });
    let commitSha: string;
    try {
      commitSha = await git.resolveRef({
        fs: repoStore.directoryReads.gitFs,
        dir,
        ref,
      });
    } catch (cause) {
      throw new AssetServiceError(
        "not_found",
        `${label}: asset ${asset.id} ref ${ref} not resolvable`,
        cause,
      );
    }
    const { commit } = await git.readCommit({
      fs: repoStore.directoryReads.gitFs,
      dir,
      oid: commitSha,
    });
    return { dir, treeOid: commit.tree };
  }

  // Walk trees by oid rather than passing `filepath` to `git.readBlob`:
  // isomorphic-git reports an absent path and a missing git object with the
  // same NotFoundError, and storage read errors must propagate instead of
  // mapping to `not_found`.
  async function lookupTreeEntry(
    dir: string,
    rootTreeOid: string,
    segments: readonly string[],
  ): Promise<{ type: "blob" | "tree" | "commit"; oid: string } | null> {
    let currentOid = rootTreeOid;
    for (let i = 0; i < segments.length; i++) {
      const { tree } = await git.readTree({
        fs: repoStore.directoryReads.gitFs,
        dir,
        oid: currentOid,
      });
      const entry = tree.find((e) => e.path === segments[i]);
      if (entry === undefined) return null;
      if (i === segments.length - 1) {
        return { type: entry.type, oid: entry.oid };
      }
      if (entry.type !== "tree") return null;
      currentOid = entry.oid;
    }
    return null;
  }

  async function readAssetBlob(
    params: ReadAssetBlobParams,
  ): Promise<Uint8Array> {
    const segments = parseAssetRelativePath(params.path, {
      label: "readAssetBlob",
      field: "path",
      allowEmpty: false,
    });
    const ref = params.ref ?? DEFAULT_ASSET_REF;
    const asset = await resolveAssetRowOrThrow(params.assetId, "readAssetBlob");
    const { dir, treeOid } = await resolveCommitTreeOid(
      asset,
      ref,
      "readAssetBlob",
    );
    const entry = await lookupTreeEntry(dir, treeOid, segments);
    if (entry === null || entry.type !== "blob") {
      throw new AssetServiceError(
        "not_found",
        `readAssetBlob: asset ${params.assetId} has no blob at ${JSON.stringify(params.path)} on ref ${ref}`,
      );
    }
    const { blob } = await git.readBlob({
      fs: repoStore.directoryReads.gitFs,
      dir,
      oid: entry.oid,
    });
    return blob;
  }

  async function listAssetBlobs(
    params: ListAssetBlobsParams,
  ): Promise<string[]> {
    const segments = parseAssetRelativePath(params.dir, {
      label: "listAssetBlobs",
      field: "dir",
      allowEmpty: true,
    });
    const ref = params.ref ?? DEFAULT_ASSET_REF;
    const asset = await resolveAssetRowOrThrow(
      params.assetId,
      "listAssetBlobs",
    );
    const { dir, treeOid } = await resolveCommitTreeOid(
      asset,
      ref,
      "listAssetBlobs",
    );
    let targetTreeOid = treeOid;
    if (segments.length > 0) {
      const entry = await lookupTreeEntry(dir, treeOid, segments);
      if (entry === null || entry.type !== "tree") {
        throw new AssetServiceError(
          "not_found",
          `listAssetBlobs: asset ${params.assetId} has no directory at ${JSON.stringify(params.dir)} on ref ${ref}`,
        );
      }
      targetTreeOid = entry.oid;
    }
    const { tree } = await git.readTree({
      fs: repoStore.directoryReads.gitFs,
      dir,
      oid: targetTreeOid,
    });
    return tree.filter((e) => e.type === "blob").map((e) => e.path);
  }

  return {
    createAsset,
    populateAsset,
    readAssetBlob,
    listAssetBlobs,
  };
}
