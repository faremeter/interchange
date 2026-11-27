// What a workflow closure asks of its source assets, apart from where a host
// keeps them: every host's asset delivery reads these, so they load no
// filesystem.

import type { ToolPackageManifest } from "@intx/types/tool-packages";

/**
 * The materialization format(s) each asset id is referenced with in `closure`.
 * An asset with any tarball entry needs a plain-file checkout; an asset with
 * any source entry needs a gitDir.
 */
export function assetReferenceFormats(
  closure: ToolPackageManifest,
): Map<string, { tarball: boolean; source: boolean }> {
  const byAsset = new Map<string, { tarball: boolean; source: boolean }>();
  for (const entry of closure.entries) {
    if (entry.source.kind !== "asset") continue;
    const existing = byAsset.get(entry.source.assetId) ?? {
      tarball: false,
      source: false,
    };
    if (entry.source.package.format === "tarball") existing.tarball = true;
    else existing.source = true;
    byAsset.set(entry.source.assetId, existing);
  }
  return byAsset;
}

/**
 * The single cap on the total inline (base64) source-asset payload a workflow
 * closure may deliver in one frame. Both the probe and the deploy pass this to
 * `materializeWorkflowAssets`; a git-sourced asset that grows past it is the
 * signal to move that path's asset delivery to a streamed transfer. One
 * constant so the two paths cannot drift.
 */
export const MAX_INLINE_ASSET_PAYLOAD_BYTES = 32 * 1024 * 1024;
