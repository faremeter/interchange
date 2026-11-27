// @intx/hub-agent/node -- the Node sidecar's delivery of workflow source
// assets: packs checked out as plain files or indexed into gitdirs on its
// disk. The package root loads none of it.

export { applyAssetPack, type ApplyAssetPackArgs } from "./apply-asset-pack";
export {
  indexAssetPackIntoGitDir,
  materializeWorkflowAssets,
  sourceAssetGitDir,
} from "./source-asset-delivery";
