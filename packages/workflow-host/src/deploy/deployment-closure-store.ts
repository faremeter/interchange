// Where a sidecar keeps each workflow deployment's code.

import type {
  SourceRefPin,
  WorkflowSourceAssetMount,
} from "@intx/types/sidecar";

/**
 * A sidecar's store of its deployments' code: the source assets a deploy
 * frame delivers, and the closure materialized from a deployment's pin, in
 * whatever storage the host chooses. The deploy router names a deployment by
 * its id and never sees that storage. `createNodeDeploymentClosureStore`
 * keeps both under the sidecar's data dir.
 */
export interface DeploymentClosureStore {
  /**
   * Keep `assets`, a deploy frame's inline source assets for `closure`, as
   * `deploymentId`'s, replacing the ones kept before. An empty list leaves
   * the deployment with none, as a registry-sourced pin needs.
   */
  storeAssets(
    deploymentId: string,
    args: {
      readonly assets: readonly WorkflowSourceAssetMount[];
      readonly closure: SourceRefPin["closure"];
    },
  ): Promise<void>;
  /**
   * Materialize `pin` from the assets kept for `deploymentId`, replacing the
   * closure materialized for it before, and return the reference the
   * workflow child's closure opener reads. The closure is the pin byte for
   * byte: its concrete versions, each entry checked against the pin's
   * integrity, with nothing re-resolved. A restore calls it with only the
   * pin, so it must not need the assets delivered again. The caller ensures
   * no child still reads the closure it replaces.
   */
  materialize(
    deploymentId: string,
    pin: SourceRefPin,
  ): Promise<{ readonly closureRef: string }>;
  /**
   * Remove `deploymentId`'s closure and its kept assets. A deployment with
   * neither is not an error.
   */
  remove(deploymentId: string): Promise<void>;
}
