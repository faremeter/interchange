// RepoStore configured for workflow-run repositories only, so a sidecar or
// workflow child does not load the Hub's asset kind handlers (skill YAML,
// package-registry tarballs, workflow manifests).

import { createSSHSignature } from "@intx/crypto";
import type { StorageRuntime } from "@intx/storage-isogit";

import { createRepoStore, type LocalRepoStore } from "./repo-store/store";
import {
  workflowRunAuthorize,
  workflowRunKindHandler,
} from "./workflow-run-kind";

export function createWorkflowRunLocalRepoStore(config: {
  runtime: StorageRuntime;
  dataDir: string;
  signingKey: { privateKey: Uint8Array; publicKey: Uint8Array };
}): LocalRepoStore {
  const { runtime, dataDir, signingKey } = config;
  const signer = async (payload: string) =>
    createSSHSignature(payload, signingKey.privateKey, signingKey.publicKey);
  return createRepoStore({
    runtime,
    dataDir,
    signingKey,
    handlers: {
      "workflow-run": workflowRunKindHandler,
    },
    authorize: (principal, repoId, ref, action) => {
      if (repoId.kind !== "workflow-run") {
        return {
          allowed: false,
          reason: `workflow-run repo store does not serve kind ${repoId.kind}`,
        };
      }
      return workflowRunAuthorize(principal, repoId, ref, action);
    },
    signingCallback: () => signer,
  });
}
