import {
  type PreparedWorkflowDeployer,
  type SessionService,
  type WorkflowAllocationService,
} from "@intx/hub-sessions";
import type { CredentialCipher } from "@intx/types";
import type {
  HarnessConfig,
  InferenceSource,
} from "@intx/types/inference-config";
import { buildInertProjectionStepSources } from "@intx/workflow-deploy";
import type { TestDb } from "@intx/test-harness/db-harness";
import { formatRunAddress } from "@intx/types/agent-address";

import {
  deployProvisionedForTest,
  seedInferenceCredentials,
  type DeployFlowEnv,
} from "../hub-agent/lib/deploy-flow-env";

export type ProvisionedDeploymentObservation = {
  anchorRunId: string;
  agentAddress: string;
  projectionId: string;
};

export function createProvisionedDeploymentStandIn(opts: {
  db: TestDb["db"];
  env: DeployFlowEnv;
  sessionService: SessionService & PreparedWorkflowDeployer;
  inferenceSource: InferenceSource;
  credentialCipher: CredentialCipher;
  seedInferenceCredentials: boolean;
  onDeployed?: (deployment: ProvisionedDeploymentObservation) => void;
}): WorkflowAllocationService {
  return {
    async prepareProvisionedDeployment(args) {
      if (args.source.kind !== "asset") {
        throw new Error("route-deploy test requires an asset source");
      }
      const source = args.source;
      const agentAddress = formatRunAddress(
        args.anchorRunId,
        args.deploymentDomain,
      );
      const allocationTarget = await opts.env.hub.prepareAllocationIdentity(
        args.anchorRunId,
        agentAddress,
      );
      const approved =
        await opts.sessionService.installAndApproveWorkflowSource({
          tenantId: args.tenantId,
          source,
          entry: args.entry,
          ...(args.pin !== undefined ? { pin: args.pin } : {}),
          definitionAssetId: args.definitionAssetId,
          approvals: { kind: "approve-probed" },
          getProbeTarget: async () => allocationTarget,
          probeShareable: () => true,
          claimProbeCache: true,
        });
      if (!approved.approval.ok) {
        throw new Error(
          `route-deploy probe was not approved: ${approved.approval.reason}`,
        );
      }
      const config: HarnessConfig = {
        sessionId: args.sessionId,
        agentAddress,
        sources: [opts.inferenceSource],
        defaultSource: opts.inferenceSource.id,
      };
      const sources = buildInertProjectionStepSources({
        projection: approved.projection,
        config,
        operatorApprovals: approved.approval.approvedSurface,
      });
      if (opts.seedInferenceCredentials) {
        await seedInferenceCredentials(opts.db, args.tenantId, sources, config);
      }

      await deployProvisionedForTest(opts.env, {
        tenantId: args.tenantId,
        anchorRunId: args.anchorRunId,
        deploymentDomain: args.deploymentDomain,
        agentAddress,
        source,
        entry: args.entry,
        approved,
        config,
        allocationTarget,
        sourceAuthorityPrincipalId: args.sourceAuthorityPrincipalId,
        credentialCipher: opts.credentialCipher,
      });
      opts.onDeployed?.({
        anchorRunId: args.anchorRunId,
        agentAddress,
        projectionId: approved.projection.id,
      });
      return {
        anchorRunId: args.anchorRunId,
        deploymentAddress: agentAddress,
        allocationId: allocationTarget.allocationId,
        status: "pending",
      };
    },
    async deployReadyAllocation() {
      throw new Error("route-deploy test does not reconcile allocations");
    },
  };
}
