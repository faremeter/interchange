import type { QueryClient } from "@tanstack/react-query";
import { queryOptions } from "@tanstack/react-query";
import {
  createBrowserTransport,
  deliverWorkflowSignal,
  deployWorkflow,
  isTerminalRunEvents,
  listWorkflowDeployments,
  listWorkflowRuns,
  readWorkflowRunEvents,
  triggerWorkflowRun,
  type DeliverSignalInput,
  type DeployWorkflowInput,
  type TriggerWorkflowRunInput,
} from "@intx/hub-client";
import type {
  ApprovalResponse,
  AssetResponse,
  AssetWithOriginResponse,
  CreateCredential,
  CreateGrant,
  CreateModel,
  CreateModelOffering,
  CreateModelProvider,
  CreateOffering,
  CreatePricingRow,
  CreateRole,
  CreateWallet,
  CredentialResponse,
  GrantResponse,
  InviteMember,
  ModelInfo,
  ModelOfferingResponse,
  ModelProviderResponse,
  ModelResponse,
  OfferingDetail,
  PricingRowResponse,
  PrincipalResponse,
  ProviderResponse,
  RoleResponse,
  TenantResponse,
  UpdateCredential,
  UpdateGrant,
  UpdateModel,
  UpdateModelOffering,
  UpdateModelProvider,
  UpdateOffering,
  UpdatePrincipal,
  UpdateRole,
  UpdateTenant,
  UpdateWallet,
  WalletResponse,
  WorkflowDefinitionResponse,
  WorkflowRunResponse,
} from "@intx/types";

import { api } from "@/lib/api";
import { infiniteListQuery } from "@/lib/queries/pagination";

const transport = createBrowserTransport();

// Fourth query-key segment marking the infinite (paginated) cache entry for a
// resource, kept distinct from the flat single-fetch query that shares the same
// prefix and still backs dropdowns/lookups. The shared prefix lets the existing
// prefix-based mutation invalidations refresh both entries. The value must stay
// a string that nothing else places in this slot: detail queries hold an entity
// ID (a UUID) here and filtered lists hold a descriptor object, so "infinite"
// can equal neither. A list later filtered by a bare string in this slot would
// have to avoid this value.
const INFINITE_LIST_KEY = "infinite";

export function tenantProvidersQuery(tenantId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "providers"],
    queryFn: async () => {
      const res = await api<{ data: (typeof ProviderResponse.infer)[] }>(
        "GET",
        `/api/tenants/${tenantId}/providers?inherited=true`,
      );
      return res.data;
    },
  });
}

export function tenantDetailQuery(tenantId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId],
    queryFn: () =>
      api<typeof TenantResponse.infer>("GET", `/api/tenants/${tenantId}`),
  });
}

export function tenantPrincipalsQuery(tenantId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "principals"],
    queryFn: async () => {
      const res = await api<{ data: (typeof PrincipalResponse.infer)[] }>(
        "GET",
        `/api/tenants/${tenantId}/principals`,
      );
      return res.data;
    },
  });
}

export function tenantPrincipalsInfiniteQuery(tenantId: string) {
  return infiniteListQuery<typeof PrincipalResponse.infer>(
    ["tenants", tenantId, "principals", INFINITE_LIST_KEY],
    `/api/tenants/${tenantId}/principals`,
  );
}

export function tenantRolesQuery(tenantId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "roles"],
    queryFn: async () => {
      const res = await api<{ data: (typeof RoleResponse.infer)[] }>(
        "GET",
        `/api/tenants/${tenantId}/roles`,
      );
      return res.data;
    },
  });
}

export function tenantRolesInfiniteQuery(tenantId: string) {
  return infiniteListQuery<typeof RoleResponse.infer>(
    ["tenants", tenantId, "roles", INFINITE_LIST_KEY],
    `/api/tenants/${tenantId}/roles`,
  );
}

export function tenantDefinitionsQuery(tenantId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "definitions"],
    queryFn: async () => {
      const res = await api<{
        data: (typeof WorkflowDefinitionResponse.infer)[];
      }>("GET", `/api/tenants/${tenantId}/workflows/definitions`);
      return res.data;
    },
  });
}

export function tenantApprovalsInfiniteQuery(tenantId: string) {
  return infiniteListQuery<typeof ApprovalResponse.infer>(
    ["tenants", tenantId, "approvals"],
    `/api/tenants/${tenantId}/approvals`,
  );
}

export function approvalDetailQuery(tenantId: string, approvalId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "approvals", approvalId],
    queryFn: () =>
      api<typeof ApprovalResponse.infer>(
        "GET",
        `/api/tenants/${tenantId}/approvals/${approvalId}`,
      ),
  });
}

export function tenantRunsQuery(tenantId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "runs", { status: "running" }],
    queryFn: async () => {
      const res = await api<{ data: (typeof WorkflowRunResponse.infer)[] }>(
        "GET",
        `/api/tenants/${tenantId}/workflows/runs?status=running`,
      );
      return res.data;
    },
  });
}

export function tenantRunsInfiniteQuery(tenantId: string) {
  return infiniteListQuery<typeof WorkflowRunResponse.infer>(
    ["tenants", tenantId, "runs", INFINITE_LIST_KEY],
    `/api/tenants/${tenantId}/workflows/runs?status=running`,
  );
}

export function runDetailQuery(tenantId: string, runId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "runs", runId],
    queryFn: () =>
      api<typeof WorkflowRunResponse.infer>(
        "GET",
        `/api/tenants/${tenantId}/workflows/runs/${runId}`,
      ),
    refetchInterval: 3000,
  });
}

export function tenantWorkflowsQuery(tenantId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "workflows"],
    queryFn: () =>
      api<(typeof AssetWithOriginResponse.infer)[]>(
        "GET",
        `/api/tenants/${tenantId}/assets?kind=workflow`,
      ),
  });
}

export function workflowDetailQuery(tenantId: string, assetId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "workflows", assetId],
    queryFn: () =>
      api<typeof AssetResponse.infer>(
        "GET",
        `/api/tenants/${tenantId}/assets/${assetId}`,
      ),
  });
}

export function workflowDeploymentsQuery(tenantId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "workflow-deployments"],
    queryFn: () => listWorkflowDeployments(transport, tenantId),
    refetchInterval: 3000,
  });
}

export function workflowRunsQuery(tenantId: string, runId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "workflow-deployments", runId, "runs"],
    queryFn: () => listWorkflowRuns(transport, tenantId, runId),
    refetchInterval: 3000,
  });
}

export function workflowRunEventsQuery(
  tenantId: string,
  anchorRunId: string,
  runId: string,
) {
  return queryOptions({
    queryKey: [
      "tenants",
      tenantId,
      "workflow-deployments",
      anchorRunId,
      "runs",
      runId,
      "events",
    ],
    queryFn: () =>
      readWorkflowRunEvents(transport, tenantId, anchorRunId, runId),
    refetchInterval: (query) => {
      const data = query.state.data;
      if (data && isTerminalRunEvents(data.events)) {
        return false;
      }
      return 2000;
    },
  });
}

export function offeringDetailQuery(tenantId: string, offeringId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "offerings", offeringId],
    queryFn: () =>
      api<typeof OfferingDetail.infer>(
        "GET",
        `/api/tenants/${tenantId}/offerings/${offeringId}`,
      ),
  });
}

export function roleDetailQuery(tenantId: string, roleId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "roles", roleId],
    queryFn: () =>
      api<typeof RoleResponse.infer>(
        "GET",
        `/api/tenants/${tenantId}/roles/${roleId}`,
      ),
  });
}

export function principalDetailQuery(tenantId: string, principalId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "principals", principalId],
    queryFn: () =>
      api<typeof PrincipalResponse.infer>(
        "GET",
        `/api/tenants/${tenantId}/principals/${principalId}`,
      ),
  });
}

export function grantDetailQuery(tenantId: string, grantId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "grants", grantId],
    queryFn: () =>
      api<typeof GrantResponse.infer>(
        "GET",
        `/api/tenants/${tenantId}/grants/${grantId}`,
      ),
  });
}

export function credentialDetailQuery(tenantId: string, credentialId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "credentials", credentialId],
    queryFn: () =>
      api<typeof CredentialResponse.infer>(
        "GET",
        `/api/tenants/${tenantId}/credentials/${credentialId}`,
      ),
  });
}

export function walletDetailQuery(tenantId: string, walletId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "wallets", walletId],
    queryFn: () =>
      api<typeof WalletResponse.infer>(
        "GET",
        `/api/tenants/${tenantId}/wallets/${walletId}`,
      ),
  });
}

export function tenantGrantsInfiniteQuery(tenantId: string) {
  return infiniteListQuery<typeof GrantResponse.infer>(
    ["tenants", tenantId, "grants"],
    `/api/tenants/${tenantId}/grants`,
  );
}

export function tenantCredentialsQuery(tenantId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "credentials"],
    queryFn: async () => {
      const res = await api<{ data: (typeof CredentialResponse.infer)[] }>(
        "GET",
        `/api/tenants/${tenantId}/credentials`,
      );
      return res.data;
    },
  });
}

export function tenantCredentialsInfiniteQuery(tenantId: string) {
  return infiniteListQuery<typeof CredentialResponse.infer>(
    ["tenants", tenantId, "credentials", INFINITE_LIST_KEY],
    `/api/tenants/${tenantId}/credentials`,
  );
}

export function tenantWalletsInfiniteQuery(tenantId: string) {
  return infiniteListQuery<typeof WalletResponse.infer>(
    ["tenants", tenantId, "wallets"],
    `/api/tenants/${tenantId}/wallets`,
  );
}

export function tenantOfferingsInfiniteQuery(tenantId: string) {
  return infiniteListQuery<typeof OfferingDetail.infer>(
    ["tenants", tenantId, "offerings"],
    `/api/tenants/${tenantId}/offerings`,
  );
}

// ---------------------------------------------------------------------------
// Mutations
// ---------------------------------------------------------------------------

function invalidate(qc: QueryClient, tenantId: string, segment: string) {
  return qc.invalidateQueries({ queryKey: ["tenants", tenantId, segment] });
}

// Tenant

export function updateTenantMutation(tenantId: string, qc: QueryClient) {
  return {
    mutationFn: (body: typeof UpdateTenant.infer) =>
      api<typeof TenantResponse.infer>(
        "PATCH",
        `/api/tenants/${tenantId}`,
        body,
      ),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ["tenants", tenantId] });
      void qc.invalidateQueries({ queryKey: ["me", "principals"] });
    },
  };
}

// Roles

export function createRoleMutation(tenantId: string, qc: QueryClient) {
  return {
    mutationFn: (body: typeof CreateRole.infer) =>
      api<typeof RoleResponse.infer>(
        "POST",
        `/api/tenants/${tenantId}/roles`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "roles"),
  };
}

export function updateRoleMutation(
  tenantId: string,
  roleId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: (body: typeof UpdateRole.infer) =>
      api<typeof RoleResponse.infer>(
        "PATCH",
        `/api/tenants/${tenantId}/roles/${roleId}`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "roles"),
  };
}

export function deleteRoleMutation(
  tenantId: string,
  roleId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: () =>
      api<undefined>("DELETE", `/api/tenants/${tenantId}/roles/${roleId}`),
    onSuccess: () => invalidate(qc, tenantId, "roles"),
  };
}

// Role assignment

export function assignRoleMutation(
  tenantId: string,
  principalId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: (roleId: string) =>
      api<undefined>(
        "POST",
        `/api/tenants/${tenantId}/principals/${principalId}/roles/${roleId}`,
      ),
    onSuccess: () => invalidate(qc, tenantId, "principals"),
  };
}

export function removeRoleMutation(
  tenantId: string,
  principalId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: (roleId: string) =>
      api<undefined>(
        "DELETE",
        `/api/tenants/${tenantId}/principals/${principalId}/roles/${roleId}`,
      ),
    onSuccess: () => invalidate(qc, tenantId, "principals"),
  };
}

// Principals

export function inviteMemberMutation(tenantId: string, qc: QueryClient) {
  return {
    mutationFn: (body: typeof InviteMember.infer) =>
      api<typeof PrincipalResponse.infer>(
        "POST",
        `/api/tenants/${tenantId}/members/invite`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "principals"),
  };
}

export function updatePrincipalMutation(
  tenantId: string,
  principalId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: (body: typeof UpdatePrincipal.infer) =>
      api<typeof PrincipalResponse.infer>(
        "PATCH",
        `/api/tenants/${tenantId}/principals/${principalId}`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "principals"),
  };
}

export function deletePrincipalMutation(
  tenantId: string,
  principalId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: () =>
      api<undefined>(
        "DELETE",
        `/api/tenants/${tenantId}/principals/${principalId}`,
      ),
    onSuccess: () => invalidate(qc, tenantId, "principals"),
  };
}

// Workflows

export function deployWorkflowMutation(tenantId: string, qc: QueryClient) {
  return {
    mutationFn: (input: DeployWorkflowInput) =>
      deployWorkflow(transport, tenantId, input),
    onSuccess: () => invalidate(qc, tenantId, "workflow-deployments"),
  };
}

export function triggerWorkflowRunMutation(
  tenantId: string,
  runId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: (input: TriggerWorkflowRunInput) =>
      triggerWorkflowRun(transport, tenantId, runId, input),
    onSuccess: () =>
      qc.invalidateQueries({
        queryKey: ["tenants", tenantId, "workflow-deployments", runId, "runs"],
      }),
  };
}

export function deliverWorkflowSignalMutation(
  tenantId: string,
  runId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: (input: DeliverSignalInput) =>
      deliverWorkflowSignal(transport, tenantId, runId, input),
    onSuccess: () => invalidate(qc, tenantId, "workflow-deployments"),
  };
}

// Grants

export function createGrantMutation(tenantId: string, qc: QueryClient) {
  return {
    mutationFn: (body: typeof CreateGrant.infer) =>
      api<typeof GrantResponse.infer>(
        "POST",
        `/api/tenants/${tenantId}/grants`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "grants"),
  };
}

export function updateGrantMutation(
  tenantId: string,
  grantId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: (body: typeof UpdateGrant.infer) =>
      api<typeof GrantResponse.infer>(
        "PATCH",
        `/api/tenants/${tenantId}/grants/${grantId}`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "grants"),
  };
}

export function deleteGrantMutation(
  tenantId: string,
  grantId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: () =>
      api<undefined>("DELETE", `/api/tenants/${tenantId}/grants/${grantId}`),
    onSuccess: () => invalidate(qc, tenantId, "grants"),
  };
}

// Credentials

export function createCredentialMutation(tenantId: string, qc: QueryClient) {
  return {
    mutationFn: (body: typeof CreateCredential.infer) =>
      api<typeof CredentialResponse.infer>(
        "POST",
        `/api/tenants/${tenantId}/credentials`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "credentials"),
  };
}

export function updateCredentialMutation(
  tenantId: string,
  credentialId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: (body: typeof UpdateCredential.infer) =>
      api<typeof CredentialResponse.infer>(
        "PATCH",
        `/api/tenants/${tenantId}/credentials/${credentialId}`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "credentials"),
  };
}

export function deleteCredentialMutation(
  tenantId: string,
  credentialId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: () =>
      api<undefined>(
        "DELETE",
        `/api/tenants/${tenantId}/credentials/${credentialId}`,
      ),
    onSuccess: () => invalidate(qc, tenantId, "credentials"),
  };
}

// Wallets

export function createWalletMutation(tenantId: string, qc: QueryClient) {
  return {
    mutationFn: (body: typeof CreateWallet.infer) =>
      api<typeof WalletResponse.infer>(
        "POST",
        `/api/tenants/${tenantId}/wallets`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "wallets"),
  };
}

export function updateWalletMutation(
  tenantId: string,
  walletId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: (body: typeof UpdateWallet.infer) =>
      api<typeof WalletResponse.infer>(
        "PATCH",
        `/api/tenants/${tenantId}/wallets/${walletId}`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "wallets"),
  };
}

export function deleteWalletMutation(
  tenantId: string,
  walletId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: () =>
      api<undefined>("DELETE", `/api/tenants/${tenantId}/wallets/${walletId}`),
    onSuccess: () => invalidate(qc, tenantId, "wallets"),
  };
}

// Offerings

export function createOfferingMutation(tenantId: string, qc: QueryClient) {
  return {
    mutationFn: (body: typeof CreateOffering.infer) =>
      api<typeof OfferingDetail.infer>(
        "POST",
        `/api/tenants/${tenantId}/offerings`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "offerings"),
  };
}

export function updateOfferingMutation(
  tenantId: string,
  offeringId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: (body: typeof UpdateOffering.infer) =>
      api<typeof OfferingDetail.infer>(
        "PATCH",
        `/api/tenants/${tenantId}/offerings/${offeringId}`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "offerings"),
  };
}

export function deleteOfferingMutation(
  tenantId: string,
  offeringId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: () =>
      api<undefined>(
        "DELETE",
        `/api/tenants/${tenantId}/offerings/${offeringId}`,
      ),
    onSuccess: () => invalidate(qc, tenantId, "offerings"),
  };
}

// ---------------------------------------------------------------------------
// Model catalog
// ---------------------------------------------------------------------------

export function tenantResolvedModelsQuery(tenantId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "resolved-models"],
    queryFn: () => api<ModelInfo[]>("GET", `/api/tenants/${tenantId}/models`),
  });
}

export function tenantCatalogModelsQuery(tenantId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "catalog-models"],
    queryFn: async () => {
      const res = await api<{ data: (typeof ModelResponse.infer)[] }>(
        "GET",
        `/api/tenants/${tenantId}/catalog/models`,
      );
      return res.data;
    },
  });
}

export function tenantCatalogModelsInfiniteQuery(tenantId: string) {
  return infiniteListQuery<typeof ModelResponse.infer>(
    ["tenants", tenantId, "catalog-models", INFINITE_LIST_KEY],
    `/api/tenants/${tenantId}/catalog/models`,
  );
}

export function catalogModelDetailQuery(tenantId: string, modelId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "catalog-models", modelId],
    queryFn: () =>
      api<typeof ModelResponse.infer>(
        "GET",
        `/api/tenants/${tenantId}/catalog/models/${modelId}`,
      ),
  });
}

export function tenantModelProvidersQuery(tenantId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "model-providers"],
    queryFn: async () => {
      const res = await api<{ data: (typeof ModelProviderResponse.infer)[] }>(
        "GET",
        `/api/tenants/${tenantId}/catalog/providers`,
      );
      return res.data;
    },
  });
}

export function tenantModelProvidersInfiniteQuery(tenantId: string) {
  return infiniteListQuery<typeof ModelProviderResponse.infer>(
    ["tenants", tenantId, "model-providers", INFINITE_LIST_KEY],
    `/api/tenants/${tenantId}/catalog/providers`,
  );
}

export function modelProviderDetailQuery(tenantId: string, providerId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "model-providers", providerId],
    queryFn: () =>
      api<typeof ModelProviderResponse.infer>(
        "GET",
        `/api/tenants/${tenantId}/catalog/providers/${providerId}`,
      ),
  });
}

export function tenantModelOfferingsInfiniteQuery(tenantId: string) {
  return infiniteListQuery<typeof ModelOfferingResponse.infer>(
    ["tenants", tenantId, "model-offerings"],
    `/api/tenants/${tenantId}/catalog/offerings`,
  );
}

export function modelOfferingDetailQuery(tenantId: string, offeringId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "model-offerings", offeringId],
    queryFn: () =>
      api<typeof ModelOfferingResponse.infer>(
        "GET",
        `/api/tenants/${tenantId}/catalog/offerings/${offeringId}`,
      ),
  });
}

export function offeringPricingQuery(tenantId: string, offeringId: string) {
  return queryOptions({
    queryKey: ["tenants", tenantId, "model-offerings", offeringId, "pricing"],
    queryFn: () =>
      api<(typeof PricingRowResponse.infer)[]>(
        "GET",
        `/api/tenants/${tenantId}/catalog/offerings/${offeringId}/pricing`,
      ),
  });
}

export function createCatalogModelMutation(tenantId: string, qc: QueryClient) {
  return {
    mutationFn: (body: typeof CreateModel.infer) =>
      api<typeof ModelResponse.infer>(
        "POST",
        `/api/tenants/${tenantId}/catalog/models`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "catalog-models"),
  };
}

export function updateCatalogModelMutation(
  tenantId: string,
  modelId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: (body: typeof UpdateModel.infer) =>
      api<typeof ModelResponse.infer>(
        "PATCH",
        `/api/tenants/${tenantId}/catalog/models/${modelId}`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "catalog-models"),
  };
}

export function deleteCatalogModelMutation(
  tenantId: string,
  modelId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: () =>
      api<undefined>(
        "DELETE",
        `/api/tenants/${tenantId}/catalog/models/${modelId}`,
      ),
    onSuccess: () => invalidate(qc, tenantId, "catalog-models"),
  };
}

export function createModelProviderMutation(tenantId: string, qc: QueryClient) {
  return {
    mutationFn: (body: typeof CreateModelProvider.infer) =>
      api<typeof ModelProviderResponse.infer>(
        "POST",
        `/api/tenants/${tenantId}/catalog/providers`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "model-providers"),
  };
}

export function updateModelProviderMutation(
  tenantId: string,
  providerId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: (body: typeof UpdateModelProvider.infer) =>
      api<typeof ModelProviderResponse.infer>(
        "PATCH",
        `/api/tenants/${tenantId}/catalog/providers/${providerId}`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "model-providers"),
  };
}

export function deleteModelProviderMutation(
  tenantId: string,
  providerId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: () =>
      api<undefined>(
        "DELETE",
        `/api/tenants/${tenantId}/catalog/providers/${providerId}`,
      ),
    onSuccess: () => invalidate(qc, tenantId, "model-providers"),
  };
}

export function createModelOfferingMutation(tenantId: string, qc: QueryClient) {
  return {
    mutationFn: (body: typeof CreateModelOffering.infer) =>
      api<typeof ModelOfferingResponse.infer>(
        "POST",
        `/api/tenants/${tenantId}/catalog/offerings`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "model-offerings"),
  };
}

export function updateModelOfferingMutation(
  tenantId: string,
  offeringId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: (body: typeof UpdateModelOffering.infer) =>
      api<typeof ModelOfferingResponse.infer>(
        "PATCH",
        `/api/tenants/${tenantId}/catalog/offerings/${offeringId}`,
        body,
      ),
    onSuccess: () => invalidate(qc, tenantId, "model-offerings"),
  };
}

export function deleteModelOfferingMutation(
  tenantId: string,
  offeringId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: () =>
      api<undefined>(
        "DELETE",
        `/api/tenants/${tenantId}/catalog/offerings/${offeringId}`,
      ),
    onSuccess: () => invalidate(qc, tenantId, "model-offerings"),
  };
}

export function createPricingRowMutation(
  tenantId: string,
  offeringId: string,
  qc: QueryClient,
) {
  return {
    mutationFn: (body: typeof CreatePricingRow.infer) =>
      api<typeof PricingRowResponse.infer>(
        "POST",
        `/api/tenants/${tenantId}/catalog/offerings/${offeringId}/pricing`,
        body,
      ),
    onSuccess: () =>
      qc.invalidateQueries({
        queryKey: [
          "tenants",
          tenantId,
          "model-offerings",
          offeringId,
          "pricing",
        ],
      }),
  };
}
