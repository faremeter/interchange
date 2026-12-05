import { queryOptions } from "@tanstack/react-query";
import type {
  PrincipalSummary,
  UserProfile,
  WorkflowRunSummary,
} from "@intx/types";

import { api } from "@/lib/api";
import { infiniteListQuery } from "@/lib/queries/pagination";

export const meProfileQuery = queryOptions({
  queryKey: ["me", "profile"],
  queryFn: () => api<typeof UserProfile.infer>("GET", "/api/me"),
});

export const mePrincipalsInfiniteQuery = infiniteListQuery<
  typeof PrincipalSummary.infer
>(["me", "principals"], "/api/me/principals");

export const meRunsInfiniteQuery = infiniteListQuery<
  typeof WorkflowRunSummary.infer
>(["me", "runs"], "/api/me/workflows/runs");
