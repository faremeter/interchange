import type {
  GrantEffect,
  GrantRequirement,
  GrantWalkSnapshot,
} from "@intx/types";
import { toolGrantEffects } from "@intx/workflow-deploy/capabilities";

export function ts(d: Date): string {
  return d.toISOString();
}

export function first<T>(rows: T[]): T {
  const row = rows[0];
  if (!row) throw new Error("Expected at least one row from returning()");
  return row;
}

/** The authority a grant-walk snapshot gives a run, as the API shows it. */
export function formatGrantSnapshot(snapshot: GrantWalkSnapshot): {
  grants: string[];
  toolEffects: Record<string, GrantEffect>;
  grantRequirements: GrantRequirement[];
} {
  return {
    grants: [...new Set(snapshot.perStep.flatMap((step) => step.grants))],
    toolEffects: Object.fromEntries(toolGrantEffects(snapshot)),
    grantRequirements: snapshot.grantRequirements,
  };
}
