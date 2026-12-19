import { type } from "arktype";

import "./doc-meta";
import { AdapterManifest } from "./adapter-manifest";

export const SidecarLabel = type(/^[a-z0-9][a-z0-9._-]{0,63}$/).describe(
  "Lowercase letters, digits, '.', '_' and '-', starting with a letter or digit, at most 64 characters",
);
export type SidecarLabel = typeof SidecarLabel.infer;

/** The placement hint that asks for a registered sidecar. */
export const REGISTERED_SIDECAR_HINT = "registered";

/**
 * Reads a placement hint that asks for a registered sidecar: `registered` for
 * any the work may run on, `registered:<label>` for one carrying that label.
 * Null for any other hint, which is left to the operator's provisioners.
 */
export function registeredSidecarHint(
  placementHint: string | undefined,
): { readonly label?: string } | null {
  if (placementHint === REGISTERED_SIDECAR_HINT) return {};
  if (placementHint?.startsWith(`${REGISTERED_SIDECAR_HINT}:`) === true)
    return { label: placementHint.slice(REGISTERED_SIDECAR_HINT.length + 1) };
  return null;
}

export const RegisterSidecarRequest = type({
  custodian: type("'tenant' | 'principal'").configure({
    doc: "Who controls the machine: the tenant, or the caller alone. A tenant's sidecar takes only the tenant's work, and the caller's only work for the caller. Either receives the secret of every credential that work uses, including credentials inherited from parent tenants.",
  }),
  "labels?": SidecarLabel.array().atMostLength(16).configure({
    doc: "Labels a placement hint of the form registered:<label> selects the sidecar by.",
  }),
});
export type RegisterSidecarRequest = typeof RegisterSidecarRequest.infer;

export const SidecarRegistrationResponse = type({
  sidecarId: "string",
  token: type("string").describe(
    "The sidecar's bearer token. Shown only in this response.",
  ),
  hubWebSocketUrl: "string",
  "adapterManifest?": AdapterManifest,
});
export type SidecarRegistrationResponse =
  typeof SidecarRegistrationResponse.infer;

export const RegisteredSidecarSummary = type({
  sidecarId: "string",
  custodian: "'tenant' | 'principal'",
  "principalId?": type("string").describe(
    "The principal whose own sidecar it is. Absent on a tenant's sidecar.",
  ),
  labels: "string[]",
  adapterManifestCurrent: type("boolean").describe(
    "Whether the sidecar last reported loading the Hub's current adapter manifest. One that did not takes no work until it restarts with it.",
  ),
  registeredAt: "string",
});
export type RegisteredSidecarSummary = typeof RegisteredSidecarSummary.infer;

export const SidecarAdapterManifestResponse = type({
  "adapterManifest?": AdapterManifest.describe(
    "The adapter manifest a registered sidecar must load, as SIDECAR_ADAPTER_MANIFEST, to take work. Absent when the Hub runs none, and then the sidecar must load none.",
  ),
});
export type SidecarAdapterManifestResponse =
  typeof SidecarAdapterManifestResponse.infer;
