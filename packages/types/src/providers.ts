import { type } from "arktype";

import "./doc-meta";

const pluginDescription =
  "Key of the credential provider that shapes a credential of this provider into the handle a tool or action uses. Sidecars register the built-in `http` provider. The Hub stores the key as given; a consumer that resolves a credential whose key no sidecar registers fails.";

const providerScopesDescription =
  "OAuth scopes associated with this provider integration.";

const providerMetadataDescription =
  "Free-form provider-specific configuration not covered by the typed fields. Not interpreted by the hub.";

const apiBaseUrlDescription =
  "The API origin a credential from this provider authenticates to (for example https://api.github.com). A provider that backs an origin-pinned credential must set it; OAuth-login-only providers may omit it.";

export const CreateProvider = type({
  name: "string",
  plugin: type("string").configure({ doc: pluginDescription }),
  "apiBaseUrl?": type("string").configure({ doc: apiBaseUrlDescription }),
  "authorizationUrl?": "string",
  "tokenUrl?": "string",
  "userInfoUrl?": "string",
  "scopes?": type("string[]").configure({ doc: providerScopesDescription }),
  "metadata?": type("Record<string, unknown>").configure({
    doc: providerMetadataDescription,
  }),
});

export const UpdateProvider = type({
  "name?": "string",
  "plugin?": type("string").configure({ doc: pluginDescription }),
  "apiBaseUrl?": type("string | null").configure({
    doc: apiBaseUrlDescription,
  }),
  "authorizationUrl?": "string | null",
  "tokenUrl?": "string | null",
  "userInfoUrl?": "string | null",
  "scopes?": type("string[] | null").configure({
    doc: providerScopesDescription,
  }),
  "metadata?": type("Record<string, unknown> | null").configure({
    doc: providerMetadataDescription,
  }),
});

export const ProviderResponse = type({
  id: "string",
  tenantId: "string",
  name: "string",
  plugin: type("string").describe(pluginDescription),
  "apiBaseUrl?": type("string | null").describe(apiBaseUrlDescription),
  "authorizationUrl?": "string | null",
  "tokenUrl?": "string | null",
  "userInfoUrl?": "string | null",
  "scopes?": type("string[] | null").describe(providerScopesDescription),
  "metadata?": type("Record<string, unknown> | null").describe(
    providerMetadataDescription,
  ),
  createdAt: "string",
  updatedAt: "string",
});
