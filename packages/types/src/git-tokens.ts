import { type } from "arktype";

import "./doc-meta";
import { RepoAction } from "./repo";

/**
 * The `RepoAction` values a caller may put in a mint request. `init` and
 * `writeTree` are hub-internal actions and cannot be minted.
 */
export const MintableRepoAction = type.enumerated(
  "receivePack",
  "createPack",
  "resolveRef",
);

/** Mint-request names that each expand to a fixed set of `RepoAction`s. */
export const RepoActionAliasName = type.enumerated("can_read", "can_push");
export type RepoActionAliasName = typeof RepoActionAliasName.infer;

const GitTokenActionInput = MintableRepoAction.or(RepoActionAliasName);

const mintActionsDescription =
  "Actions the token allows. Each entry is `receivePack`, `createPack`, `resolveRef`, or an alias: `can_read` expands to `createPack` and `resolveRef`, and `can_push` expands to `receivePack`.";

const mintExpiresAtDescription =
  "Time at which the token expires, as a date-time string that the JavaScript `Date` parser accepts (ISO 8601 is recommended). It must be at least 60 seconds after the time of the request.";

export const CreateTenantGitToken = type({
  name: "string",
  resource: "string",
  refPattern: "string",
  actions: GitTokenActionInput.array().configure({
    doc: mintActionsDescription,
  }),
  expiresAt: type("string").configure({ doc: mintExpiresAtDescription }),
});

export const CreateMeGitToken = type({
  name: "string",
  resource: "string",
  refPattern: "string",
  actions: GitTokenActionInput.array().configure({
    doc: mintActionsDescription,
  }),
  expiresAt: type("string").configure({ doc: mintExpiresAtDescription }),
  "tenantId?": "string",
});

export const GitTokenSummary = type({
  id: "string",
  userId: "string",
  "principalId?": "string | null",
  "tenantId?": "string | null",
  name: "string",
  kind: type.enumerated("pat", "svc"),
  resource: "string",
  refPattern: "string",
  actions: RepoAction.array(),
  expiresAt: "string",
  "revokedAt?": "string | null",
  createdAt: "string",
});

export const GitTokenMintResponse = type({
  id: "string",
  secret: type("string").describe(
    "The bearer secret. The hub stores only its digest, so this response is the only place the secret appears.",
  ),
  name: "string",
  kind: type.enumerated("pat", "svc"),
  claims: {
    resource: "string",
    refPattern: "string",
    actions: RepoAction.array().describe(
      "The actions the token allows, with each alias expanded.",
    ),
    expiresAt: "string",
  },
});
