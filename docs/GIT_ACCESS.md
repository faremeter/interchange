# Git Access

This document is the operator-facing walkthrough for the hub's smart-HTTP git endpoints. It covers minting a token, configuring stock `git` so it presents that token to the hub, and the URL and `refPattern` grammars for the assets the hub exposes.

For the underlying authorization model — the relationship between session-authenticated grants and bearer-token `RepoActions` — see `docs/AUTH.md`. For the route reference, see `docs/ROUTES.md`.

## What the hub exposes over git

Assets speak the smart-HTTP wire: operator-curated, tenant-scoped repositories spanning the `skill`, `package-registry`, and `workflow` kinds. Both `git clone` (upload-pack) and `git push` (receive-pack) are supported.

Anonymous access is not supported. Every smart-HTTP request must present a hub-issued bearer token. Unauthenticated clones receive `401 Unauthorized` with a `WWW-Authenticate: Basic realm="Interchange"` challenge so stock git falls into its credential helper or askpass prompt.

## Minting a token

Tokens are minted through the REST API. A session cookie (from better-auth sign-in) authenticates the mint request itself.

### Personal access tokens (`itx_pat_*`)

Personal tokens are user-scoped. They optionally restrict to a single tenant.

```sh
curl -sS \
  -X POST "$HUB/api/me/git-tokens" \
  -H "Content-Type: application/json" \
  -b "$COOKIE_JAR" \
  -d '{
    "name": "laptop",
    "tenantId": "tnt_abc",
    "resource": "asset:*",
    "refPattern": "refs/heads/**",
    "actions": ["can_read", "can_push"],
    "expiresAt": "<RFC 3339 time in the future>"
  }'
```

Set `expiresAt` to a time at least 60 seconds in the future. The mint endpoint refuses an earlier time with `400` and the code `invalid_expires_at`.

The response carries the plaintext secret exactly once:

```json
{
  "id": "gtk_...",
  "secret": "itx_pat_...",
  "name": "laptop",
  "kind": "pat",
  "claims": {
    "resource": "asset:*",
    "refPattern": "refs/heads/**",
    "actions": ["createPack", "resolveRef", "receivePack"],
    "expiresAt": "<the expiresAt time, in UTC with milliseconds>"
  }
}
```

The `claims` echo the token's resolved grant. `resource` and `refPattern` pass through from the request unchanged. The hub parses `expiresAt` and writes it back in UTC with milliseconds, so `2027-01-01T00:00:00Z` comes back as `2027-01-01T00:00:00.000Z`. The `can_read`/`can_push` action aliases are expanded into the underlying `RepoAction` set (`can_read` → `createPack`, `resolveRef`; `can_push` → `receivePack`).

The secret is not persisted in plaintext on the server — only its SHA-256 digest. There is no recovery flow if you lose the secret; mint a new token and revoke the old one.

### Service tokens (`itx_svc_*`)

Service tokens are tenant-bound at mint time. They identify the _user_ who minted them but operate in a specific tenant's principal context.

```sh
curl -sS \
  -X POST "$HUB/api/tenants/tnt_abc/git-tokens" \
  -H "Content-Type: application/json" \
  -b "$COOKIE_JAR" \
  -d '{
    "name": "ci-runner",
    "resource": "asset:def_xxx",
    "refPattern": "refs/heads/main",
    "actions": ["can_read"],
    "expiresAt": "<RFC 3339 time in the future>"
  }'
```

### Revocation

Both kinds are soft-revoked with `DELETE /api/{me,tenants/:tenantId}/git-tokens/:tokenId`. Revocation is immediate: the next request bearing the revoked secret receives `403` with `code: "token_revoked"`.

## Pointing stock `git` at a token

The hub accepts both `Authorization: Bearer <secret>` and HTTP Basic with the secret in the password field (the username is logged but ignored). Stock git uses Basic, so the practical setup question is "how does git get the secret into the password slot."

Three approaches, in increasing order of robustness:

### 1. URL embedding (one-shot, debugging only)

```sh
git clone "https://x-access-token:$TOKEN@hub.example/api/tenants/tnt_abc/assets/skill/greet.git"
```

The token ends up in shell history and in `.git/config` if you don't strip the URL afterwards. Reserve for ad-hoc poking; do not use for anything that persists.

### 2. Credential helper

Stock git's credential helpers store the token persistently and replay it on every request to the matching host.

- **macOS** — use the system keychain helper:

  ```sh
  git config --global credential.helper osxkeychain
  ```

  On first request git prompts for username and password; supply any non-empty username (e.g. `x-access-token`) and the token as the password. Subsequent requests pull from the keychain.

- **Linux** — `libsecret` if available, otherwise `cache` or `store`:

  ```sh
  # Persistent via libsecret (preferred):
  git config --global credential.helper libsecret

  # In-memory for the session:
  git config --global credential.helper 'cache --timeout=3600'

  # File-backed (plaintext on disk; only on trusted machines):
  git config --global credential.helper store
  ```

- **Windows** — `manager` (Git Credential Manager) ships with Git for Windows:

  ```sh
  git config --global credential.helper manager
  ```

### 3. `GIT_ASKPASS` shim (scripted environments)

For CI and integration tests, the cleanest path is a `GIT_ASKPASS` script that echoes the token regardless of prompt. The integration harness uses this pattern — see `tokenAskpassEnv` in `tests/hub-api/lib/git-harness.ts`. Sketch:

```sh
cat >/tmp/askpass.sh <<'EOF'
#!/bin/sh
printf '%s\n' "$ITX_GIT_TOKEN"
EOF
chmod +x /tmp/askpass.sh
export GIT_ASKPASS=/tmp/askpass.sh
export GIT_TERMINAL_PROMPT=0
export ITX_GIT_TOKEN=itx_pat_...
git clone https://hub.example/api/tenants/tnt_abc/assets/skill/greet.git
```

`GIT_TERMINAL_PROMPT=0` prevents git from falling back to a TTY prompt if the askpass shim ever exits non-zero, which is what you want in CI — fail loud rather than block.

## URL grammar

### Assets

```
/api/tenants/:tenantId/assets/:kind/:name.git/...
```

- `:tenantId` is the `tnt_*` ID. A token bound to a tenant can also use `self`, which names the token's tenant; see "Tenant Context" in `docs/AUTH.md`.
- `:kind` is one of `skill`, `package-registry`, or `workflow`.
- `:name` is the kebab-case asset name as registered via `POST /api/tenants/:tenantId/assets`.
- The `.git` suffix on the trailing segment is required — it is how the hub disambiguates the asset namespace from arbitrary tenant sub-paths.

Worked examples:

```
# Clone the skill asset "greet" in tenant tnt_abc:
git clone https://hub.example/api/tenants/tnt_abc/assets/skill/greet.git

# Push to it:
cd greet
git push origin main
```

## `refPattern` grammar

The `refPattern` claim on a token restricts which refs the token may operate on. The matcher is a self-contained simple-glob — see `glob.match` in `@intx/hub-common`.

- A literal character matches itself.
- `*` matches any run of characters within a single `/`-delimited segment. It does not cross `/`.
- `**` matches any run of characters including `/`. It crosses segments and may match zero segments.

Worked examples:

| `refPattern`            | Matches                                      | Does not match            |
| ----------------------- | -------------------------------------------- | ------------------------- |
| `refs/heads/main`       | `refs/heads/main`                            | `refs/heads/feature/x`    |
| `refs/heads/*`          | `refs/heads/main`, `refs/heads/feature`      | `refs/heads/team/feature` |
| `refs/heads/**`         | `refs/heads/main`, `refs/heads/team/feature` | `refs/tags/v1`            |
| `refs/tags/v*`          | `refs/tags/v1`, `refs/tags/v2.0`             | `refs/tags/release-1`     |
| `**`                    | every ref                                    | (nothing)                 |
| `refs/heads/release/**` | `refs/heads/release/2026.06`                 | `refs/heads/main`         |

Pick the narrowest pattern that lets the token do its job. `refPattern: "**"` is appropriate for a developer's read-only laptop token against an asset they own; it is the wrong choice for a CI runner that only needs to push to one branch.

## `actions` claim

The token's `actions` claim names the `RepoAction`s the token is allowed to perform. Two user-facing aliases collapse the common cases:

- `can_read` — equivalent to `["createPack", "resolveRef"]`. Lets the token clone and fetch.
- `can_push` — equivalent to `["receivePack"]`. Lets the token push.

You can also enumerate the underlying `RepoAction`s directly (`receivePack`, `createPack`, `resolveRef`). The mint endpoint refuses `init` and `writeTree`: they are hub-internal actions that a token cannot hold. The mint endpoint expands aliases to their underlying actions at insert time, so the stored row always carries canonical names.

For an asset clone token: `actions: ["can_read"]`. For a CI runner that builds and pushes: `actions: ["can_read", "can_push"]`.

## Troubleshooting

### `Username for 'https://hub.example':` prompt

Git could not find a credential helper, your askpass shim is not on the PATH the git invocation sees, or the URL host does not match what the helper has cached. Fix the helper config, set `GIT_ASKPASS`, or — for one-off debugging — embed the token in the URL as shown above.

### `fatal: Authentication failed for ...`

Stock git's wording for a `401`. The hub returns `401` with `WWW-Authenticate: Basic realm="Interchange"` when:

- No `Authorization` header was sent.
- The header parses but the secret prefix is unrecognized (not `itx_pat_` or `itx_svc_`).
- The secret's SHA-256 digest does not match any row in `git_token`.

Re-mint the token if the secret is genuinely lost; otherwise check the credential helper is returning the value you think it is. `GIT_TRACE=1 GIT_CURL_VERBOSE=1 git ...` prints the outbound headers.

### `! [remote rejected]` on push

The hub returns `403` with one of the `git_token` error codes when the request authenticates but is not authorized:

- `code: "token_revoked"` — the token row's `revoked_at` is set. Mint a new token.
- `code: "token_expired"` — the token's `expires_at` is in the past. Mint a new one with a longer lifetime.
- `code: "tenant_mismatch"` — the URL's `:tenantId` does not match the token's `tenant_id` claim, or the URL uses `self` with a token that is not bound to a tenant. Use the right URL or mint a token for the right tenant.
- `code: "principal_not_found"` — the token's principal no longer exists in the target tenant. The user was probably removed from the tenant.
- `code: "principal_suspended"` — the principal exists but its membership status is not `active`.

A `403` from the substrate authz layer (rather than the bearer middleware) carries the standard `forbidden` envelope and reflects that the token's `resource`/`refPattern`/`actions` claims do not cover the requested operation, or that the underlying principal does not hold a matching grant. Tokens and grants compose: both must allow the operation. See `docs/AUTH.md` for the full grant model. Independent of any token, the hub refuses a push to a ref under `refs/interchange/` or to a ref name containing non-ASCII characters; only the hub writes those.

A push to a ref name that git does not accept as a ref under `refs/`, such as `refs/heads/../x`, `refs/heads/main.lock`, `refs/main` or `HEAD`, gets `! [remote rejected] <ref> (funny refname)`, as from git's receive-pack. The hub refuses the name before it reads any ref, for a create, an update or a delete. Unlike git, the hub also refuses a name with a component that ends in `.`, such as `refs/heads/a./b`, because the hub cannot write such a ref.

The hub deletes no ref. A push that deletes a ref, such as `git push origin :main`, gets `! [remote rejected] main (deletion prohibited)`, as from a git server with `receive.denyDeletes` set, and the ref stays. Unlike git, the hub also refuses a delete outside `refs/heads/`, such as a tag, and a delete whose old id is zero of a ref that exists, which git applies even with `receive.denyDeletes`. Such a delete of a ref that does not exist gets `ok`, as from git. The hub reads the ref for such a delete only after the ref name check above. Other ref updates in the same push are applied.

A push that points a branch at an object that is not a commit, such as `git push origin v1:refs/heads/x` with an annotated tag `v1`, gets `! [remote rejected] x (invalid new value provided)`, as from git, and the ref is not created. The hub does not peel the tag to its commit. Unlike git, the hub also refuses such an update outside `refs/heads/`, because every hub repository reads a tree from its ref's tip.

A push whose pack the hub cannot read gets `unpack <error>` with `unpacker error` for every ref, as from git's receive-pack, and no ref moves. The error is the one git reports, such as `protocol error (pack signature mismatch detected)` or `unpack-objects abnormal exit`. As in git, the hub reads the pack of every push that does not only delete, even one that changes no ref, and refuses a pack whose trailing checksum does not match, that is cut short, or that holds a delta whose base neither the pack nor the repository holds. A disk fault while the hub reads a delta base that the repository holds is a hub fault, not a pack fault: the push gets a server error, not `unpacker error`. These cases differ from git:

- Bytes after the pack's trailing checksum fail the checksum check, where git ignores them. The hub takes the last 20 bytes of the request as the checksum, since the library that indexes the pack does not tell where the pack ends. No git client sends such bytes.
- Bytes between the pack's last object and a trailing checksum that covers them are accepted, where git refuses the pack. The library that indexes the pack, isomorphic-git, reads only the number of objects that the pack header gives and does not check where the last object ends. No git client sends such bytes.
- A delta whose base object comes later in the same pack is refused as `unpacker error`, where git accepts it. isomorphic-git resolves a delta only on a base that comes earlier in the pack or that the repository holds. git clients put a base before the deltas on it.
- A push whose every ref the hub refuses before it reads the pack, such as a push to a ref under `refs/interchange/`, gets `unpack ok` when only the pack's objects are damaged. The hub checks the pack header for such a push, so a body that is not a pack still gets git's `unpack` error.

### `401` vs `403` distinction

- **`401 Unauthorized`** — "I don't know who you are." Sent when the request carries no credential, or the credential is unparseable, or no token row matches.
- **`403 Forbidden`** — "I know who you are, and you're not allowed to do this." Sent when the token authenticates but its claims, or the underlying grants, do not cover the request.

`401` carries a `WWW-Authenticate` challenge header; `403` does not.

## Known limitations

- **Shallow clones are not supported.** The hub does not implement the smart-HTTP shallow negotiation, and it does not advertise the `shallow` capability. A `git clone --depth=N` therefore fails. Clone the full history instead.
- **Anonymous access is not supported.** Every smart-HTTP request must present a bearer token. There is no public-read mode.
- **Pre-existing definitions have no creator grants.** Definitions created before the creator-grant seeding shipped do not carry an explicit creator grant on the asset. Operators working with that legacy data fall back to a tenant admin grant on the relevant resource. New definitions seed the creator grant at creation time, and need no special handling.

## Operational caveats

- **Packs are materialized in RAM.** `git.packObjects` (the substrate's pack producer) buffers the entire packfile in memory before streaming it to the client. Large repos amplify hub memory usage on every clone. Until a streaming implementation lands, keep an eye on RSS during fleet-wide clones, and avoid running a large bulk-clone job concurrently with peak control-plane load.
