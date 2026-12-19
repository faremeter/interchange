# Development

## Prerequisites

- [Bun](https://bun.sh/) (1.4.0+). `make test` uses `bun test --parallel`
  and `--no-isolate`, which first ship in Bun 1.4.0. CI pins Bun 1.4.3.
  Bun 1.4.4 fails the hub-link pack rejection tests.
- [git](https://git-scm.com/) (2.34+)
- PostgreSQL (15+)
- `lsof` and `ps` on `PATH`: the workflow-deploy tests use them to find
  listeners and child processes that a test left behind
- Git hooks configured: `git config core.hooksPath .githooks`

## Quick Start

After cloning, install workspace dependencies. The Makefile does not run this for you, and `make build` will fail with `TS2307: Cannot find module '@intx/...'` for any workspace package whose symlink under `node_modules/@intx/` has not been materialized yet:

```bash
bun install
```

If env files are already configured (see Environment Setup below):

```bash
bin/db-reset && bin/dev --seed
```

This drops and recreates the database, runs migrations, grants permissions, starts the Hub and admin UI, and seeds test data. After startup, the Hub is at `http://localhost:3000` and the admin UI is at `http://localhost:5173`. The production Hub composition registers no operator sidecar provisioner, so this stack probes and deploys workflows only on sidecars a tenant or principal registers (placement hint `registered`) until one is injected.

Seed accounts (all use password `password123`):

| User          | Email             | Role                                |
| ------------- | ----------------- | ----------------------------------- |
| Alice Admin   | alice@example.com | Owner of Acme Corp and Widget Labs  |
| Bob Builder   | bob@example.com   | Member of Acme Corp and Widget Labs |
| Carol Creator | carol@example.com | Admin of Widget Labs                |

## Environment Setup

Copy each example env file and fill in values:

```bash
cp .env.example .env
cp .env.hub.example .env.hub
cp .env.migrate.example .env.migrate
```

The example files contain working dev defaults for most values, but three secrets in `.env.hub` ship blank and you must generate each as a 32-byte hex value (`openssl rand -hex 32`): `BETTER_AUTH_SECRET`, `CREDENTIAL_ENCRYPTION_KEY`, and `PRINCIPAL_KEY_ENCRYPTION_KEY`. The hub refuses to start without all three secrets.

| File           | Contains                                                         |
| -------------- | ---------------------------------------------------------------- |
| `.env`         | Shared settings: database host/port/name, demo runner config     |
| `.env.hub`     | Hub secrets: database credentials, auth secret, OAuth (optional) |
| `.env.migrate` | Migration database credentials (DDL user)                        |

### Optional Environment Overrides

Beyond the values above, several operator-facing variables are read by
code. Most have working defaults and are optional; set them only to
override the default behavior. The rows marked "none (required)" have no
default. Most are commented out in the example files next to the
matching service config. `HUB_PROBE_TIMEOUT_MS`, `ADMIN_UI_HUB_ORIGIN`,
`SIDECAR_LATENCY_BENCH_FILE`, `SIDECAR_LATENCY_BENCH_LEGS`,
`SIDECAR_REPACK_EVERY_MESSAGES`, `CONSUMED_RETENTION_MS`, and
`CHILD_READY_TIMEOUT_MS` are in no example file.

| Variable                               | Read by                                    | Default                             | Purpose                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| -------------------------------------- | ------------------------------------------ | ----------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HUB_URL`                              | `bin/seed`                                 | `http://localhost:3000`             | Base URL `bin/seed` targets when seeding via the hub API.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `HUB_API_ORIGIN`                       | hub (`apps/hub`)                           | `BETTER_AUTH_BASE_URL`              | The http or https origin a sidecar reaches the hub REST API at. A workflow run's hub token is pinned to it, and sidecars connect to the hub's WebSocket there unless `HUB_SIDECAR_WEBSOCKET_URL` says otherwise, so set it when sidecars reach the hub at an address other than its public URL (a remote or containerized sidecar cannot reach `localhost`). The value must be an origin: the hub refuses to start on any other value, including one with a path. When the value comes from `BETTER_AUTH_BASE_URL` and carries more than an origin (a path, credentials, a query or a fragment), the hub uses its origin and logs a warning. |
| `HUB_MAX_TARBALL_BYTES`                | hub (`apps/hub`)                           | 10 MiB                              | Per-tarball cap for packages uploaded to the package registry.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `HUB_PROBE_TIMEOUT_MS`                 | hub (`apps/hub`)                           | 60000 (60s)                         | Positive integer milliseconds. The time the sidecar router waits for one workflow probe. Raise it when tool registries or definition evaluations are slow. The hub refuses to start on a value that is not a positive integer.                                                                                                                                                                                                                                                                                                                                                                                                               |
| `HUB_SIDECAR_WEBSOCKET_URL`            | hub (`apps/hub`)                           | from `HUB_API_ORIGIN`               | The Hub WebSocket URL that the hub gives to sidecar provisioners for the sidecars they start, and to each sidecar it registers. The default is `ws://` or `wss://` at the `HUB_API_ORIGIN` host, with the path `/api/sidecars/ws`. Set it when sidecars reach the WebSocket at an address other than the REST API.                                                                                                                                                                                                                                                                                                                           |
| `ADMIN_UI_HUB_ORIGIN`                  | admin UI (`apps/admin-ui`)                 | `http://localhost:3000`             | The hub origin that the admin UI dev and preview proxies forward to. `bin/dev` and the e2e harness set it; see Running the Stack.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `DB_STATEMENT_TIMEOUT_MS`              | hub (`apps/hub`), db scripts (`bin/`)      | 60000 (60s)                         | Positive integer milliseconds, up to 2147483647. Cancels SQL statements exceeding this duration, including lock waits.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `PG_SCHEMA`                            | hub (`apps/hub`)                           | unset                               | Pins the hub to a postgres schema. Integration-test-only; leave unset normally.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `WORKFLOW_DEFAULT_MAX_LIFETIME`        | hub (`apps/hub`)                           | `7d`                                | Maximum deployment lifetime when no tenant or installed workflow sets one. See `docs/workflow-lifecycle-policy.md`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `WORKFLOW_DEFAULT_MAX_DISCONNECTED`    | hub (`apps/hub`)                           | `15m`                               | How long a deployment's sidecar may stay disconnected before the Hub fails it, when no tenant or installed workflow sets it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `WORKFLOW_DEFAULT_RETENTION_COMPLETED` | hub (`apps/hub`)                           | `30m`                               | How long a completed deployment keeps its capacity when no tenant or installed workflow sets it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `WORKFLOW_DEFAULT_RETENTION_FAILED`    | hub (`apps/hub`)                           | `24h`                               | How long a failed deployment keeps its capacity for inspection when no tenant or installed workflow sets it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `WORKFLOW_DEFAULT_RETENTION_CANCELLED` | hub (`apps/hub`)                           | `1h`                                | How long a cancelled deployment keeps its capacity when no tenant or installed workflow sets it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `CREDENTIAL_ENCRYPTION_KEY`            | hub (`apps/hub`)                           | none (required)                     | 32-byte hex key that seals credential secrets and OAuth client secrets at rest in the database. The hub refuses to start without it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `PRINCIPAL_KEY_ENCRYPTION_KEY`         | hub (`apps/hub`)                           | none (required)                     | 32-byte hex key that seals per-principal signing keys at rest, separate from `CREDENTIAL_ENCRYPTION_KEY`. The hub refuses to start without it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `SIDECAR_CREDENTIAL_ENCRYPTION_KEY`    | sidecar (`apps/sidecar`)                   | none (required)                     | 32-byte hex key that seals credential material (inference apiKeys) at rest under `SIDECAR_DATA_DIR`. The sidecar refuses to start without it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `SIDECAR_ADAPTER_MANIFEST`             | hub (`apps/hub`), sidecar (`apps/sidecar`) | unset (no custom adapters)          | JSON array of `{provider, specifier, export}` custom inference adapters. Each provider key starts with a lowercase letter or digit and contains only lowercase letters, digits, `.`, `_` and `-`. The hub forwards it to every provisioned sidecar and returns it to whoever registers one; the sidecar loads it over the built-in registry. An empty string is treated as unset. The hub and the sidecar refuse to start on an invalid value.                                                                                                                                                                                               |
| `SIDECAR_CACHE_DIR`                    | sidecar (`apps/sidecar`)                   | `<SIDECAR_DATA_DIR>/cache/tarballs` | Directory for the tool-package tarball cache.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `SIDECAR_CACHE_MAX_BYTES`              | sidecar (`apps/sidecar`)                   | 10 GiB                              | Target total size of cached tarballs and extracted trees. Entries in use can exceed it until they are released.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `SIDECAR_MAX_ACTIVE_DEPLOYMENTS`       | sidecar (`apps/sidecar`)                   | 128                                 | Positive integer active-deployment limit, advertised to the Hub. Read at startup.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `SIDECAR_MAX_RETAINED_DEPLOYMENTS`     | sidecar (`apps/sidecar`)                   | 256                                 | Non-negative integer retained-record limit; zero refuses retention. Combined capacity cannot exceed 2048 records.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `SIDECAR_REGISTRY_MAX_TARBALL_BYTES`   | sidecar (`apps/sidecar`)                   | 10 MiB                              | Per-tarball cap enforced when pulling from upstream tool registries.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `SIDECAR_TOOL_REGISTRIES`              | sidecar (`apps/sidecar`)                   | public npmjs                        | JSON array of `{name, url, auth?}` tool registries, where `auth` is `{token}` (sent as a bearer token) or `{basic: {user, pass}}` (sent as basic auth, `pass` as written, not base64-encoded); credentials in the URL move into `auth`. The sidecar refuses a malformed entry, a duplicate name or credentials set twice at boot. Unset the variable to use npmjs; do not set it to an empty string.                                                                                                                                                                                                                                         |
| `SIDECAR_LATENCY_BENCH_FILE`           | sidecar (`apps/sidecar`)                   | unset (disabled)                    | When set to a file path, appends a per-operation latency line to that file. A dev latency-benchmarking hook; leave unset in normal use.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `SIDECAR_LATENCY_BENCH_LEGS`           | sidecar (`apps/sidecar`)                   | unset (disabled)                    | When `1`, also appends the per-leg attribution lines and their repo counters to the `SIDECAR_LATENCY_BENCH_FILE` file. An empty or whitespace-only value leaves the leg lines off. Any other value, or `1` with no bench file, stops the sidecar at boot. Each counter sample walks the repo, which adds latency. Leave unset in normal use.                                                                                                                                                                                                                                                                                                 |
| `SIDECAR_REPACK_EVERY_MESSAGES`        | sidecar (`apps/sidecar`)                   | unset (disabled)                    | Forces a git repack of the workflow-run repo every N messages (positive integer). A repack-cadence A/B toggle; leave unset in normal use.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `CONSUMED_RETENTION_MS`                | sidecar (`apps/sidecar`)                   | 24h                                 | Retention horizon in milliseconds (positive integer) for the workflow-run consumed-dedup index.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `CHILD_READY_TIMEOUT_MS`               | sidecar (`apps/sidecar`)                   | 30s                                 | Milliseconds (positive integer) the supervisor waits for a spawned workflow-process child to signal ready before killing it and rejecting the spawn.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |

### Database Users

The system uses two PostgreSQL users:

- **Migration user** (configured in `.env.migrate`): Owns DDL privileges, creates and owns all tables. Used by `drizzle-kit migrate`.
- **Hub user** (configured in `.env.hub`): Read/write application user. Needs explicit grants after migrations because it does not own the tables.

Both users must exist in PostgreSQL before running the stack. `bin/db-reset` handles all the grant choreography automatically, but the users themselves must be created once:

```bash
psql -d postgres -c "CREATE USER \"interchange-migrate\" WITH PASSWORD 'migrate-dev-password';"
psql -d postgres -c "CREATE USER \"interchange-hub\" WITH PASSWORD 'hub-dev-password';"
```

If you get "role already exists" errors, the users are already set up and you can proceed.

## Running the Stack

The dev orchestrator starts the Hub and admin UI in the correct order with colored log output:

```bash
bin/dev
```

This runs database migration, the Hub server (with `--watch` for auto-reload), and the admin UI dev server. Press Ctrl+C for graceful shutdown of all services.

The Hub does not start or trust an ambient sidecar. Workflow probing and execution both require a configured sidecar provisioner; the provisioner receives a sidecar identity minted for the probe or allocation and starts or reuses suitable capacity, and the identity's token authenticates that sidecar for all work later placed on it. The production composition registers only the built-in `registered` provisioner, so work runs only on sidecars a tenant or principal registers until another provisioner is injected. The admin UI E2E harness injects a test-only local-process provisioner.

Options:

| Flag            | Effect                                   |
| --------------- | ---------------------------------------- |
| `--seed`        | Seed the database after the hub is ready |
| `--no-admin-ui` | Skip the admin UI dev server             |

Default ports: hub on 3000 and admin UI on 5173. The Hub gives each sidecar provisioner, and each sidecar it registers, the WebSocket URL to connect to. The default is `/api/sidecars/ws` at `HUB_API_ORIGIN`, over `ws://` or `wss://`; set `HUB_SIDECAR_WEBSOCKET_URL` to change it.

`bin/dev` reads the hub port from `PORT` in `.env.hub` and sets `ADMIN_UI_HUB_ORIGIN` to `http://localhost:${PORT}` for the admin UI. This value overrides any value in your shell. The admin UI dev server proxies `/api` and `/ws` to that origin, and sends it as the `Origin` header on `/api` requests. A direct `vite` or `bun run dev` in `apps/admin-ui` reads `ADMIN_UI_HUB_ORIGIN` from the shell and falls back to `http://localhost:3000`.

The hub's auth layer checks the `Origin` header against `BETTER_AUTH_BASE_URL`. If you change `PORT` in `.env.hub`, change `BETTER_AUTH_BASE_URL` to match. Otherwise auth requests that carry a session cookie fail with 403.

## Database

Migrations live in `packages/db`. The `bin/db-migrate` script runs `make build`, then `drizzle-kit generate`, then `drizzle-kit migrate`. The dev orchestrator (`bin/dev.ts`) runs `drizzle-kit migrate` directly on startup, skipping the generate step.

### Full Reset

`bin/db-reset` performs a complete database teardown and rebuild as the local superuser:

1. Drop the database
2. Create a fresh database
3. Grant database and schema access to both app users
4. Run all migrations (as the migration user)
5. Grant table and sequence access to the hub user

This is the correct way to get a clean database. Do not attempt the steps manually.

Pass `--clean` to additionally wipe the hub and sidecar on-disk state directories (`HUB_DATA_DIR`, `SIDECAR_DATA_DIR`) before resetting the database:

```bash
bin/db-reset --clean
```

Without `--clean`, the postgres tables are wiped but any provisioner-managed local sidecar data may remain on disk. A later worker must not reuse that state against a fresh database because its allocation identity no longer exists. Use `--clean` whenever you want a fresh stack with no leftover worker state.

A workflow-run repository starts with no commit. Older builds of the Hub and the sidecar created it with a `.gitignore` commit, which the workflow-run validator refuses, and every history in such a repository starts from that commit. A write to `main`, a restore, and a deployment's first push all fail against it. Reset such an environment with `bin/db-reset --clean`, which wipes `HUB_DATA_DIR` and the `SIDECAR_DATA_DIR` that `.env.sidecar` sets (or its default). Delete by hand the data directory of a sidecar that a provisioner launched with another one.

### Applying Migrations Only

If the database already exists and you just need to apply new migrations, run `bin/dev`. It applies the pending migrations with `drizzle-kit migrate` and does not generate migrations. Then it starts the hub and the admin UI and keeps running. No script only applies migrations. If you only want the migrations, stop `bin/dev` (Ctrl+C) after it starts the hub.

`bin/db-migrate` is not a migrate-only command. Its generate step writes a new migration file into `packages/db/migrations` when the schema differs from the last drizzle-kit snapshot, and it can conflict with hand-written migrations. Use it only when you change the schema and want drizzle-kit to generate the migration. Review the generated file before you commit it:

```bash
bin/db-migrate
```

Neither `bin/dev` nor `bin/db-migrate` grants the hub user access to a table that a new migration creates. Only `bin/db-reset` grants that access, and it also drops all data. If the hub gets permission errors on a new table, run `bin/db-reset`.

### One-time agent-fold migration (workflow_deployment dissolution)

Migrations 0055–0057 dissolve the `workflow_deployment` projection onto
first-class `workflow_run` anchor runs and promote `workflow_run.definition_id`
to `NOT NULL`. Applying them on a populated database required a one-time,
rows-only fold that projected a `workflow_definition` over every legacy agent
and native workflow asset before the SQL migrations ran. That fold has run
everywhere it needed to, and the tooling that performed it has been retired, so
this is now a historical note: a fresh database applies these migrations with
nothing to fold (they no-op over an empty `workflow_deployment`), and the
populated environments are already migrated.

Because that tooling is gone, two migrations fail loud rather than silently
corrupting data if they ever meet a database that was never folded. Migration
0055 aborts if any pre-fold deployment still lacks a folded
`workflow_definition` (its reconstructed anchor run would be definition-less).
Migration 0068 aborts before dropping the legacy agent tables if `agent_instance`
still holds rows — that instance routing/mail/turn state was never folded into
`workflow_run`, and no tool ever converted it, so a bare drop would destroy it.
If either guard fires, the database predates the completed fold and there is no
automated path back: reconcile it by hand — create the missing
`workflow_definition` for the deployment's asset, or retire the remaining agent
instances — before re-running the migration. On a fresh or already-migrated
database neither guard fires.

## Build Pipeline

The Makefile is the canonical entry point for the build verbs. It runs
each command directly and runs `bin/check-env` through the
`.env-checked` stamp file to verify the environment. Make runs the
check again only when the stamp is missing (for example after
`make clean`) or when `bin/check-env` changes.

```bash
make all            # lint + build + admin-ui bundle + test
make build          # TypeScript type checking (tsc -b --noEmit --force)
make build-admin-ui # admin-ui production bundle (vite build)
make lint           # Prettier, ESLint, API docs freshness, and the bin/ checks:
                    # check-deps, check-launchers, check-test-enumeration,
                    # check-ci-test-jobs, exports-shape, publish-metadata
make format         # Prettier auto-fix
make test           # All tests (test-unit + test-workflow + test-core)
make test-unit      # Fast unit pass
make test-workflow  # tests/workflow-deploy integration pass
make test-core      # Inference, hub-api, and db integration pass
make test-load      # Slow FIFO mail load test (excluded from all)
make test-e2e       # Admin UI browser end-to-end suite (excluded from all)
make test-storage-browser # Storage IndexedDB browser suite (excluded from all)
make verify-tool-load # Tool package pack-and-load smoke (excluded from all)
make docs           # Regenerate API documentation
make clean          # Remove tsbuildinfo, dist directories, env stamp
```

The pre-commit hook checks out the staged tree into a temporary
directory and runs `make lint` against it, so only committed content
is validated. The post-checkout hook deletes every `dist/` directory
and `.eslintcache` after a branch checkout that changes `HEAD`.

The hooks read two environment variables:

- `GIT_SKIP_HOOKS=true` skips all hooks.
- `GIT_HOOK_KEEP_STAGING=true` keeps the temporary staging directory
  after the hook ends.

### End-to-End Suite

`make test-e2e` runs the Playwright browser suite in `tests/admin-ui-e2e`.
It builds the admin UI bundle (`make build-admin-ui`), brings up a
hermetic stack headless -- a fresh per-run database, a hub, and a vite
preview server serving the built admin UI -- and drives a real browser
through a login against that UI. It is excluded from `make all` and
`make test`; run it on its own. With `E2E_SHARE_SIDECARS=tenant` the
harness provisioner places each tenant's probes and deployments on one
sidecar process, and the shared-sidecar spec, which is skipped otherwise,
runs.

Local prerequisites:

- An already-running PostgreSQL. The suite does not use docker.
- A maintenance/superuser Postgres connection available through the
  ambient `PG*` libpq environment (`PGHOST`, `PGPORT`, `PGUSER`, ...),
  so the per-run provisioner can `CREATE DATABASE`. This is the same
  superuser basis `bin/db-reset` relies on.
- A one-time browser install: `bunx playwright install chromium`.

The harness sets `ADMIN_UI_HUB_ORIGIN` for the run; the vite preview
proxy reads it to point the admin UI's `/api` calls at that run's hub.
You do not set it by hand. The dev server proxy reads the same
variable; see Running the Stack.

The storage browser suite is independent of Postgres and the admin UI. It
bundles `@intx/storage-isogit/browser`, serves a small harness, and verifies
single-owner IndexedDB storage plus clean reset on reload in Chromium:

```bash
make test-storage-browser
```

It requires the same one-time Chromium installation as the admin UI suite.

## Bin Scripts

All scripts live in `bin/`. The bash scripts source the bundled [opsh](https://github.com/alexanderguy/opsh) framework as a library from `bin/opsh`, so opsh does not need to be installed separately.

| Script                            | Usage                                                                                     | Description                                                                                                                                                                                                                                                                                    |
| --------------------------------- | ----------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `bin/dev`                         | `bin/dev [flags]`                                                                         | Dev orchestrator (see above)                                                                                                                                                                                                                                                                   |
| `bin/hub`                         | `bin/hub`                                                                                 | Run the hub server standalone (loads `.env` and `.env.hub`)                                                                                                                                                                                                                                    |
| `bin/db-migrate`                  | `bin/db-migrate`                                                                          | Type-check, generate a migration from the schema, and apply migrations (loads `.env` and `.env.migrate`). See Applying Migrations Only.                                                                                                                                                        |
| `bin/db-reset`                    | `bin/db-reset [--clean]`                                                                  | Drop, recreate, migrate, and grant permissions. `--clean` also wipes Hub and local sidecar data.                                                                                                                                                                                               |
| `bin/seed`                        | `bin/seed`                                                                                | Seed the database through the hub API and a direct database connection. Requires a running hub. Uses `HUB_URL`, and `DB_USER` and `DB_PASSWORD` from `.env.hub`.                                                                                                                               |
| `bin/add-package`                 | `bin/add-package <name> <description>`                                                    | Scaffold one `@intx/<name>` package with a non-empty description, add it to the root `tsconfig.json` references, and run `bun install`. It checks the arguments before it creates anything. If a later step fails, it removes the partial package and restores `tsconfig.json` and `bun.lock`. |
| `bin/check-env`                   | `bin/check-env`                                                                           | Verify git 2.34+, the git hooks path, Bun 1.4.0+, and `node_modules`                                                                                                                                                                                                                           |
| `bin/discover`                    | `bin/discover --provider <name> [flags]`                                                  | Run the wire-capture rig against a registered inference provider (needs provider credentials in env)                                                                                                                                                                                           |
| `bin/gen-api-docs`                | `bin/gen-api-docs`                                                                        | Generate API documentation from route schemas                                                                                                                                                                                                                                                  |
| `bin/posix-demo`                  | `bin/posix-demo`                                                                          | Run the POSIX (alpha/beta) agent demo (auto-loads `.env`; reads `ALPHA_*`/`BETA_*`)                                                                                                                                                                                                            |
| `bin/ring-demo`                   | `bin/ring-demo`                                                                           | Run the ring agent demo (auto-loads `.env`; reads `RING_*`)                                                                                                                                                                                                                                    |
| `bin/probe`                       | `bin/probe --provider <name> --model <name> [flags]`                                      | Sweep one model across the capabilities its provider can build, with one live call per capability (needs provider credentials in env). Captures go to a scratch tree, by default `tmp/probe/<provider>/<model>/`.                                                                              |
| `bin/classify-sessions`           | `bin/classify-sessions --dir <model-directory>`                                           | Classify captured sessions offline as captured, refused, or misled. Makes no network call.                                                                                                                                                                                                     |
| `bin/backfill-principal-keys.ts`  | `bun run --conditions=intx-src bin/backfill-principal-keys.ts`                            | Add a signing key to each user principal that has none. Reads `DB_*` and `PRINCIPAL_KEY_ENCRYPTION_KEY`; load `.env` and `.env.hub` first.                                                                                                                                                     |
| `bin/audit-sender-keys.ts`        | `bun run --conditions=intx-src bin/audit-sender-keys.ts`                                  | Read-only check that every mail sender that can sign resolves to a public key. Exits non-zero if a sender does not resolve. Reads `DB_*` and `PRINCIPAL_KEY_ENCRYPTION_KEY`; load `.env` and `.env.hub` first.                                                                                 |
| `bin/rekey-credential-secrets.ts` | `bun run --conditions=intx-src bin/rekey-credential-secrets.ts`                           | Encrypt plaintext credential secrets at rest. Run it against a stopped hub. Reads `DB_*` and `CREDENTIAL_ENCRYPTION_KEY`; load `.env` and `.env.hub` first.                                                                                                                                    |
| `bin/record-live-sessions.ts`     | `bun --conditions=intx-src bin/record-live-sessions.ts [--only <brand>] [--model <name>]` | Record one live multi-turn tool session per adapter against the real provider (needs provider credentials in env). Makes paid network calls; never run it in CI.                                                                                                                               |
| `bin/e2e-provision.ts`            | `bun --conditions=intx-src bin/e2e-provision.ts up` or `... down <database>`              | Create a migrated database for the admin UI e2e harness and print the hub env as JSON, or drop that database. The harness runs it.                                                                                                                                                             |
| `bin/sync-workspace-lockfile.ts`  | `bun bin/sync-workspace-lockfile.ts <version>`                                            | Set the workspace member versions that `bun.lock` records to a release version. `bin/release` runs it.                                                                                                                                                                                         |
| `bin/build-dist.ts`               | `bun bin/build-dist.ts [<name>...]`                                                       | Emit compiled `dist/` for every non-private package, or for the named packages. `bin/publish` runs it.                                                                                                                                                                                         |

## Seed Data

`bin/seed` creates the full dev dataset: users, tenants, workflows, roles, grants, credentials, and offerings. It requires a running hub (the dev orchestrator handles this when `--seed` is passed). It also opens a direct database connection, so it needs `DB_USER` and `DB_PASSWORD` from `.env.hub`. Bun loads `.env` by itself but not `.env.hub`, so to run `bin/seed` alone, load `.env.hub` into the environment first. See the Quick Start section for seed account credentials.

## Project Structure

```
apps/
  hub/          Hub server (Hono, websocket, API routes)
  sidecar/      Sidecar process (agent lifecycle, websocket client)
  admin-ui/     Admin web UI (Vite + React)
packages/
  db/           Drizzle ORM schema and migrations
  types/        Shared TypeScript types (arktype validators)
  mail-memory/  In-memory IMAP-like message transport
  storage-isogit/  Git-backed agent state (isomorphic-git)
  inference/    LLM inference reactor
  harness/      Agent harness (tools, transport)
  hub-sessions/  Hub session library (sidecar router, event collection)
  ...
bin/            Development and operational scripts
.githooks/      Git hooks (pre-commit lint, commit-msg format, post-checkout cleanup)
```
