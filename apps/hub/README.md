# @intx/hub-app

The control-plane server process. Wires the control-plane packages
into a single Hono application and exports the Bun server that
operators run.

`src/index.ts` opens the Postgres connection (`@intx/db`),
constructs the better-auth wrapper and grant store, generates the
hub's commit signing key, and builds the agent-repo, asset, and
session services from `@intx/hub-sessions`. It then assembles the
Hono app with `createApp` from `@intx/hub-api`, mounts the sidecar
WebSocket upgrade handler, and exports a Bun server object
(`fetch`, `websocket`, `port`) as the module default.

Run it under Bun. Startup requires `HUB_DATA_DIR` and reads
Postgres connection settings from `DB_HOST`, `DB_PORT`, `DB_USER`,
`DB_PASSWORD`, and `DB_NAME`. Optional `PG_SCHEMA` pins a dedicated
schema (used by the integration-test harness), `HUB_MAX_TARBALL_BYTES`
overrides the 10 MiB tool-package upload cap, and `PORT` sets the
listen port (default 3000). The optional `WORKFLOW_DEFAULT_*` variables
set the platform defaults for workflow lifetime, capacity retention and
the disconnect limit; see `docs/workflow-lifecycle-policy.md`.

`HUB_DATA_DIR` must be on a filesystem that supports file and directory
synchronization (`fsync`). The Hub syncs every object and ref of a
repository before it acknowledges a push or answers from one of its own
commits, so a filesystem that rejects a directory sync fails repository
creation, every received push and every Hub commit. On Linux a sync reaches
the disk. Under Bun on macOS it is a plain `fsync`, which does not flush the
drive's cache, so there a power loss can still lose a write the Hub
acknowledged.
