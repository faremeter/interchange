# @intx/hub-app

The control-plane server process. Wires the control-plane packages
into a single Hono application and exports the Bun server that
operators run.

`src/index.ts` awaits `createHubServer` from `src/server.ts` and exports
its result. `createHubServer` opens the Postgres connection (`@intx/db`),
constructs the better-auth wrapper and grant store, generates the
hub's commit signing key, and builds the agent-repo, asset, and
session services from `@intx/hub-sessions`. It then assembles the
Hono app with `createApp` from `@intx/hub-api`, mounts the sidecar
WebSocket upgrade handler, and exports a Bun server object
(`fetch`, `websocket`, `port`) as the module default.

Run it under Bun. Startup requires `HUB_DATA_DIR` and three secrets:
`BETTER_AUTH_SECRET`, `CREDENTIAL_ENCRYPTION_KEY`, and
`PRINCIPAL_KEY_ENCRYPTION_KEY`. The hub refuses to start without them.
It reads Postgres connection settings from `DB_HOST`, `DB_PORT`, `DB_USER`,
`DB_PASSWORD`, and `DB_NAME`. Optional `PG_SCHEMA` pins a dedicated
schema (used by the integration-test harness), `HUB_MAX_TARBALL_BYTES`
overrides the 10 MiB tool-package upload cap, and `PORT` sets the
listen port (default 3000). `HUB_PROBE_TIMEOUT_MS` sets the time the
sidecar router waits for one workflow probe (default 60000).
`HUB_SIDECAR_WEBSOCKET_URL` sets the WebSocket URL that the hub gives to
sidecar provisioners and to each sidecar it registers (default `/api/sidecars/ws` at `HUB_API_ORIGIN`). The optional `WORKFLOW_DEFAULT_*` variables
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

The Hub stores most git objects as one file each, and nothing collects them,
so `HUB_DATA_DIR` uses an inode for every object a repository has received.
Watch inode use as well as free space; ext4 fixes the inode count when the
filesystem is made.

Back up `HUB_DATA_DIR` with a crash-consistent snapshot of the filesystem, or
with the Hub stopped. A copy taken file by file while the Hub runs is not a
consistent backup: each repository records under `.git/objects-checked/` the
ref tips whose objects the Hub has synced or checked, and such a copy can hold
a record without the objects it vouches for. A Hub that must start from one
anyway needs `.git/objects-checked/` removed from every repository first, so
it checks each ref whole again.

A restore by file copy, such as with `cp`, `rsync` or `tar`, leaves the copied
files in memory until the operating system writes them out, and the records
it copies tell the Hub they are synced, so the Hub does not sync them again.
Run `sync` once the copy finishes and before the Hub starts, or a power loss
soon after can lose restored objects that the Hub then builds on. A restore of
a filesystem snapshot needs no extra step.

The Hub builds a new repository in `.git-init` and renames it to `.git` once
it is durable. The next creation of the repository replaces a `.git-init` that
a crash left. One the Hub did not make fails that creation with
`.git-init exists and is not a repository that initRepo was building`, and
the Hub leaves it in place. Move it out of the repository directory, or remove
it, and the next request creates the repository.

An older Hub renamed pack indexes into place without syncing them, so a crash
can have torn one. The first receive, write or durable read of a repository
in a process moves the pack of each damaged index to `.git/damaged-packs/` and
removes the index. A pack whose own checksum matches is received again and
removed from there. Any other stays there, the objects only it held count as
missing until a sender resends them, as a sidecar does after its next push
fails as `missing_objects`, and every new process tries it again and logs that
it stays set aside. A pack whose logged reason is that it is torn can never be
received again: it is kept only for salvage by hand and can be removed at any
time. Remove any other one once `git fsck --connectivity-only` in the
repository reports no missing object, or once losing what only it held is
acceptable.
