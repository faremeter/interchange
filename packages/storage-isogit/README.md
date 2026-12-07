# @intx/storage-isogit

Isomorphic-git backed implementation of `ContextStore` and
`AuditStore`. Each agent gets its own git repository in the host filesystem;
inference state lives on a working branch, and tool-authorization audit
records live under `state/audit/`.

Consumed by `@intx/agent` and `@intx/workflow-host` for a step's
persistence, and by `@intx/hub-sessions` and `@intx/hub-agent` for the pack
helpers that move repositories between the hub and the sidecar.

```ts
import { createIsogitStore } from "@intx/storage-isogit/node";

const store = await createIsogitStore("./tmp/agent-repo", signer);

// store implements both ContextStore and AuditStore -- hand it to
// the inference and tool layers as appropriate.
```

Node and Bun consumers use the `/node` entry point above. The package root is
runtime-neutral and exports `createIsogitStorage(runtime)` for hosts that
provide their own filesystem:

```ts
import type { FsClient } from "isomorphic-git";
import { createIsogitStorage } from "@intx/storage-isogit";

type StorageRuntime = {
  fs: FsClient;
  rename(oldPath: string, newPath: string): Promise<void>;
  removeTree?: (path: string, options: { force: boolean }) => Promise<void>;
  path: {
    dirname(filepath: string): string;
    join(...parts: string[]): string;
    relative(from: string, to: string): string;
    resolve(filepath: string): string;
  };
  flush?: () => Promise<void>;
  sync?: (path: string) => Promise<void>;
  writeFileDurable?: (
    path: string,
    data: string | Uint8Array,
    options: { mode: number },
  ) => Promise<void>;
};
```

A host over `/`-separated virtual paths can pass `posixStoragePath`, exported
from the package root, as `path`.

The storage layer derives its other filesystem operations from `FsClient`,
including recursive directory creation and removal, existence checks, and
UTF-8 text reads. `rename` remains explicit because packs, loose objects, refs
and new repositories are published by an atomic rename. A runtime may
implement `removeTree` to remove a tree in one call, as Node's does with its
recursive `rm`; without it a recursive removal walks the tree through `fs`, so
a client whose `fs` happens to carry an `rm` of its own never has it called.
Every recursive removal goes to `removeTree`, so its `path` can also name a
plain file or a symlink, which it removes without following the link. A
backend that buffers writes, such as the browser one, implements `flush` to
hand them to its storage at each completed mutation boundary. A flush that
fails must keep the writes it did not hand over, so the next one that succeeds
hands them over: the store takes what it reads as held once such a flush
returns. A runtime is the identity of its storage: what this package records
about a storage, such as which paths it has synced, it keeps per runtime
object, so every store over one storage must get the same runtime.
`createNodeStorageRuntime` returns the same one each time. A backend whose
writes reach the disk only once a file or directory is synced, such as a POSIX
filesystem, must implement `sync` to make one path's contents or entries
durable. A pack publish, `writeRefDurably`, `createDurableObjectWrites` and
`initRepo` sync each file before they rename it into place and each directory
after an entry lands in it; the agent store's own commits rely on `flush`
alone. `initRepo` syncs the directories up to and including its `durableRoot`,
and the one that holds `durableRoot`, which need not be readable, only when it
makes `durableRoot`. A caller whose other writes can make `durableRoot` first
calls `makeDurableRoot` before them, which makes a `durableRoot` that does not
exist yet and syncs it with the directory that holds it. A pack publish and
`createDurableObjectWrites` also sync an object they keep because the
repository holds it already, its loose file or the pack and index that hold it,
since a writer that did not sync can have left it, unless the caller names it
as on disk. A runtime without `sync` skips those steps. The Node runtime from
`/node` implements it with `FileHandle.sync()`, which Node makes an
`F_FULLFSYNC` on macOS but Bun makes a plain `fsync` there, one that does not
flush the drive's cache; on Linux both reach the disk. `syncObjectsAndRefs`
syncs what a repository already holds, skipping what this process has synced
since; a caller runs it before it answers from a ref that an earlier process or
a failed write may have left unsynced. It syncs directory entries and ref
files, not object contents, so a repository that a store which did not sync
wrote needs `syncRepositoryDurably` once first. The record of what this process
has synced covers the 65536 repositories used most recently; a repository past
that has every object directory and ref synced again at its next write. A
warning reports the drops while they go on, at most once a minute.

A runtime's `sync` rejects with an `ENOENT` error when nothing is at `path`.
The normalized runtime's `syncRemovedPath` relies on that to make a removal
durable: it syncs the nearest directory that survived the removal, and does
nothing on a runtime without `sync`. A parent directory to sync comes from
`path.dirname`, which keeps `..` so the runtime finds the parent the way it
found the file, even through a symlink.

The normalized runtime's `writeFileDurable` writes a file and syncs it before
it resolves. A runtime that offers its own runs it instead: the Node runtime
fsyncs through the handle that wrote the file, so a creation mode that denies
reopening it, such as `0o000`, still works.

`writeFileAtomicDurable` replaces a file through a temp file written with
`writeFileDurable` and a rename, then syncs the directory and flushes. A
failed directory sync or flush fails the write with
`UncertainFileReplacementError`, since readers already see the new file.
`removeFileAtomicDurable` fails a removal whose sync or flush fails with
`UncertainFileRemovalError`, and one that failed after the file left view
too, as a runtime that drops the entry before a later step fails can leave
it. Code outside this package that must make a write durable before it acts
on it syncs the paths it wrote and then flushes the runtime.

Audit and error record paths are append-only. Repeating a byte-identical
record is an idempotent retry, including after an uncertain persistence
failure; reusing the same path for different content is rejected.

Conversation checkpoints stage the context files and tool-output directory
in one Git index update. Tool-output files are processed sequentially; every
output is re-read, hashed, and compressed on each checkpoint. Spills and
checkpoints fail when tool-output is a symlink or a file rather than a
directory, and a checkpoint fails when the directory cannot be listed.

Browsers can use the included LightningFS IndexedDB adapter:

```ts
import { createBrowserIsogitStorage } from "@intx/storage-isogit/browser";

const storage = createBrowserIsogitStorage("agent-storage");
const store = await storage.createIsogitStore("/agents/example");
```

The browser adapter supplies isomorphic-git's Buffer compatibility, atomic
rename, POSIX path operations, and IndexedDB-backed file storage. Each call to
`createBrowserIsogitStorage(name)` claims a fresh volume and clears any prior
contents for that name. Call it exactly once per name during a page or worker
lifetime, then pass the returned storage object to every consumer. Reusing the
same name from another factory call, bundle, tab, or worker is unsupported and
may clear active data.

Browser storage is intentionally disposable: a page reload, tab close, or
worker restart ends the logical session, and the next owner starts from an
empty volume instead of attempting recovery. `flush()` writes the current
filesystem state to IndexedDB, but does not promise that state will survive a
new owner. IndexedDB is the storage medium, not a restart-persistence
guarantee. Use absolute repository paths; relative browser paths resolve from
`/`. Applications that require restart persistence must inject a durable
runtime through the package root and own that runtime's recovery guarantees.

Tests use `createRootedStorageRuntime(root)` from
`@intx/storage-isogit/testing`, a runtime that keeps its paths under `root` on
the host disk, to check that a consumer reaches its repositories only through
the runtime.

The pack-send and pack-receive helpers (`createDeployPack`,
`createNegotiatedPack`, `stagePack`) produce
and consume the wire bytes that `@intx/pack-transport` chunks
across the WebSocket. A `CommitSigner` is optional; when a consumer passes
one, every commit is signed. Nothing verifies those signatures at runtime.

`stagePack` writes and indexes a received pack outside `objects/pack/` and
returns a handle. The handle's `fs` reads the staged objects, so a receiver
validates the pack before it publishes it and discards one that fails. A pack
that a later check of the caller's rejects after the publish keeps its objects.
Publishing writes each object as a loose object rather than adding a pack,
so a read does not slow down as a repository takes more pushes. An object the
repository holds loose is not written again. Nor is one of its packs' objects
when the incoming pack has 100 objects or more, such as a full resend; a
smaller pack writes such an object loose again, which costs less than reading
every pack index. A pack that brings 100 or more objects the repository does
not hold is moved into `objects/pack/` instead while the repository holds
fewer than 8 packs, since a synced file per object costs more than one more
pack. Nothing repacks, so in a repository this store started the cap bounds
what a read searches; one an older store wrote keeps the packs it has. A crash
can leave a staged pack behind, which no reader scans; it stays until a caller
runs `removeStagedPacks`. `repairDamagedPacks` moves each pack whose index is
damaged out of `objects/pack/` and removes the index, since isomorphic-git
throws at such an index on every read that reaches it, and receives again each
pack whose own checksum matches; a pack torn too stays in
`.git/damaged-packs/`. The hub's repo store
runs both before the first receive, write or durable read of a repository in
each process.
