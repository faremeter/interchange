# @intx/tools-lsp

LSP-backed tool plugin for the agent harness. Spawns language servers
in the agent's working directory (over JSON-RPC via
`vscode-jsonrpc`), exposes them as a single `lsp` tool the agent can
call, and installs middleware that ensures `write` and `edit` actions
on `@intx/tools-posix` keep the LSP's in-memory document state in
sync with what the agent wrote to disk.

Composes with `@intx/tools-posix`. `apps/sidecar` and the
`coding-agent` example consume both together.

`createLSPPlugin` returns a `ToolPlugin`. It is installed by
passing it to `createPosixTools` as a `plugins[]` entry; the posix
tool runner mounts the `lsp` tool and threads the LSP middleware
into its `write` and `edit` paths.

```ts
import { createPosixTools } from "@intx/tools-posix";
import { createLSPPlugin } from "@intx/tools-lsp";

const cwd = "/path/to/workspace";

const tools = createPosixTools({
  cwd,
  plugins: [createLSPPlugin({ cwd, minSeverity: 2 })],
});
```

## Sidecar bundle

The `@intx/tools-lsp/sidecar-bundle` entry exports `lsp`, a
`definePlugin` factory with the id `@intx/tools-lsp/sidecar-bundle`.
The workflow child puts the plugin it builds in `env.plugins`, and the
`@intx/tools-posix` sidecar bundle passes it to `createPosixTools`. The
plugin declares the `lsp` tool so that the deploy-time capability walk
can authorize it without a start of the language server. The workflow
child imports this entry from the compiled tool package; see
[Tool packages](../../docs/PUBLISHING.md#tool-packages).
