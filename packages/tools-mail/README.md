# @intx/tools-mail

Mail tool runner for the agent harness. Exposes `mail_send`,
`mail_reply`, `mail_search`, `mail_read`, `mail_wait`, `mail_flag`,
and `mail_expunge` against the `MessageTransport` resolved from the
harness's `RuntimeCapabilities` registry. `mail_flag` sets or clears
IMAP flags on a message, and `mail_expunge` removes every INBOX
message flagged `\Deleted`.

Consumed by `apps/sidecar` and the demo examples; the harness
package's `defineMailTools` wraps this runner as an
`AnnotatedToolFactory` so the agent's `resolveTools` aggregates
its definitions alongside other bundles.

```ts
import { createMailTools } from "@intx/tools-mail";
import { defineMailTools } from "@intx/harness";

const mailTools = createMailTools({ capabilities });
const mailFactory = defineMailTools(
  () => mailTools,
  mailTools.definitions.map((def) => ({ name: def.name })),
);
const def = defineAgent({ ..., tools: [mailFactory, posixFactory] });
```

The transport is resolved once at handler-init and held for the
deploy lifetime; the handlers do not re-consult capabilities on
each call.

## Sidecar bundle

The `@intx/tools-mail/sidecar-bundle` entry exports `mail`, a
`defineTool` factory with the id `@intx/tools-mail/sidecar-bundle`. A
workflow agent lists it in its tool factories. The factory declares
`capabilities` and `address` in `requires`, but it reads only
`env.capabilities`. It passes that value to `createMailTools` to build
the runner. The workflow child imports this entry from the compiled
tool package; see
[Tool packages](../../docs/PUBLISHING.md#tool-packages).

## Attachments

`mail_send` and `mail_reply` take an optional `attachments` array of
`{ name, contentType, content, encoding? }` on conversation messages.
`content` is plain text for text-like content types and base64 for
everything else; `encoding` (`"utf-8"` or `"base64"`) overrides that
default, except that a type which is not text-like must be base64. Attachments are validated with `validateAttachments` from
`@intx/types` (allowlist, filename, count, and size limits) before the
message is sent. `mail_read` surfaces received attachments as
`{ name, contentType, size, part }` in its `"full"` and `"payload"`
responses; a follow-up `mail_read` with that `part` path returns the
attachment as text (`encoding: "utf-8"`) for text-like types whose
bytes are valid UTF-8 and as base64 (`encoding: "base64"`) otherwise.
`part` is the parsed IMAP sibling path stamped from the message (the
same numbering `fetchPart` uses), not `1.${attachmentIndex+2}`. Writer-
shaped conversation mail still starts attachments at `1.2`; extra inline
siblings (for example `text/html`) shift later files. A follow-up
`mail_read` of a `multipart/*` part returns `invalid_part`. For mail
Interchange assembles itself, path `1.1` is the text body and stays
fetchable; another producer may nest a `multipart/alternative` there,
and then `1.1` is refused too. The tool does not refuse the string
`"1"` before fetching.
