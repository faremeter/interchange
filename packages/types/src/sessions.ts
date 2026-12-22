import { type } from "arktype";

import "./doc-meta";

export const CreateSession = type({
  agentId: "string",
  "invokerCapabilities?": type({
    resource: "string",
    action: "string",
    "conditions?": "Record<string, unknown> | null",
  }).array(),
});

export const SessionResponse = type({
  id: "string",
  tenantId: "string",
  agentId: "string",
  principalId: "string",
  status: type("'idle' | 'ending' | 'ended'").describe(
    "Persisted lifecycle state of the session: `idle` (open, awaiting work), `ending` (teardown in progress), or `ended` (closed).",
  ),
  createdAt: "string",
  updatedAt: "string",
  "lastActivityAt?": "string | null",
});

// Runtime operational status of an active session. The harness retries
// internally and does not surface retry state to the hub, so the retry
// variant is omitted until the event protocol supports it.
export const SessionStatus = type({
  status: type("'idle' | 'busy' | 'waiting_approval'").describe(
    "Runtime operational state of an active session, distinct from its persisted lifecycle state: `idle` (ready), `busy` (processing a turn), or `waiting_approval` (blocked on an interactive approval before a tool call can proceed).",
  ),
});
export type SessionStatus = typeof SessionStatus.infer;

// The schema validates structure only: a required mimeType, a required
// string `data` carrying base64-encoded bytes, an optional name, and no
// other keys. base64 validity, the MIME allowlist, and size limits are
// enforced at the route boundary so it can emit ordered, per-index
// structured errors (malformed_base64, disallowed_mime_type, oversize_*)
// that an all-or-nothing schema validator cannot produce.
export const SendMessage = type({
  content: "string",
  "attachments?": type({
    mimeType: "string",
    data: "string",
    "name?": "string",
  })
    .onUndeclaredKey("reject")
    .array(),
});
export type SendMessage = typeof SendMessage.infer;

// A message the caller composed and signed with its own key. A workflow run
// must send this form: its key stays in its sidecar, so the hub cannot sign
// for it. The hub checks the routing headers and the signature, then relays
// the bytes it verified.
export const SignedSendMessage = type({
  rawMessage: type("string > 0").configure({
    doc: "A complete RFC 2822 conversation message, signed by the caller's own key and base64-encoded. From must be the caller's address and To the target run's address.",
  }),
  "content?": "never",
  "attachments?": "never",
});

// The body of a REST mail route: a message for the hub to sign, or one the
// caller signed. Each branch forbids the other branch's key, as
// `CredentialBinding` does, so a body that names both fails validation.
export const SendMailRequest = SendMessage.merge({
  "rawMessage?": "never",
}).or(SignedSendMessage);
export type SendMailRequest = typeof SendMailRequest.infer;

export const MailResponse = type({
  id: "string",
  sessionId: type("string").describe(
    "Internal session channel identifier, not a user-facing session resource.",
  ),
  runId: "string | null",
  direction: type("'inbound' | 'outbound'").describe(
    "Whether the message was sent to the agent (`inbound`) or emitted by the agent (`outbound`).",
  ),
  status: type("'pending' | 'delivered'").describe(
    "Delivery state of the mail: `pending` (accepted, not yet dispatched to the running agent) or `delivered`.",
  ),
  receivedAt: "string",
  from: type({
    name: "string | null",
    email: "string",
  }).array(),
  to: type({
    name: "string | null",
    email: "string",
  }).array(),
  subject: "string | null",
  sentAt: "string | null",
  bodyValues: "Record<string, unknown>",
  textBody: type({
    partId: "string",
    type: "string",
  }).array(),
  htmlBody: type({
    partId: "string",
    type: "string",
  }).array(),
  attachments: type({
    blobId: "string",
    name: "string | null",
    type: "string",
    size: "number",
  }).array(),
  headers: "Record<string, string>",
});
export type MailResponse = typeof MailResponse.infer;

// Structured attachment-rejection errors. Each variant carries a
// machine-actionable `code` plus the fields a client needs to locate and
// explain the rejection, alongside a human-readable `message`. The shared
// validator emits every variant but `invalid_encoding`, which only the
// mail tools produce; the mail routes return the union as their
// attachment 400 body and the mail tools return its `code` and `message`.
export const AttachmentError = type.or(
  {
    code: "'oversize_attachment'",
    message: "string",
    attachmentIndex: "number",
    byteLength: "number",
    limitBytes: "number",
  },
  {
    code: "'disallowed_mime_type'",
    message: "string",
    attachmentIndex: "number",
    mimeType: "string",
  },
  {
    code: "'invalid_attachment_name'",
    message: "string",
    attachmentIndex: "number",
  },
  {
    code: "'malformed_base64'",
    message: "string",
    attachmentIndex: "number",
  },
  {
    code: "'invalid_encoding'",
    message: "string",
    attachmentIndex: "number",
  },
  {
    code: "'oversize_total'",
    message: "string",
    totalBytes: "number",
    limitBytes: "number",
  },
  {
    code: "'too_many_attachments'",
    message: "string",
    count: "number",
    limit: "number",
  },
);
export type AttachmentError = typeof AttachmentError.infer;

export const AttachmentErrorResponse = type({ error: AttachmentError });
export type AttachmentErrorResponse = typeof AttachmentErrorResponse.infer;

export const InferenceTurnResponse = type({
  id: "string",
  sessionId: type("string").describe(
    "Internal session channel identifier, not a user-facing session resource.",
  ),
  runId: "string",
  model: "string",
  status: "'running' | 'completed' | 'failed'",
  startedAt: "string",
  endedAt: "string | null",
  parts: type({
    id: "string",
    type: "'text' | 'reasoning' | 'tool' | 'file' | 'error' | 'step-start' | 'step-finish' | 'snapshot' | 'patch'",
    "content?": "string | null",
    "metadata?": "Record<string, unknown> | null",
    ordinal: "number",
  }).array(),
});
export type InferenceTurnResponse = typeof InferenceTurnResponse.infer;
