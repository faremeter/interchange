import { type } from "arktype";

// ---------------------------------------------------------------------------
// Message Transport (MESSAGE.md § Transport Interface)
// ---------------------------------------------------------------------------

/**
 * Opaque reference to a message in a specific mailbox. Carries the IMAP UID
 * and the mailbox name. Passed to fetch, flag, and move operations without
 * requiring re-search.
 */
export type MessageRef = {
  uid: number;
  mailbox: string;
};

/**
 * Interchange payload types as defined in MESSAGE.md § Payload Types.
 * The type field in structured messages matches the Interchange-Type header.
 *
 * Exposed as both an arktype validator (for runtime validation at parse
 * boundaries and tool-argument schemas) and a derived TypeScript union.
 */
export const InterchangeType = type.enumerated(
  "conversation.message",
  "conversation.join",
  "conversation.leave",
  "offering.request",
  "offering.response",
  "offering.error",
  "offering.discover",
  "offering.catalog",
  "payment.required",
  "payment.receipt",
  "payment.verified",
  "approval.request",
  "approval.granted",
  "approval.denied",
  "system.health",
  "system.register",
  "system.deregister",
  "system.credential.refresh",
);
export type InterchangeType = typeof InterchangeType.infer;

const CONVERSATION_TYPES: ReadonlySet<InterchangeType> = new Set([
  "conversation.message",
  "conversation.join",
  "conversation.leave",
]);

/**
 * Membership is enumerated rather than derived from the `conversation.` name
 * prefix, so a member added to InterchangeType is not a conversation type until
 * it is listed in CONVERSATION_TYPES.
 */
export function isConversationType(value: InterchangeType): boolean {
  return CONVERSATION_TYPES.has(value);
}

/** Attachment for an outbound message. Content is raw bytes. */
export type MessageAttachment = {
  name: string;
  contentType: string;
  data: Uint8Array;
  /**
   * IMAP BODY section of this part, stamped by `extractAttachments` from
   * the parsed sibling numbering. Absent on outbound attachments.
   */
  part?: string;
};

/**
 * A message the harness submits for delivery via SMTP. The transport
 * assembles the PGP/MIME multipart structure, signs it with the agent's
 * CryptoProvider, and submits it.
 *
 * Conversation types (conversation.*) carry `content` as text/plain.
 * Structured types carry `payload` as application/vnd.interchange+json.
 * Providing both is an error.
 *
 * (MESSAGE.md § Transport Interface › Outbound)
 */
export type OutboundMessage = {
  to: string | string[];
  cc?: string | string[];
  subject?: string;

  type: InterchangeType;

  /** Plain text body — used when type is a conversation.* type. */
  content?: string;

  /** Structured JSON body — used when type is a non-conversation type. */
  payload?: Record<string, unknown>;

  /** Human-readable summary for structured messages (the text/plain part). */
  summary?: string;

  attachments?: MessageAttachment[];

  /** Message-ID of the message being replied to. */
  inReplyTo?: string;

  /**
   * The RFC 5322 References chain for a threaded reply: the parent's own
   * References plus the parent's Message-ID, in order. When present the
   * transport ships it verbatim (after appending `inReplyTo` if it is not
   * already the tail) rather than deriving a single-element `[inReplyTo]`
   * chain, so a reply carries the full conversational ancestry. Absent for a
   * non-reply or a reply whose parent could not be located.
   */
  references?: string[];

  /** Correlation ID linking this message to a pending async request. */
  correlationId?: string;

  /** Reactor session ID from the Interchange-Session-ID header. */
  sessionId?: string;

  /** Tenant ID for the Interchange-Tenant-ID header. */
  tenantId?: string;
};

/**
 * Receipt returned by `send()`. Contains the assigned Message-ID and
 * delivery status.
 *
 * (MESSAGE.md § Transport Interface › Outbound)
 */
export type SendReceipt = {
  messageId: string;
  status: "delivered" | "queued";
};

/**
 * Parsed headers from an inbound message. Field names follow RFC 5322 and
 * the Interchange-specific header conventions from MESSAGE.md § Headers.
 *
 * `from` is optional because a message can arrive carrying no originator at
 * all, and there is no string that honestly stands for one.
 */
export type MessageHeaders = {
  from?: string;
  to: string[];
  cc?: string[];
  date?: string;
  messageId?: string;
  inReplyTo?: string;
  references?: string[];
  subject?: string;
  listId?: string;

  interchangeType?: InterchangeType;
  interchangeCorrelationId?: string;
  interchangeTenantId?: string;
  interchangeAgentId?: string;
  interchangeSessionId?: string;
  interchangeOfferingId?: string;
  interchangeSchemaVersion?: string;

  traceparent?: string;
  tracestate?: string;
};

/**
 * Signature verification status of an inbound message.
 *
 * - `valid` — signature verified against the sender's public key
 * - `invalid` — signature check failed (tampering or wrong key)
 * - `unknown` — public key not available for verification
 * - `missing` — message was not signed
 *
 * (MESSAGE.md § Transport Interface › fetchFull)
 */
export const SignatureStatus = type.enumerated(
  "valid",
  "invalid",
  "unknown",
  "missing",
);
export type SignatureStatus = typeof SignatureStatus.infer;

/**
 * A parsed MIME part. `content` is the DECODED bytes in memory (the
 * transfer-encoding has already been undone). `filename` and `disposition` are
 * surfaced from the part's `Content-Disposition` / `Content-Type` so a consumer
 * can distinguish an inline part from a named attachment without re-parsing
 * headers.
 */
export type MessagePart = {
  contentType: string;
  content: Uint8Array;
  filename?: string;
  disposition?: "inline" | "attachment";
  /**
   * The Content-Transfer-Encoding the part declared. Not set for a decoded
   * mail part -- `content` is already decoded, so the wire encoding is spent
   * transport metadata.
   */
  encoding?: string;
};

/**
 * A single part of a persisted `Mail`. The bytes live in the durable store;
 * this descriptor carries the part's metadata plus an opaque, relocation-stable
 * `ref` a `MailPartReader` resolves to the part's bytes. Small UTF-8 text parts
 * also carry their decoded `text` inline so a selector can read them without
 * resolving.
 */
export type MailPart = {
  contentType: string;
  filename?: string;
  disposition?: "inline" | "attachment";
  ref: string;
  text?: string;
};

/**
 * The single, environment-agnostic interface for reading a persisted mail
 * part's bytes. Modeled on `BlobReader`: a consumer -- a workflow step, an
 * agent tool, the agent's content-block projection -- resolves a
 * `MailPart.ref` to its bytes without knowing or caring where the bytes live
 * (a committed file on the sidecar, a blob in a browser runtime). The `ref`
 * is opaque; the reader owns its scheme. Threaded to consumers through the
 * runtime so a browser runtime can supply its own implementation.
 */
export interface MailPartReader {
  /** Resolve a `MailPart.ref` to the part's decoded bytes. Throws if the ref
   * is unrecognized or its bytes are missing. */
  read(ref: string): Promise<Uint8Array>;
}

/**
 * A fully decoded mail message: every header (both the typed, ergonomic subset
 * and a raw catch-all with nothing dropped) plus the flat list of decoded leaf
 * parts. This is the lossless representation a deployed workflow receives as
 * its trigger input; a workflow programs against it directly (select headers,
 * walk parts, route on content type), and an agent step projects the parts into
 * model content blocks. It is JSON-safe: each part carries a `ref` (not raw
 * bytes), so binary content never enters the event log; the runtime resolves a
 * `ref` into a loadable `MessagePart` on demand.
 */
export type Mail = {
  headers: MessageHeaders;
  /** Every header, lowercased name to its ordered values; nothing dropped. */
  rawHeaders: Record<string, string[]>;
  parts: MailPart[];
  /**
   * The hub-verified sender address the mail arrived under, never taken
   * from its `From`. Absent for mail the hub recorded without one, so a
   * replayed trigger payload from such mail still validates.
   */
  authenticatedSender?: string;
};

const MailShape = type({
  // Require the recipient list a consumer dereferences unconditionally; other
  // header fields stay optional and are carried losslessly in `rawHeaders`.
  // `from` is optional here deliberately: a mail with no usable originator is
  // still mail, and requiring it makes `isMail` reject one.
  headers: {
    "from?": "string",
    to: "string[]",
  },
  rawHeaders: {
    "[string]": "string[]",
  },
  parts: type({
    contentType: "string",
    ref: "string",
    "filename?": "string",
    "disposition?": "'inline' | 'attachment'",
    "text?": "string",
  })
    .onUndeclaredKey("reject")
    .array(),
  "authenticatedSender?": "string",
}).onUndeclaredKey("reject");

/**
 * Narrow an opaque value (a workflow step input) to a `Mail`. Used at the
 * `agent.send` boundary to decide whether the input is a mail-derived message
 * whose parts must be projected into content blocks, or an arbitrary value
 * delivered as synthesized text. The strict undeclared-key rejection keeps an
 * arbitrary step value that merely carries a `parts` field from matching.
 */
export function isMail(value: unknown): value is Mail {
  return !(MailShape(value) instanceof type.errors);
}

/**
 * MIME tree metadata returned by `fetchStructure()`. Describes content types,
 * sizes, and dispositions without transferring content.
 *
 * (MESSAGE.md § Partial Fetch)
 */
export type BodyStructure = {
  contentType: string;
  size?: number;
  disposition?: string;
  parts?: BodyStructure[];
};

/**
 * A fully parsed inbound message including structured payload, headers,
 * attachments, and signature verification status.
 *
 * (MESSAGE.md § Transport Interface › fetchFull)
 */
export type InboundMessage = {
  ref: MessageRef;
  headers: MessageHeaders;
  flags: string[];

  /** Plain text body for conversation.* types. */
  content?: string;

  /** Parsed JSON payload for structured types. */
  payload?: {
    type: InterchangeType;
    version: string;
    body: Record<string, unknown>;
  };

  attachments?: MessageAttachment[];
  signatureStatus: SignatureStatus;

  /**
   * The hub-verified sender address, never taken from the message's own
   * `From`. Absent when the receiver has none for the message.
   */
  authenticatedSender?: string;
};

/**
 * IMAP mailbox descriptor.
 *
 * (MESSAGE.md § Inbox Management)
 */
export type Mailbox = {
  name: string;
  role?: string;
  delimiter?: string;
};

/**
 * Current status of an IMAP mailbox, including QRESYNC identifiers.
 *
 * (MESSAGE.md § Inbox Management)
 */
export type MailboxStatus = {
  total: number;
  unseen: number;
  recent: number;
  uidNext: number;
  uidValidity: number;
  highestModSeq: number;
};

/**
 * Structured IMAP search query. Maps the IMAP SEARCH grammar to a typed
 * object. Supports recursive boolean composition via `and`, `or`, `not`.
 *
 * (MESSAGE.md § Search)
 */
export type SearchQuery = {
  from?: string;
  to?: string;
  cc?: string;
  bcc?: string;
  header?: { field: string; contains: string };
  before?: Date;
  after?: Date;
  on?: Date;
  sentBefore?: Date;
  sentAfter?: Date;
  sentOn?: Date;
  hasFlags?: string[];
  missingFlags?: string[];
  body?: string;
  text?: string;
  largerThan?: number;
  smallerThan?: number;
  and?: SearchQuery[];
  or?: SearchQuery[];
  not?: SearchQuery;
};

/**
 * A thread node returned by `thread()`. Carries a message reference and
 * child threads representing replies. Implements the RFC 5256 REFERENCES
 * threading algorithm.
 *
 * (MESSAGE.md § Thread Retrieval)
 */
export type Thread = {
  ref: MessageRef;
  children: Thread[];
};

/**
 * QRESYNC state the harness provides when reconnecting to the transport.
 *
 * (MESSAGE.md § Synchronization)
 */
export type SyncState = {
  uidValidity: number;
  uidNext: number;
  highestModSeq: number;
  knownUids?: number[];
};

/**
 * Result of a QRESYNC-style sync operation.
 *
 * (MESSAGE.md § Synchronization)
 */
export type SyncResult = {
  vanished: number[];
  changed: { uid: number; flags: string[] }[];
  newMessages: MessageRef[];
  fullResyncRequired: boolean;
};

/**
 * Distribution list metadata returned by `createList()`.
 *
 * (MESSAGE.md § Message Topologies)
 */
export type ListInfo = {
  address: string;
  name: string;
  memberCount: number;
  createdAt: string;
};

/**
 * Event emitted by the mailbox watcher callback. Corresponds to IMAP IDLE
 * notifications.
 *
 * (MESSAGE.md § Real-Time Notification)
 */
export type MailboxEvent =
  | { type: "exists"; uid: number; headers: MessageHeaders }
  | { type: "flagsChanged"; uid: number; flags: string[] }
  | { type: "expunged"; uid: number };

/** Unsubscribe function returned by `watch()`. */
export type Unsubscribe = () => void;

/**
 * The message transport interface. Abstracts SMTP and IMAP behind a
 * TypeScript API. Implementations range from real SMTP/IMAP servers to
 * in-process stubs that route messages through memory.
 *
 * All long-running operations accept an AbortSignal for cooperative
 * cancellation.
 *
 * (MESSAGE.md § Transport Interface)
 */
export interface MessageTransport {
  // --- Outbound ---

  /** Compose, sign, and deliver a message via SMTP. */
  send(message: OutboundMessage, signal?: AbortSignal): Promise<SendReceipt>;

  /** Append a raw message to a mailbox (IMAP APPEND). */
  append(
    mailbox: string,
    message: InboundMessage,
    flags?: string[],
    signal?: AbortSignal,
  ): Promise<MessageRef>;

  // --- Mailbox management ---

  listMailboxes(signal?: AbortSignal): Promise<Mailbox[]>;
  createMailbox(name: string, signal?: AbortSignal): Promise<Mailbox>;
  deleteMailbox(name: string, signal?: AbortSignal): Promise<void>;
  getMailboxStatus(name: string, signal?: AbortSignal): Promise<MailboxStatus>;

  // --- Message search and retrieval ---

  search(
    mailbox: string,
    query: SearchQuery,
    signal?: AbortSignal,
  ): Promise<MessageRef[]>;

  thread(
    mailbox: string,
    algorithm: "references" | "orderedsubject",
    query?: SearchQuery,
    signal?: AbortSignal,
  ): Promise<Thread[]>;

  fetchHeaders(ref: MessageRef, signal?: AbortSignal): Promise<MessageHeaders>;
  fetchStructure(ref: MessageRef, signal?: AbortSignal): Promise<BodyStructure>;
  fetchPart(
    ref: MessageRef,
    partPath: string,
    signal?: AbortSignal,
  ): Promise<MessagePart>;
  fetchFull(ref: MessageRef, signal?: AbortSignal): Promise<InboundMessage>;

  // --- Flag management ---

  setFlags(
    ref: MessageRef,
    flags: string[],
    signal?: AbortSignal,
  ): Promise<void>;

  clearFlags(
    ref: MessageRef,
    flags: string[],
    signal?: AbortSignal,
  ): Promise<void>;

  // --- Message organization ---

  move(ref: MessageRef, toMailbox: string, signal?: AbortSignal): Promise<void>;

  copy(ref: MessageRef, toMailbox: string, signal?: AbortSignal): Promise<void>;

  /**
   * Permanently remove every `\Deleted` message from the mailbox. Returns the
   * uids that were expunged, so a caller can report how many messages it
   * consumed and which ones.
   */
  expunge(
    mailbox: string,
    signal?: AbortSignal,
  ): Promise<{ expungedUids: number[] }>;

  // --- Real-time notification ---

  /**
   * Monitor a mailbox for new messages and flag changes (IMAP IDLE).
   * The promise resolves once the watch is accepted. Callers await it
   * before relying on the callback, and a refusal rejects with the
   * transport's condition. The unsubscribe function stays synchronous.
   */
  watch(
    mailbox: string,
    callback: (event: MailboxEvent) => void,
  ): Promise<Unsubscribe>;

  // --- Synchronization ---

  /** Efficient reconnection using QRESYNC semantics. */
  sync(
    mailbox: string,
    knownState: SyncState,
    signal?: AbortSignal,
  ): Promise<SyncResult>;

  // --- Distribution lists ---

  createList(
    address: string,
    name: string,
    signal?: AbortSignal,
  ): Promise<ListInfo>;

  listMembers(address: string, signal?: AbortSignal): Promise<string[]>;

  subscribe(
    listAddress: string,
    subscriberAddress: string,
    signal?: AbortSignal,
  ): Promise<void>;

  unsubscribe(
    listAddress: string,
    subscriberAddress: string,
    signal?: AbortSignal,
  ): Promise<void>;
}

/**
 * The condition a `MessageTransport` operation failed under. A transport that
 * grows a condition this union does not carry takes its name from RFC 5530 § 3
 * rather than coining one.
 *
 * https://www.rfc-editor.org/rfc/rfc5530.html
 */
export const MessageTransportCondition = type(
  "'NONEXISTENT' | 'CANNOT' | 'SERVERBUG'",
);
export type MessageTransportCondition = typeof MessageTransportCondition.infer;

export class MessageTransportError extends Error {
  readonly condition: MessageTransportCondition;

  constructor(condition: MessageTransportCondition, message: string) {
    super(message);
    this.name = "MessageTransportError";
    this.condition = condition;
  }
}

/**
 * `instanceof` is not usable for this: a workflow bundle inlines its workspace
 * imports, so a consumer loaded from one holds its own copy of the class above
 * and answers false against an error the host's copy constructed.
 */
export function isMessageTransportError(
  value: unknown,
): value is Error & { readonly condition: MessageTransportCondition } {
  if (!(value instanceof Error)) return false;
  if (!("condition" in value)) return false;
  return MessageTransportCondition.allows(value.condition);
}
