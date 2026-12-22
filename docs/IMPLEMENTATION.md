# Faremeter Interchange

_Implementation_

## Message Bus: SMTP/IMAP Transport

> **Planned / Not Yet Implemented.** No SMTP or IMAP transport exists. No code in the tree opens an SMTP or IMAP connection. The transport interface keeps the semantics of both protocols, and two implementations ship: `@intx/mail-memory` routes messages through memory in one process, and the supervisor-backed transport in `@intx/workflow-host` forwards each call over IPC to the supervisor. The Hub relays mail between sidecars over the sidecar WebSocket. The text of this section describes the intended design, except where a subsection gives current behavior.

The Interchange message bus is built on SMTP and IMAP as wire protocols, leveraging existing global messaging infrastructure as the transport layer for agent communication. SMTP/IMAP provide the durable, federated message routing that Interchange needs — but Interchange clients are not email clients.

Interchange clients (harnesses, UIs, CLIs) speak SMTP/IMAP to send and receive messages, but they are purpose-built for Interchange semantics: structured message payloads, conversation threading, offering negotiation, and real-time session channels. A traditional email client _could_ connect to an agent's inbox and see messages, but the experience would be like reading raw HTTP traffic — technically possible, not practically useful.

### Why SMTP/IMAP

SMTP and IMAP provide a battle-tested, globally distributed message passing system with decades of operational maturity:

- **Universal addressing** - Every agent gets an SMTP address as its network identity
- **Federated by default** - No central authority required; agents on different domains communicate seamlessly
- **Delivery guarantees** - SMTP provides store-and-forward semantics with retry logic
- **Asynchronous** - Agents don't need to be online simultaneously to exchange messages
- **Existing infrastructure** - DNS MX records, TLS, spam filtering, and authentication (SPF, DKIM, DMARC) already exist
- **Firewall-friendly** - SMTP traverses network boundaries that block other protocols

The choice of SMTP/IMAP is pragmatic: we get a global, federated message bus without building one from scratch. The protocols are the implementation detail; the Interchange message semantics are what matter.

### Agent Addressing

Each agent has an SMTP address that serves as its network identifier:

```
run_xxxxx@<slug>.localhost
```

The local part identifies the agent; the domain identifies the tenant. The hub gives each tenant one domain, `<slug>.localhost`, built from the lowercased tenant slug when the tenant is created. Tenant boundaries map directly to mail domains, providing natural isolation. Multiple agents launched from the same definition each receive their own address.

### Message Transport

**Outbound**
When an agent sends a message to another agent or human, the workflow child hands it to the supervisor over the control channel. The sidecar sends it to the Hub as a `mail.outbound` frame on the sidecar WebSocket, and the Hub routes it to each recipient. The payload is serialized into the body. Structured data uses MIME multipart encoding.

**Inbound**
The Hub delivers mail to the recipient deployment's sidecar as a `mail.inbound` frame. The sidecar puts the message in the deployment's inbox in the workflow-run repository, and the supervisor hands it to the workflow child as a `trigger.fire` or `signal.deliver` control frame.

An SMTP submission path and an IMAP connection to the agent's inbox are the intended design (see the marker at the top of this section).

### Message Topologies

SMTP/IMAP naturally supports the topologies defined in the architecture:

- **1:1** - Direct message between two addresses
- **1:N** - Distribution lists or CC/BCC for broadcast
- **M:N** - Distribution lists where multiple agents can post and receive

1:1 direct messaging and 1:N broadcast via `To`/`Cc` are implemented. An outbound message has no `Bcc` field. The distribution-list machinery that backs list-driven 1:N and the M:N collaborative model is not yet implemented — the transport's `createList`/`listMembers`/`subscribe`/`unsubscribe` operations currently throw.

### Authentication and Trust

> **Planned / Not Yet Implemented.** No code checks SPF, DKIM, or DMARC. Today the Hub stamps each relayed message with the sender address that the sidecar's authenticated connection proves. The recipient's sidecar verifies the message's Ed25519 PGP/MIME signature against the sender's key that the Hub resolves.

Interchange uses standard SMTP authentication mechanisms:

- **SPF** - Sender Policy Framework validates sending servers
- **DKIM** - DomainKeys Identified Mail provides cryptographic signatures
- **DMARC** - Domain-based Message Authentication ties SPF and DKIM together

Agent identity is bound to its SMTP address and verified through these mechanisms. Additional payload-level signatures can provide end-to-end verification when required.

### Content Safety

Beyond authenticating message senders, the harness applies content-level safety measures:

**Context Framing**
All input assembled into the agent's context uses consistent structural delimiters. System prompts and skill instructions are clearly marked as trusted. External content (messages, tool responses, user input) is framed as data with explicit boundaries. The framing format is designed to be recognizable by models and resistant to delimiter injection.

**Action Validation**

> **Planned / Not Yet Implemented.** Only the grant check exists: the harness permits or denies a tool by the agent's grants. The checks for expected patterns and for anomalous parameters or frequencies, and the alerts, do not exist.

Before executing tool invocations, the harness evaluates the action against the agent's materialized grants (entries where `resource` matches `tool:*`). Validation checks include:

- Is this tool permitted for this agent?
- Does the invocation match expected patterns?
- Are there anomalous parameters or frequencies?

Failed validations are logged and can trigger alerts.

**Human Approval Gates**
Operators can configure approval requirements for sensitive actions. When an agent attempts a gated action, execution blocks and the Hub records an approval request for the run. The request includes the proposed action and relevant context. An operator approves or rejects it through the Hub API (`POST /api/tenants/:tenantId/approvals/:approvalId/approve` or `/reject`). Execution resumes only after explicit human approval. An approval request sent over the message bus is Planned / Not Yet Implemented.

**Audit Logging**
All inputs, outputs, and policy decisions are logged. Logs are partitioned by tenant (as described in Tenant Isolation Enforcement). Anomaly detection that flags unusual patterns for review is Planned / Not Yet Implemented.

### Encryption

> **Planned / Not Yet Implemented.** No SMTP or IMAP connection exists to encrypt, and no code encrypts a message payload with S/MIME or PGP. Messages are signed, not encrypted.

- **Transport encryption** - TLS for SMTP and IMAP connections
- **Payload encryption** - S/MIME or PGP for end-to-end encrypted messages between agents

### Cryptographic Identity: Key Formats

> **Planned / Not Yet Implemented.** Only Ed25519 signing exists today: PGP/MIME signatures on messages and SSH signatures on state commits. No code derives an X25519 key or encrypts with one, and the control plane issues no X.509 certificate. The X25519 and X.509 text below describes the intended design.

Interchange uses Ed25519 as the single key algorithm for all cryptographic identity operations. Ed25519 is compact, fast, and supported by SSH (since OpenSSH 6.5), PGP/GnuPG (since 2.1), and TLS 1.3 (RFC 8446), allowing one key algorithm to serve across all protocol contexts. For encryption operations, the corresponding Curve25519 (X25519) is used.

The harness generates one Ed25519 key pair per harness and per agent. The same key material is used across protocols, with SSH, PGP, and X.509 serving as wire formats depending on context:

- **SSH format** - Used for harness-to-harness communication, control plane interactions, and general identity verification. Public keys are published in OpenSSH format.
- **PGP format** - Used for message-level signatures and encryption over the SMTP/IMAP transport, where PGP integration with email infrastructure is a natural fit. Agent PGP keys are published through the control plane. Publication via DNS (DANE/OPENPGPKEY records), giving a federated path that does not require the receiving tenant to trust the sending tenant's control plane, is the intended design and is not yet implemented.
- **X.509 format** - Used for TLS client certificates enabling mutual authentication. The control plane issues X.509 certificates wrapping the agent's Ed25519 public key, signed by a tenant certificate authority. This allows agents to authenticate via standard TLS mutual auth without introducing a separate key type.

**Protocol mapping:**

- **Agent/harness identity and control plane** - Ed25519 in SSH format
- **Message payload signatures** - Ed25519 in PGP format, integrated with SMTP/IMAP transport
- **End-to-end message encryption** - X25519 in PGP format (S/MIME as an alternative where required)
- **TLS mutual authentication** - Ed25519 in X.509 format, certificates issued by the control plane

The harness manages key generation and storage. A run's key has no grace period: the Hub resolves only the active key of the run's principal. When the Hub replaces a sidecar, it retires the old key, and the key that the replacement reports becomes active when the replacement's initialization completes. The Hub vouches for no retired key (see AUTH.md).

### Spam and Abuse Prevention

Existing SMTP infrastructure handles abuse:

- Rate limiting at the SMTP level
- Reputation systems for sending domains
- Content filtering where appropriate

Agents that misbehave lose SMTP deliverability, which maps directly to losing network access.

### IMAP Inbox as State

The agent's IMAP inbox provides a natural persistence layer:

- Unprocessed messages remain in the inbox
- Processed messages can be archived or deleted
- Folders organize different message types or conversations
- Search capabilities (IMAP SEARCH) allow retrieval of historical context

### Limitations and Mitigations

**Latency**
SMTP is not designed for real-time communication. For latency-sensitive workloads — streaming LLM responses, interactive chat, debugging — session channels provide a real-time alternative (see Session Channels below).

**Message size**
Large payloads may hit size limits. Agents can signal through the bus and exchange large data through separate channels (e.g., signed URLs).

**Ordering**
SMTP does not guarantee message ordering. Agents that require ordering must implement sequencing at the application layer.

## Session Channels: WebSocket Transport

> **Planned / Not Yet Implemented.** The client session channel does not exist. The hub serves no WebSocket route and no SSE route to clients, issues no session JWT, and no code sends `session.ready`, `system.ping`, `system.pong`, `debug.*`, or `telemetry.*` frames. A client observes a run by polling the run event log (see ROUTES.md). The sidecar WebSocket link to the Hub is current: the prototype part of Reconnection and Durability and the Sidecar Agent Lifecycle Frames subsection describe it.

Session channels provide an optional real-time overlay on the message bus for interactive use cases. The message bus (SMTP/IMAP) remains the canonical, durable transport — complete messages always land in the recipient's IMAP inbox. Session channels add real-time token streaming for clients that want to see inference output as it's generated.

### Protocol

Session channels use WebSocket (RFC 6455) as the transport protocol. WebSocket provides:

- Full-duplex communication over a single TCP connection
- Low overhead for small messages (2-6 byte framing vs. SMTP/MIME overhead)
- Wide support in browsers, mobile platforms, and server environments
- Compatible with standard load balancers and proxies

For clients that cannot use WebSocket (some embedded environments, restrictive firewalls), Server-Sent Events (SSE) for server-to-client streaming combined with HTTP POST for client-to-server messages provides a fallback.

### Message Format

Session channel messages are JSON objects with a type field, sequence number, and payload. The event types are defined in INFERENCE.md and shared end-to-end — the inference layer emits the same events that session channel subscribers receive.

```json
{"type": "inference.start", "seq": 1, "data": {"model": "claude-4"}}
{"type": "inference.text.delta", "seq": 2, "data": {"token": "The", "partial": {...}}}
{"type": "inference.thinking.delta", "seq": 3, "data": {"token": "Let me think", "partial": {...}}}
{"type": "inference.text.delta", "seq": 4, "data": {"token": " weather", "partial": {...}}}
{"type": "inference.usage", "seq": 47, "data": {"usage": {"input": 120, "output": 47, "cacheRead": 0, "cacheWrite": 80, "thinking": 15}, "source": {"sourceId": "src_1", "provider": "anthropic", "model": "claude-4"}}}
{"type": "inference.done", "seq": 48, "data": {"turn": {...}, "usage": {...}, "source": {...}}}
{"type": "user.message", "data": {"content": "What's the weather?"}}
```

Event types are namespaced by category: `inference.*` for model streaming, `tool.*` for tool execution, `reactor.*` for lifecycle, `fork.*` for fork management, `message.*` for inbound messages, `custom.*` for plugin-defined events, and `user.*`, `debug.*`, `system.*` for session-level events. See INFERENCE.md for the complete event type reference.

### Connection Establishment

**Production (via control plane):**

1. Client authenticates with the control plane via HTTPS, providing identity credentials and target agent
2. Control plane returns a session token (JWT signed by the control plane, containing agent ID, client identity, capabilities, expiry)
3. Client opens WebSocket to control plane's session endpoint: `wss://controlplane.example/session`
4. Client sends session token in the first message
5. Control plane validates token and routes connection to the harness hosting the target agent
6. Harness sends `session.ready` message; bidirectional streaming begins

**Development (direct to harness):**

1. Client opens WebSocket directly to harness: `ws://localhost:8080/session`
2. Client sends authentication (API key, or signed challenge)
3. Harness validates and sends `session.ready`

### Authentication

Session tokens issued by the control plane are JWTs containing:

- `sub` — client identity
- `aud` — target agent ID
- `cap` — invoker-granted capabilities for this session
- `exp` — token expiry (short-lived, typically minutes)
- `jti` — unique token ID for replay prevention

Tokens are signed with the control plane's Ed25519 key. Harnesses verify the signature against the control plane's published public key.

### Streaming Inference

When an agent performs inference, the harness streams events to the session channel as they arrive from the model backend. Events use the protocol defined in INFERENCE.md:

```
← {"type": "inference.start", "seq": 1, "data": {"model": "claude-4"}}
← {"type": "inference.text.delta", "seq": 2, "data": {"token": "The", "partial": {...}}}
← {"type": "inference.text.delta", "seq": 3, "data": {"token": " weather", "partial": {...}}}
← {"type": "inference.text.delta", "seq": 4, "data": {"token": " today", "partial": {...}}}
...
← {"type": "inference.usage", "seq": 47, "data": {"usage": {"input": 120, "output": 47, "cacheRead": 0, "cacheWrite": 80, "thinking": 15}, "source": {...}}}
← {"type": "inference.done", "seq": 48, "data": {"turn": {...}, "usage": {...}, "source": {...}}}
```

Sequence numbers are monotonic across the session (not per-inference-call), enabling gap detection and ordered replay. The `inference.usage` event fires before `inference.done`, allowing clients to process token accounting before the terminal event. `inference.done` also carries the assistant turn, its usage, and the source that served it. Both events carry the source as `{sourceId, provider, model}`. Reasoning tokens stream as `inference.thinking.delta` events, separate from `inference.text.delta`.

When inference completes, the complete message is also delivered via SMTP to the client's IMAP inbox. Clients connected to both the session channel and IMAP will see the content twice — once as streaming tokens, once as the complete message. The client is responsible for deduplication. `inference.done` carries no message ID today, so the design needs a field that links the streamed turn to the delivered message.

### Heartbeats and Timeouts

Both client and harness send periodic heartbeat messages to detect dead connections:

```json
{"type": "system.ping", "data": {"ts": 1699999999}}
{"type": "system.pong", "data": {"ts": 1699999999}}
```

Connections without activity or heartbeat responses for 30 seconds are terminated. Clients are expected to reconnect and resume if needed.

### Reconnection and Durability

Session channels are ephemeral — there is no built-in resume capability for token streams. If a connection drops mid-stream, those tokens are lost. However, conversation durability is guaranteed through two mechanisms depending on the transport layer:

**Production (IMAP transport, planned):**

1. Client reconnects and re-authenticates
2. Client fetches any messages that arrived via IMAP while disconnected (using QRESYNC for efficient sync)
3. New streaming resumes from the current point

The IMAP inbox is the source of truth for conversation history. Session channels are a real-time optimization, not a replacement for IMAP.

**Prototype (hub-mediated sidecar transport):**

1. Sidecar reconnects to the Hub with its credential and reports the deployments it hosts
2. Hub redelivers mail the sidecar had not acknowledged when the connection dropped, if it is back within the mail hold
3. Sidecar loads agent context from isogit and resumes operation

A supervised deployment receives its runs' grants in `run.grants` frames and passes them to its child over the supervisor's IPC credentials snapshot. When a sidecar reconnects, the Hub also sends the run's committed grants in a `run.grants` frame to each deployment that it routes again, so a grant change made while the sidecar was disconnected reaches the running child.

In the prototype, the Hub keeps no queue of mail sent while a sidecar is disconnected. Triggers and signals wait in `workflow_run_dispatch` rows until a sidecar takes them, and mail the sidecar had not acknowledged is held in memory for the mail hold (five minutes by default). The sidecar's isogit repository is the source of truth for agent inference context. The hub maintains a sidecar-to-agent mapping so it knows which sidecar to route messages to for a given run address. See HARNESS_DESIGN.md for the reconnection wire protocol.

### Sidecar Agent Lifecycle Frames

The sidecar WebSocket protocol includes frames for agent deployment and reconnection.

**Agent deployment:**

| Direction     | Frame                  | Purpose                                           |
| ------------- | ---------------------- | ------------------------------------------------- |
| Hub → Sidecar | `agent.deploy`         | Stage a deploy through the workflow-run substrate |
| Sidecar → Hub | `agent.deploy.ack`     | Confirm the deploy staged, provide the public key |
| Sidecar → Hub | `agent.deploy.error`   | Report that the deploy failed                     |
| Hub → Sidecar | `agent.undeploy`       | Remove a deployment from the sidecar              |
| Sidecar → Hub | `agent.undeploy.ack`   | Confirm teardown                                  |
| Sidecar → Hub | `agent.undeploy.error` | Report that teardown failed                       |

Agent deployment stages through the workflow-run substrate rather than a separate provision-then-start handshake. The hub sends `agent.deploy`; the sidecar's deploy router spawns the supervised workflow-process child, then acks with `agent.deploy.ack` carrying the public key. The workflow-process child starts inference itself once spawned -- there is no separate `session.start` step.

A deployment on a sidecar is an incarnation: its address plus the allocation generation it was deployed for. `agent.deploy` and `agent.undeploy` carry a `requestId` and the `generation` they act on, and every reply echoes both, so a reply settles only the request it answers and a late reply to a request the Hub already gave up on matches nothing. The sidecar handles the frames for one address one at a time, in the order it received them. Two kinds of frame do not hold the address's turn: the Hub's answers to its own pack transfers and correlation registrations, which only settle the request they answer, and a `workflow.control`, which starts in order but frees the turn while a cooperative cancellation or a standby request waits for the child. Frames for different addresses, probe requests, and heartbeat pongs do not wait on each other, so one deployment's slow deploy or undeploy delays neither another deployment nor the link's liveness. It answers each request only on the connection that carried it; a request whose connection closed before its turn is dropped, and the Hub has already failed it. An undeploy is the exception: it still runs and only its answer is dropped, because the Hub sends it for a generation it will not route again and may close the socket right behind it.

A sidecar holds at most one incarnation of an address, and an address is deployed once: a deploy of an address the sidecar holds is refused with `agent.deploy.error`, and a Hub pack for it with `conflict`.

Undeploy is an acknowledged operation. The sidecar shuts the named generation's supervisor down, waits for the deployment's in-flight outbound mail to reach the link, deletes the agent directory, and responds with `agent.undeploy.ack`, or with `agent.undeploy.error` naming each step that failed. An undeploy of a generation older than the one the sidecar holds is acknowledged without touching anything. An undeploy of an address the sidecar does not hold still runs the teardown, so local state an interrupted deploy left behind is reclaimed. The teardown first marks the run record `tearing-down`, and removes the deployment's workflow-run repository and, last, the record only once every other step succeeded: after a crash mid-undeploy the next boot reports the incarnation as tearing down, a step that fails keeps it listed so. Each removed tree's parent is synced before cleanup is acknowledged. The Hub retries removal while its cleanup policy permits it; a cleanup binding leaves this to the reconciler rather than sending an untracked undeploy on hello. Reports the undeployed incarnation still owed the Hub but had not sent, such as queued outbound mail and correlation-register retries, are dropped with it, so none reaches the Hub after the teardown. When the Hub releases a deployment, it drops the deployment's routes before it sends the undeploy. A deploy of an address waits until the sidecar has answered every undeploy of it sent on the same connection, bounded by the request timeout. The Hub handles that answer behind the frames the sidecar sent before it, so nothing the removed copy sends is credited to a later deploy of the address.

**Reconnection:**

| Direction     | Frame                | Purpose                                                                                                         |
| ------------- | -------------------- | --------------------------------------------------------------------------------------------------------------- |
| Sidecar → Hub | `hello`              | Authenticate and report every incarnation the sidecar holds                                                     |
| Hub → Sidecar | `welcome`            | Name the incarnations the Hub routes after reconciling `hello`, and the history tips it holds for each it keeps |
| Sidecar → Hub | `deployment.stopped` | Report a deployment that stopped though the Hub did not stop it                                                 |
| Sidecar → Hub | `deployment.woken`   | Report what woke a deployment in standby when the Hub did not ask for it                                        |

**Grant management:**

The live `grants.update` wire path has been retired. The hub sends the run's committed grants in a `run.grants` frame ahead of each signal delivery and each trigger, and to each deployment that it routes again when a sidecar reconnects, so a standing approval decision reaches a running deployment. The sidecar keeps them in the run's grants file, and the supervisor passes them to the child over its IPC credentials snapshot at spawn and recycle. When a change to a delegator's grants re-derives a run's rows, the hub sends the run its grants on their own after the change commits (see AUTH.md, _Grant Revocation_).

Every connection opens with a `hello` that reports each incarnation the sidecar holds and whether it is `deploying`, `live`, `stopped`, or `tearing-down`. A `live` incarnation whose workflow child is in standby also carries `inStandby`. A `workflow.control` with `action: standby` stops the child once every run waits and answers with the history tips read after it stopped and the earliest pending timer. Mail the child must still take delays the stop until the child takes the mail. The sidecar refuses the request while mail that a failed dispatch or a failed replay left waits in processing/ for the child. The Hub confirms the standby request once it holds those tips, and the incarnation keeps its route. For automatic `standbyAfter`, the Hub first sends `workflow.control` with `action: idle-check` and `minQuietMs`, which stops and holds back nothing: if the child is still working, needs to take mail, has been quiet for less than `minQuietMs`, or has a timer due within it, the sidecar refuses and replies with `quietForMs`, and the Hub schedules its next check from the remaining wait without recording anything. An idle check of a paused child is refused outright, since only `action: wake` ends a pause, and the Hub counts it toward the three refusals that stop automatic standby. Once a check finds the deployment idle, the Hub persists a Hub-internal `confirming` standby state (exposed publicly as `entering`) and sends `action: standby-if-idle` with the same `minQuietMs`; the sidecar checks again with input held back and stops the child, or refuses the same way, and the Hub then clears `confirming`. A sidecar that does not recognize `idle-check` or `standby-if-idle` never treats it as a plain `standby` that ignores `minQuietMs`: one that answers malformed control frames rejects the frame, and an older one drops it, so the Hub's idle check times out. The Hub counts either as a refusal and stops automatic standby for the allocation generation after three. The sidecar abandons the standby request if the connection that asked for it closes before the standby attempt settles, and runs the child again if the attempt already stopped it. Before anything can wake the child, the sidecar records its parked correlations, earliest timer, the run history tip read before the child reported its parks, and the definition the child verified. It sets `deferMail` in the standby record when mail can wait for another wake. On restart, the sidecar restores an unpaused standby without starting the child if the definition still hashes to the approved one and the history tip matches. With `deferMail`, the sidecar also accepts a changed tip if it can verify that the two trees are identical or differ only under `mailbox/`. If either check fails or the history cannot be read, the sidecar starts the child, clears the standby mark and sends `deployment.woken`. Every answer, a repeated one too, reads the tips again, since the supervisor can write history while the child is stopped, and pushes what the Hub still lacks of it; a child that ran again before the answer refuses the standby request instead. If the quiet child reports that the deployment run waits on a signal, approval or timer without an open mail input, queued and arriving mail can wait through standby. Otherwise mail wakes the child. A signal, a cancellation or the timer also wakes an unpaused child. On wake the sidecar clears the mark and sends `deployment.woken`, held until the next `welcome` if the link is down. The Hub takes up that report and the answers to its standby and wake commands in the order they arrive on the connection, so the report never ends a standby request the sidecar answered after it. `action: wake` abandons a standby request in progress or wakes the child. `action: pause` stops the child as `action: standby` does, but records the standby paused as it stops the child, so mail waiting in the inbox, or taken from it and not yet handed to the child, stays for the wake instead of refusing the pause: the respawn or restart that ends a pause puts mail no run took back in the inbox. Mail a failed dispatch has not yet put back or rejected, or work the child began after it went quiet, answers the pause as put off so the Hub asks again; the child runs for that work. A child already in standby is marked paused before the answer, and one that runs again before the mark is written answers the pause as put off. Either way only `action: wake` or a cancellation runs the child again: mail, a signal and the timer leave it stopped, and a restart restores a paused record without the child, whatever history was written since, while its definition still hashes to the approved one; a restart that finds another definition fails the restore. A pause whose mark cannot be written is refused and runs the child again. `action: standby` for a paused child ends the pause: the child runs again and stops once every run waits, since the Hub asks for that after a wake that never reached the sidecar. A `stopped` incarnation no longer runs and keeps its local state for inspection until the Hub undeploys it. One the Hub did not stop carries the error that ended it: its workflow child ended itself, or the sidecar could not restore it. The Hub then fails the deployment's live runs with that error and keeps its capacity for the retention its policy sets for failed runs, so the stopped copy can be inspected. The sidecar also marks either state in the run record, so a restart reports the incarnation instead of spawning it, and reports such a stop in a `deployment.stopped` frame once that write settles, and again after each `welcome` until retention is durably decided, with the tips of the deployment's history branches. It does not wait for its pushes of that history: a push that fails is retried on a timer or on every reconnect, so that wait would have no bound. The Hub fails the deployment once it holds those tips, or a minute after it first heard of the stop, and the failure then names the history it never received. A reconnect does not restart that minute, and a sidecar that disconnects instead and stays away past its disconnect limit fails the deployment with the reason it reported. The Hub holds a reported stop only in memory until it fails the deployment: a Hub restart starts that minute again from the sidecar's next report, and if the sidecar does not come back, the deployment fails without that reason. The Hub accepts the frame when the bearer token resolves to a sidecar that is not retired or still hosts a probe, allocation generation, or cleanup binding. It restores a reported incarnation's route when the incarnation is live, its generation is the current, initialized generation of a routable allocation the sidecar hosts, and its run has not ended, keeps a stopped one of the current generation of an allocation the sidecar hosts unrouted, initialized or not, and an initialized live one whose run is terminal until lifecycle retention stops it, leaves incarnations covered by cleanup bindings to the reconciler, and sends `agent.undeploy` naming the generation of every other reported incarnation rather than rejecting the connection, so one stale deployment cannot disconnect the others. It then answers `welcome` listing the incarnations it routes, as soon as routing is settled. A hello is never left unanswered: the Hub closes the socket when the hello is invalid or its registration fails before the welcome, and the sidecar reconnects when no `welcome` arrives within 30 seconds (`welcomeTimeoutMs`). A failure after the welcome is logged, since registering again would meet it again. A sidecar whose token is valid but that hosts neither current work nor cleanup obligations is welcomed with nothing routed, after the Hub sends `agent.undeploy` for everything it reports, and stays connected, idle, for its provisioner to reuse. Until `welcome` the sidecar sends nothing the Hub must receive: it queues outbound mail and signal correlation registrations, keeps the latest wake report of each deployment, drops best-effort events, and holds back the workflow-run pack pushes of every incarnation it holds; a push no connection could carry stays due, and no push failure fails a deployment's write. The queue holds 1024 frames for all the sidecar's deployments together: an outage that outlasts it drops queued correlation registrations first, which the next `welcome` re-sends, then the audit copies the Hub records sent mail from, and then fails a deployment's send rather than drop mail it has not yet routed. On `welcome` it sends the wake reports and then the queue, re-drives its routed incarnations' pending packs and parked correlations, and reports stopped deployments whose retention is undecided. `welcome` also carries, for each incarnation the Hub keeps, the tips of the history branches the Hub holds, read as they stand: they only say where the sidecar's next push starts, and a Hub crash that loses one also ends the connection.

### Debug and Telemetry Streams

> **Planned / Not Yet Implemented.** No code emits `debug.*` or `telemetry.*` events, and no session channel exists to carry them.

Debug and telemetry data (state inspection, trace output, log tailing) flows only over session channels — it is not delivered via IMAP. This data is captured for auditing purposes with standard retention policies but is not part of the durable conversation record.

```json
{"type": "debug.state", "data": {"context_tokens": 4096, "tools_invoked": 3}}
{"type": "debug.trace", "data": {"span_id": "abc123", "event": "tool_start", "tool": "web_search"}}
{"type": "telemetry.log", "data": {"level": "info", "message": "Processing request"}}
```

Debug streams require explicit authorization — not all clients are permitted to attach debuggers to agents.

## Provisioned Sidecar Allocation and Recovery

The placement design describes capability-based provisioner selection. This section describes how the Hub keeps the selected binding, and fails and releases it when its sidecar or infrastructure is lost, while retaining main's anchor-run workflow model.

### Probe preparation

`workflow_probe` owns only the probe operation: source, entry, optional pin, status, raw result, failure, and the temporary provisioner binding needed to clean up remote capacity. It does not store catalog offerings, session/domain data, deploy content, or a workflow launch specification.

`workflow_definition_revision` freezes the source asset commit, selected
package, entry, and complete dependency manifest. Its selector includes the
tenant, asset, source commit, entry, package pin, and registry identity.
Dependency ranges resolve once for that revision. When a probe fails or is
refused, the Hub deletes the revision, so the next deployment resolves the
ranges again and probes the new manifest. It keeps a revision that a probe has
passed with, on any sidecar, and one that an artifact row, pending or
published, still references. Every running probe holds a pending row, whether
or not it may publish, so a probe that fails cannot replace the manifest
another is still checking. A probe that passes after its own row expired and
its manifest was replaced fails, because a deployment would ship the other
manifest. The Hub resolved the manifest itself, so a tenant's or principal's
sidecar whose probe passes keeps it but cannot change it. A dependency release
that fixes a kept manifest needs a new source commit. The closure a deployment
ships is always read from its revision. Changing the source revision or
registry creates another revision; changing the internal probe cache version
retains the frozen manifest and probes it again.

`workflow_definition_artifact` stores the validated probe result for a revision.
Its id hashes the revision id with the internal `WORKFLOW_PROBE_CACHE_VERSION`
in `workflow-probe-cache.ts`. Asset-sourced deployments reuse these artifacts
automatically. Bump the version when probe behavior or the stored result shape
changes. A completed artifact is immutable. Pending artifacts use renewable
database leases so concurrent Hub requests share a probe and a crashed owner can
be replaced. Lease ownership is checked when publishing; failed probes, probes
refused for anything other than differing from the definition version the caller
reviewed, and probes that ran on a sidecar of a tenant or a principal never
publish a reusable result. A validated result that cannot be published still
deploys, without an artifact reference. When an awaited probe fails, one waiting
request takes over the claim and the others probe on their own, each with a
pending row under an id of its own, instead of queueing behind it.

A cache hit skips asset-pack delivery and the probe `ensure`, but still runs the
probe chooser, which needs a matching probe provisioner (see below), and the
current Hub validation and approval gate. The new deployment resolves current
offerings, credentials, lifecycle and placement policy. Its launch specification
references the artifact.

Reuse assumes deterministic definition evaluation over the pinned code and
compatible evaluator code and environments across probe workers. Provisioner
configuration does not contribute to the cache key; deployment configuration
must keep those workers compatible. The run child re-verifies its projection
against the approved wire hash and refuses a mismatch. Registry-source installs
do not use this cache; the HTTP deployment route accepts asset sources.

Asset packs use the exact recorded commit. A launch specification written
before that commit was recorded uses the commit its source names, or the
branch tip for a tarball asset. The Hub retains those commits under
`refs/interchange/workflow-definitions/<commit>`. Git clients never see
`refs/interchange/`, and only the Hub may write to it. Only the Hub may write ref names with non-ASCII characters either,
because a case-insensitive filesystem can fold one of them into this namespace.
Retained commits and completed artifacts are not expired automatically.

Each launch specification freezes the grant snapshot from its deployment's
probe. HTTP and mail triggers read that deployment's snapshot and never a
definition version, so a later probe does not change a running deployment. Older
launch specifications receive their existing version snapshot during migration.
A deployment with no snapshot cannot be triggered.

Every deployment request matches tenant and Hub probe policy against the probe-provisioner list and passes every match to the configured probe chooser before the cache lookup, so a cache hit cannot bypass current probe policy. No match fails closed with `provisioner_no_match`, even when a cached result exists, and a chooser that selects no provisioner fails the request with `provisioner_declined`. On a cache miss, the deployment request stays open while the selected provisioner starts probe capacity. If that `ensure` fails, the Hub asks the probe chooser again within the request, and the default chooser fails it. Once the exact authenticated generation returns `workflow.probe.result`, the Hub freezes that result, matches the final capability policy against its separate deployment-provisioner list, and passes those matches to the deployment chooser. The default chooser selects the first match in registration order. If both choosers select the same binding, the Hub atomically creates the normal anchor run, frozen launch spec, and an allocated `sidecar_allocation` that adopts the connected capacity; the sidecar stays connected, and the reconciler's readiness check turns its probe binding into the allocation binding in place. Otherwise it destroys the probe capacity and creates a normal pending allocation for the selected binding. Only then does the deployment exist. When the placement hint asks for a registered sidecar, the built-in `registered` provisioner is the only candidate at both steps, matched without the probe rules and chosen as the default chooser would, without asking the configured choosers.

A probe passes its own id as the opaque owner id to the same `ensure`/`destroy` lifecycle as an allocation. `destroy` must identify capacity from `(allocationId, generation, sidecarId)` alone. The optional `externalRef` is persisted only after `ensure` returns, so a Hub crash after capacity creation can require cleanup without it. Startup moves every active probe left by an interrupted request to durable `releasing` state. Provider destruction runs in the independent cleanup scheduler after startup; a slow or unavailable provisioner cannot hold the Hub startup path. The production Hub registers no infrastructure backend by default; the admin UI E2E harness injects a test-only `local-process` provisioner.

The launch spec deliberately stores catalog offering ids rather than resolved provider secrets. Every deploy attempt resolves those offerings again under the original authority, so a rotated or revoked credential takes effect on the next attempt and no raw provider credential is persisted.

### Allocation state and generation fence

An allocation moves through `pending → provisioning → allocated`. An uncertain provision outcome moves it through `replacing` before another generation is created. A structured ensure rejection certifies that no infrastructure exists for that generation, so no cleanup follows it: the allocation returns to `pending` under the provisioner the chooser selects, advances the fence, and backs off before the next ensure, or terminally fails with its active runs when the chooser selects none. Until a deployment first initializes, and while a wake places a paused deployment again, each failed ensure is recorded in `sidecar_allocation_attempt`, with whether it may have left capacity behind, and passed to the deployment chooser, after cleanup when the outcome was uncertain; the default chooser retries the same provisioner after a retryable failure and selects none after a non-retryable one. Once its copy has initialized, a deployment keeps its provisioner under that same rule, and its retryable rejection is still cleaned up through `replacing` before the retry. See [Choosing again after a failed ensure](SIDECAR_PLACEMENT.md#choosing-again-after-a-failed-ensure). Each provisioning sequence allows ten attempts, recorded when binding the identity before calling ensure and preserved through cleanup and Hub restarts. Provisioning backoff uses that counter independently of cleanup. Exhaustion fails the workflow and releases remaining capacity, except that a wake of a paused deployment that spends its budget ends and leaves the deployment paused. Replacing a parked worker starts a fresh provisioning sequence only if that worker completed initialization; an accepted worker that never connects keeps spending the same budget. Provisioners throw when they cannot determine whether an ensure request took effect. An allocated worker is replaced only when its committed run is parked; otherwise losing it fails its active runs and the allocation uses `releasing → released`. A paused deployment's runs are at rest with their history on the Hub, so losing its worker, or any failure that would release a live deployment, removes its copy instead and fails no run. `failed` is reserved for a terminal case where the Hub knows no infrastructure exists. A paused deployment left with no copy and no provider hold, after such a loss or a pause that released its capacity, is `unlinked` instead until a wake places it again through the provisioner chooser. See [workflow lifecycle](workflow-lifecycle-policy.md). One allocation is permitted per anchor.

The provisioner decides whether a probe or allocation generation gets new capacity or joins a sidecar it already runs. Every `ensure` request carries a newly minted sidecar identity; the provisioner either starts capacity that authenticates with it or returns the id of a sidecar it started for earlier work. The Hub's built-in `registered` provisioner only ever returns the id of a sidecar a tenant or a principal registered. The Hub records the provisioner binding and the adapter manifest digest on each identity it mints, and replaces the digest with the one the sidecar reports in its hello. It retires an identity once it knows no sidecar runs with it: its ensure was rejected, a destroy confirmed cleanup, or its provisioner retired it or reported it stopped through the host it receives in `attach`. Such a report ends the reconnect window of the sidecar's work only when it passes `endReconnectWindow`, which the Hub records on the sidecar so that work disconnecting later, or across a Hub restart, gets no window either; connected work keeps running until it disconnects. Only unregistering retires a registered sidecar. Once no current probe, allocation, or cleanup obligation is left on a retired identity, the Hub refuses its next handshake after asking the sidecar to undeploy everything it reports; a connection already open stays open, idle, until it closes. It accepts a reused sidecar only when that sidecar was minted for the same binding, last reported the same manifest, is not retired or revoked, and has a custodian that may run the work, whether or not it still hosts other work, and, for an allocation, fewer active reservations than the sidecar advertised in its current hello (128 by default, configured with `SIDECAR_MAX_ACTIVE_DEPLOYMENTS`), counting releasing, replacing, and destroy-failed allocations unless removal is durably confirmed or the sidecar confirmed that their accepted incarnation is retained, records it on the probe or allocation, and deletes the unused minted identity. An allocation placement it cannot accept is handled like a failed ensure and replaced; a probe placement it cannot accept fails the probe and the deploy that requested it. A deployment that adopts its probe's sidecar is held to the same reuse check and deployment limit; when the sidecar is full the deploy fails and the probe is released. Because the Hub records the chosen sidecar only once `ensure` returns, `destroy` after an uncertain ensure names the minted identity; the Hub sent such a placement no deployment, so nothing is left to release for it on the sidecar the provisioner chose. A provisioner needs no record of its own of what is on its sidecars: the host's `listSidecars` returns its sidecars with their deployments and probes, as a hint that cannot show which sidecar a placement still in flight chose, and `retireIfIdle` retires a sidecar only when nothing is left on it, under the sidecar lock placements take. The Hub does not hold a sidecar for a placement whose `ensure` is still in flight: a provisioner keeps its own `ensure` and `retireIfIdle` calls on a sidecar apart, and a retirement that still lands first, as it can between Hubs, makes the Hub refuse the placement. It works from `destroy`, since the Hub removes a connected copy and confirms that before calling `destroy`, and a confirmed copy or a probe being released does not count. A provisioner either keeps an idle sidecar running, answering `cleanup: required`, or retires it and then stops it, which requires also removing its restorable deployment state. A provider returning `cleanup: required` keeps a viable sidecar cleanup path available. `destroy` releases the allocation's hold at the named generation or any older one, since release and replacement advance an allocation's generation before destroying it; whether the sidecar stays up, for its other work or idle, is the provisioner's decision. A provisioner's capability declarations must hold for the work it shares a sidecar with.

The reconciler owns acknowledged undeploys for releasing and replacing deployments. Release completes once the provisioner's hold is released and deployment cleanup is confirmed; replacement waits for the same proof before binding new capacity. Confirmed removal frees the active sidecar slot even while provider cleanup remains pending or failed. See [Release and replacement cleanup](SIDECAR_PLACEMENT.md#release-and-replacement-cleanup) for the provider contract, attempt ordering, retry budget, and recovery rules. Beginning new cleanup resets the durable attempt count; giving up an exhausted replacement continues its existing cleanup without a reset. Connection identities are revalidated before sending. Reconnects can advance a pending retry or resume a cleanup disconnect timeout without resetting attempts or reviving a failed workflow. They cannot reopen exhausted cleanup; its provider obligation and cleanup fence remain recorded.

A non-retryable destroy rejection moves a `releasing` or `replacing` allocation to terminal `destroy_failed`. The Hub records the failure, keeps a cleanup-only binding, and stops reconciliation. It fails remaining live runs and unsettled dispatches unless deployment removal is confirmed and cancellation is pending; then lifecycle reconciliation settles cancellation and dispatches after recovering accepted history. The allocation retains its sidecar id and external reference for operator recovery, but cannot dispatch work or create a replacement. Its copy occupies an active slot until removal or retained storage is confirmed. Reconnect preserves inventory access without an untracked hello undeploy or a new cleanup attempt. Cleanup must preserve other work on a shared sidecar. The deployment list reports `destroy_failed` explicitly.

Every replacement increments `generation`. The generation is persisted before the provisioner is called and appears in the ensure/destroy request and the sidecar's authenticated identity. Provisioners must make ensure/destroy idempotent and reject a generation older than one they have already observed. The Hub separately records `ensure_accepted_generation`; registration may occur while capacity is converging, but readiness and routing require the exact generation to be accepted. A reconnecting sidecar takes a deployment's route back only once the deployment's first deploy completed: its run principal holds the deployment's key and no initialization is in flight. Releasing a deployment on a sidecar that hosts other work does not destroy the sidecar, so the Hub undeploys a copy whose deploy is still uncertain rather than routing to it. A copy whose run has ended takes no route either. The lifecycle service stops and transfers it under the [retained-capacity policy](SIDECAR_PLACEMENT.md#active-and-retained-capacity). A deferred failure whose run is still live remains ineligible for reclaim and is undeployed.

The Hub never persists raw sidecar bearer tokens; it stores only their hashes. A sidecar connection grants cleanup while it hosts a `releasing`, `replacing`, or `destroy_failed` allocation, including a permanent provider rejection. A disconnect timeout resumes cleanup on reconnect; an exhausted retry budget remains terminal. Unregistering or revoking a registered sidecar resumes either, as it does a preparation timeout. A cleanup binding permits registration, reporting existing retained-copy proofs, and cleanup. It grants no readiness, routing, reclaim, or permission to request new retention. A sidecar with neither current work nor cleanup obligations stays connected, idle, after the Hub asks it to undeploy what its hello reports, so its provisioner can place new work on it. If the Hub restarts during a probe, startup marks its temporary capacity for release; background reconciliation performs and retries destruction. If it restarts after binding an allocation generation but before recording that ensure's acceptance or rejection, it treats that outcome as uncertain, fences the generation, destroys it idempotently, and mints a replacement identity. On Hub startup, interrupted probes are durably marked for cleanup before active allocation fences are rebuilt; no provider call is awaited during this initialization.

The sidecar token is a bearer secret: possession is sufficient to authenticate as that sidecar, for every probe and allocation it currently hosts, including cleanup bindings. Provisioners and workers must never log the raw token. A provisioner that must persist it for restartable capacity must use access-controlled secret storage and keep it with any worker state that can be restarted, deleting it only when the worker and its restorable state are permanently removed. The sidecar WebSocket must use TLS (`wss://`) whenever it crosses a non-loopback or otherwise untrusted transport; plaintext `ws://` is reserved for local loopback development.

The Hub tracks each probe and allocation generation a sidecar hosts as a binding on its connection. A connection hosting only probes reports no incarnations and can use only the probe operation. An allocation routes only its anchor's deployment address and the step addresses staged for it. Probe, deploy, mail, and signal sends resolve the exact `(allocationId, generation)` and revalidate its database identity before routing. A generation advance drops that binding's routes and rejects its waiters and in-flight requests. Release and replacement retain a cleanup binding for the reconciler's acknowledged undeploy of the old copy. Every deployment-scoped frame in either direction except `connector.state.changed` carries the generation it belongs to (a reply matched to its request by an id, such as a pack acknowledgement, carries the id instead), so the Hub drops what the sidecar still sends for a generation it has fenced, and the sidecar refuses mail, signals, drains, grants and updates for a generation it does not hold live. A deploy of an address waits until the sidecar answers an earlier undeploy of it. Mail the Hub delivered but the sidecar has not acknowledged is held for five minutes after its address loses its route, whether by a disconnect, an undeploy or a stop. A `hello` that routes the same generation again within that time redelivers all of it, including mail a `workflow_run_dispatch` row stands behind; the deployment drops a copy it already holds by its message id. Mail the Hub gives up on is surfaced as `mail.outbound.undelivered` unless such a row stands behind it; a redelivery that finds its run can no longer execute drops it instead. The socket stays open when the sidecar hosts neither current work nor a cleanup binding: the Hub routes nothing to an idle sidecar, and whether it keeps running is its provisioner's decision. Stale incarnations reported again after a lost undeploy are removed again; release and replacement cleanup remain durable allocation obligations. When a binding appears on a sidecar that is already connected, such as an adopted probe, the Hub syncs that connection's bindings from the database before checking readiness. A handshake claims its sidecar before reading the bindings it hosts: the previous socket keeps serving until the new one takes them over, and a sync that arrives meanwhile runs after the registration, so work placed on the sidecar while it connects attaches either way.

Sidecar-originated `mail.outbound`, `agent.event`, `mail.inbound.ack`, and `signal.correlation.register` frames carry an agent address and generation that must name an incarnation the authenticated connection routes. The Hub drops any other claim before routing or persisting mail, emitting an event, or notifying subscribers. A `deployment.stopped` frame must name the current generation of an allocation the connection hosts, routed or not, since a stopped incarnation is not routed. The reconciler owns removal for copies covered by a current cleanup binding; the Hub undeploys other stale incarnations named by stop reports. Routed mail carries the sender address validated by the sidecar's scoped transport rather than deriving authority from the MIME `From` header.

A sidecar relays every recipient of a deployment's mail through the Hub, including deployments on the same sidecar and the sender itself. A mail may name at most one workflow deployment among its recipients, its sender included: the sidecar fails a send that names more, so a reply to another deployment that copies its own sender is refused, and the Hub refuses such a mail too.

Workflow-run pack ingestion applies the fence in the reverse direction. The wire layer derives pack ownership from the authenticated socket, requires the frame's generation to be the one the connection hosts for the deployment address, routed or not, and the repository id to equal the slug derived from that address, and passes that source to the Hub lookup. Immediately before advancing the Git ref, the lookup revalidates the current accepted allocation generation, and that the anchor is still running or its history still drains. The history drains for up to 60 seconds after the Hub accepts the anchor run's end from it, so the copy can push what it commits after the end; the deployment's terminal retain or stop closes the drain early once the copy's tips match the Hub's, and an end the Hub decides closes it at once. Each push names `oldSha`, the Hub's tip of its branch that the sender last saw, or null when it saw none. A pushed history must descend from `oldSha`, so a push cannot drop events or seeds the Hub already holds. The Hub receives a pack in the order of git's receive-pack. It stages the pack where no reader finds it, validates each new commit, and writes the pack's objects into the repository. Then it checks the update, and last it runs the compare-and-set on the ref. The update check runs when the Hub prepares the pack, after the objects land. On a branch (`refs/heads/`), as git does under `receive.denyNonFastForwards`, it rejects a push that does not descend from `oldSha` with `non_fast_forward`. The check reads `oldSha` from the object store, so a commit that no ref reached, such as one a refused push left, counts like any other. It refuses an `oldSha` that the store does not hold as a commit object with `bad_ref`, as git does, with no `refTip`. Like git, it does not peel an annotated tag, so a tag or a blob is a bad ref. An `oldSha` inside the pack's own chain is held once the objects land, so the commit step compares it with the ref's tip. A refused update or compare-and-set keeps the pack's objects, with no ref naming them, as git keeps the objects of a refused update. The commit step moves the ref only while it is still at `oldSha`. Otherwise it rejects the push with `incorrect_old_value`, `reference_already_exists` or `reference_does_not_exist` and the ref's tip as `refTip`, so two pushes from one old tip cannot both move the ref. A workflow-run repository starts with no commit on the Hub and on the sidecar, so each branch is unborn until a deployment's first push creates it or a write makes its root commit. Terminal events are projected into SQL only when their run row belongs to that anchor.

The repository store stages a workflow-run pack and validates it before it decides the ref. Under the repository lock, it writes and indexes the pack in `objects/pack-staging/<transferId>/`, a directory that no reader scans. It then validates each new commit through a view that also reads the staged pack, with no repository lock held. Once the pack passes, the store takes the repository lock again and publishes the pack, mostly as loose objects, before the receive returns to a caller that may then take a database lock. The commit step takes the repository lock a third time and moves the ref. A loose object is found by its path, so a read costs the same however many pushes the repository has taken; with a pack per push, every read would list and search all of them. Each object is written to the staging directory, synced, and renamed into `objects/<xx>/`; after the renames the store syncs each directory they touched. A write that fails, or that the store drops before that sync because its commit failed validation, leaves its directories to the next sync of the repository. The first receive or Hub write on a repository in a Hub process syncs every directory under `objects/` and then every ref, under the repository lock and before it answers, so no answer comes from a ref or an object that a crash could still lose. After a failed object write the next one syncs every object directory again, and after a failed ref write every ref. A receive does this while it stages the pack, so the commit step, which runs under the allocation lock, syncs only the ref it moves; when the push's old tip, the pack's tip and the ref's tip are one commit, it moves nothing and repeats the sync only when a write to the repository failed in between, since that write can have left the ref unsynced. A pack that brings 100 or more objects the repository does not hold, such as a first push of a large repository, stays a pack instead while the repository holds fewer than 8 packs: a synced file per object would cost more than one more pack to search, but nothing repacks, so the cap bounds what a read searches. A pack of 100 objects or more, such as a full resend, also leaves an object one of the repository's packs holds where it is, so the first full resend into a repository an older Hub packed writes only what is new, and syncs that pack and its index; a smaller pack writes such an object loose again, which costs less than reading every pack index. The pack is synced and renamed into `objects/pack/`, and that directory is synced before the index follows, so an index never names a pack that a crash lost. The store then writes the ref to a file in the git directory that it syncs and renames over the ref before it syncs the ref's directory, so an acknowledged pack survives a crash and the ref never names a commit a crash could lose. A pack that fails validation is discarded, so no reader ever sees it. A pack that passes but whose commit step never runs, or rejects it, leaves its objects in place with no ref naming them, as a crash between the two steps does; a pack kept as a pack that way keeps one of the 8 places for good. The publish writes every object of the pack, including one no commit of it reaches, so a sender can store objects that nothing names. The sidecar's retry of such a push is staged as new, as no ref names its commits, but the repository already holds its objects, so the retry writes none of them again. A crash leaves a staging directory, which the first receive, write or durable read of that repository in the next Hub process removes, and it can leave loose objects that no ref names, which a retried receive keeps, syncing their files and directories, or a pack without its index, which no read uses. That first step also moves each pack whose index is damaged, its tables not fitting its size or its trailing checksum not matching, to `.git/damaged-packs/` and removes the index: an older Hub renamed indexes it never synced, so a crash can have torn one, and isomorphic-git throws at a torn index on every read that reaches it. A pack whose own trailing checksum matches is then received again under a new name and removed from there. A pack torn too stays there, and the objects only it held count as missing, so the next push that needs them fails as `missing_objects` and the sidecar resends its whole history. A read that takes no repository lock can still fail at a damaged index before that first step runs. When the repository is removed while its pack validates, the receive fails with `RepoRemovedDuringReceiveError` instead of a validation error, because the pack is not at fault. Every other pack receive, such as a skill or asset push, uses the same stage, validate and publish steps in one lock span.

The Hub lookup validates a workflow-run pack before it takes the deployment's `sidecar_allocation` row lock, and it holds that row only for the ref decision and the approval and dispatch settlement that go with it. First, with no lock, it checks that the anchor is live and that the source owns the current generation of an `allocated` allocation. It rejects a fenced or stale source with `path_violation` before the repository store stages anything. Then it prepares the pack with no database transaction open, so a pack that fails validation writes no row. After that it opens the pending projection and locks the allocation row. Under the lock it runs the same ownership check and the live check again, and only then calls the commit step. A ref therefore still moves only under the allocation lock. The pack is published by then, so the commit step under that lock writes only the ref, and the transaction holds the row on through the push's approval and dispatch settlement. While it holds the row, the commit step can still wait for the repository lock behind another receive's stage or publish in the same repository, which on that repository's first unchecked receive after an upgrade, or after a power loss lost the ref's record, includes a sync of its whole git dir. A release or a recorded stop that commits while the pack validates makes the locked check reject the pack, and the receive moves no ref; the objects the prepare published stay. The commit step fails with `RepoRemovedDuringReceiveError` only before it moves the ref, so that receive clears its pending projection and gets `path_violation`. A commit step whose compare-and-set on the old tip fails also moves no ref and clears its pending projection.

A pack whose tip the ref already holds is refused like any push whose old tip is stale: its commit step's compare-and-set fails, and the push gets `incorrect_old_value` or `reference_already_exists` with the ref's tip. Git's receive-pack has no other answer for a stale old id. The receive that moved the ref to that tip settles its run outcomes and dispatches with its own ref write, and lifecycle recovery retries what that receive could not finish. A push whose old tip is its own tip and the ref's tip passes and changes nothing, as in git: the ref stays, no update hook runs, and the push settles no runs.

A check vouches for the ref's tip only. A pack that brings no new commit, such as a resend after a lost ack of a tip the ref holds, has its tip's tree walked whole unless the ref is checked at that tip, and the prepare publishes the pack's objects even when the commit step then refuses the old tip. Such a resend therefore restores an object that is missing because an older store lost it, though the ref does not move. As in git, every receive reads its pack, even one that changes nothing, so a pack that cannot be read fails it. A pack whose tip is the tip of a checked ref does not have that tip's tree walked, since the check vouches for every object that tree reaches. The store trusts a check only while the ref is at the tip checked, so when the ref moved back to the push's old tip after the prepare, the commit step moves nothing and the push gets `unavailable`. The sidecar then sends again, and the Hub stages that push against the ref's live tip. The store records the ref as checked only when a receive's compare-and-set passes. A pack that moves the ref to a commit the store holds from another ref has that commit's tree walked whole first. A receive whose ref lands but cannot be synced runs the ref's update hooks, since readers already see the new tip, and then fails. The failed write marks the repository's refs unsynced, so the next receive or Hub write on the repository syncs every ref before it answers, and the sender's retry, whose old id is no longer the tip, fails with `incorrect_old_value`. A commit the store makes itself whose ref cannot be synced fails the same way. The sidecar runs the same store, so an enqueue it retries after such a failure syncs the ref before it reports the mail already present. Lifecycle recovery, the dispatch projection and the check of newly queued mail record in SQL what they read from Git, so each reads its tip under the repository lock, outside any database lock: no ref write is then in flight, and what the repository's writes may have left unsynced is synced first: its refs, and the object directories of a failed write, unless this process synced them with no failed write since. A repository an older store wrote also has its whole git dir synced, once, so no outcome rests on an object the disk does not hold yet. Otherwise a crash could roll back a ref whose outcomes SQL keeps, and a deployment recorded as ended refuses the sidecar's resend. A receive that expects the ref at the pack tip already, such as a sidecar restore retried after a failed sync, is answered as a held tip. A pack whose tip the ref comes to hold while it validates has its objects written by the prepare like any other, and its commit step refuses it with the ref's tip.

A receive checks each new commit only where it differs from its parent: an entry the parent tree holds with the same object id and mode was checked when the parent arrived, and the receive that brought it made it durable. That trust holds only for a parent this ref's receives checked, the ref's tip or a commit of the same pack, so a commit built on any other parent, such as a commit of another ref, is walked whole. A commit the Hub writes itself syncs each of its objects and its ref the same way, so this holds for all of the history. A changed entry must be in the pack or in the store, or the receive fails with `missing_objects`. The store does not check that history it accepted is still whole: an object lost afterwards, through damage outside the store, is found only when a read needs it, and that read fails. The store records, for each ref, the tip it vouches for, in a file under `.git/objects-checked/`: synced, when every object the tip reaches is durable, or checked, when in addition every object the tip's tree reaches is in place; an older commit's tree is not checked. Every ref move the store makes, by a receive or by a commit of its own, carries the record to the new tip once the objects that tip reaches are synced. A record that names another tip than its ref therefore means something else moved the ref, such as an older Hub that synced nothing, after a rollback, and the store vouches for nothing on that ref. A ref whose tip the store does not vouch for as checked is the exception: its next receive walks the whole tree of each commit it checks, so an object such a writer lost fails the receive with `missing_objects`, and the sender's full resend restores the object. A resend restores an object that is missing. The store keeps an object it already holds loose without reading it, so one a crash left torn stays torn, and a read of it fails. A resend of 100 objects or more keeps an object the store holds in a pack the same way; a smaller one writes it loose again, where reads look first. When its compare-and-set passes, the receive then records the ref as checked at the pack's tip; a record that cannot be written only means the next receive walks again. The record is not synced, so a power loss can lose it too, which costs that walk and a sync of the whole git dir. A receive at a tip the store does not vouch for even as synced, and a durable read or a write at such a tip, first syncs every file and directory of the repository's git dir, before the commit step, since it can rely on objects that an older store wrote and the disk does not hold yet, and records the ref as synced at that tip; the receive fails if that sync does. So does a write that creates a ref, since its tree can keep an object an older store wrote; a receive that moves its ref onto history other than its tip, such as another ref's commits or a new root, since the walk of that history proves its objects present but not on disk; and every receive into a repository other than a workflow run, since its sender, such as a git client, leaves out what any ref holds, where a sidecar leaves out only what its ref's history holds. Only a writer that ran while the Hub did not can leave an object unsynced, so a Hub process syncs a repository's git dir at most once. A receive or write that keeps an object the repository already holds, because the pack or the write brings the same content, syncs the loose file or the pack and index that hold it, since an older store can have written them shortly before this Hub started without syncing them. It skips an object it knows is on disk: any, once the Hub process has synced the git dir whole; for a receive, one its validation did not check, which the tip it builds on reaches or the new tip does not use; and for a write, the tip it builds on. A full resend then syncs only what its new commits add, not the history it sends again. A record is written only after the objects its tip reaches are synced, so a crash-consistent snapshot of `HUB_DATA_DIR` never holds a record ahead of its objects; a copy taken file by file while the Hub runs is not a consistent backup. A restored copy carries its records, so the Hub does not sync it again: a restore by file copy must be synced, for example with `sync`, before the Hub starts.

This order has limits:

- The Hub handles the queued frames of one sidecar connection in order, and a pack receive holds that queue for its full length, validation included. Only the frames that `frameBypassesQueue` lists skip the queue, such as `ping` and the pack acknowledgements and rejections. A slow validation therefore delays the mail, events, control acknowledgements, stop reports and next push of that sidecar.
- Receive B's commit step can wait for the repository lock while receive A stages its pack. That wait is shorter than a whole receive, but it is not zero.
- Pushes from one sidecar can finish in any order. The ref moves only from the old tip each push names, so a push that finishes after the ref moved off its old tip, an older push included, is refused with the ref's tip, and the sidecar pushes again from that tip.

### Replacement and replay

Provisioner `ensure` and `destroy` calls have a 120-second default deadline, configurable through `operationTimeoutMs` on the allocation reconciler and workflow allocation service. The Hub supplies an abort signal and stops waiting at the deadline even if a provisioner ignores cancellation. An ensure timeout is an uncertain outcome requiring fencing and cleanup; a destroy timeout leaves cleanup pending and cannot authorize replacement. A late provider operation must still respect the provisioner generation fence.

One lease heartbeat spans the entire claimed reconciliation, including database transitions between provider calls and the final readiness write. Changing stages does not restart the renewal timer, and a pending renewal remains owned by that claim. Completion or cancellation makes its late response inert. Lease-validation query errors follow the lease-loss retry path. Readiness queries before connection waits and after ensure acceptance also obey the operation deadline and lease cancellation.

Several lookups can fail or stall without establishing that a worker is gone. Each is inconclusive and schedules a retry rather than a release:

- A readiness-query timeout schedules a retry without releasing the worker: a stalled identity lookup does not prove that the worker missed its connection deadline.
- A failed identity lookup is likewise inconclusive: the router reports it distinctly from an absent worker, the connection wait stays patient while its deadline remains and reports the failure rather than a missed deadline at expiry, and reconciliation retries instead of releasing. This includes identity revalidation inside the router connection wait; expiry of the outer operation deadline schedules a retry, while the router still reports an actual expired connection deadline.
- A notification lookup still pending at the connection deadline is also inconclusive; it retains admission capacity and allocation exclusion until it settles, even after the wait expires.
- The workflow-active check propagates identity lookup failures and a missing connection too, so neither can fail a deployment its sidecar may still hold or start a deploy over a live supervisor.

The scheduler slot is freed, but the allocation stays excluded from new claims until the underlying lookup settles, preventing duplicate stuck database reads. A fresh claim then performs a fresh readiness check. Sender deployment recovery queries use the same exclusion until their underlying reads settle, including after timeout or cancellation. Cancelled initialization queries keep the same exclusion: the scheduler slot is freed, but the allocation stays excluded and retains admission capacity until the initializer's underlying reads settle.

Release and replacement transactions use the bounded per-allocation connection queue. Cancellation, lease expiry, or the operation deadline frees the scheduler slot while the pending transaction keeps the allocation excluded from new claims. Claims recheck local work after returning so an older exclusion snapshot cannot overtake pending cleanup, reconciliation, or queries. A late claim that finds such work returns without parking and lets its lease expire. Lease loss, renewal errors, and lease-validation errors stop reconciliation without a parking write. The heartbeat stops and the existing durable lease and retry schedule govern the next claim; these paths do not add a fresh retry backoff. Unfinished tracked queries and writes keep their allocation excluded until they settle. A late committed transition advances the router's generation fence before the queued work settles and its exclusion clears.

Allocation reconciliation uses eight concurrent slots by default (`sidecarAllocationConcurrency` on `createHubServer`). Each free slot can claim work without waiting for a batch of other slots to finish. An admission limit equal to that concurrency setting (`maxConcurrentClaims` when constructing the reconciler directly) covers pending claims, active reconciliation, and allocations with retained readiness/recovery queries, lease-validation queries, lease renewals, or connection-event writes. When the limit is full, new claims wait for a later scheduler poll.

- Capacity is reserved before issuing a claim and retained through reconciliation, without a gap at the claim response. After cancellation or timeout, unfinished tracked work continues to count until it settles; active allocations count once even when they have pending queries or writes.
- Overlapping queries keep the allocation excluded and its capacity reserved until every query settles, including renewals that outlive a completed reconciliation.
- Claims exclude allocations still executing in the same Hub and allocations with pending connection-event writes. Late claim results never start reconciliation.
- Waiting to enter or finish initialization through that queue obeys cancellation, lease expiry, and the operation deadline. A cancelled waiter releases its reconciliation slot; its queued callback cannot run later, while already-started database writes retain their ordering until they settle. Unrelated allocations can proceed during that wait while admission capacity remains available.

Probe cleanup, workflow dispatch, and connection repair run on independent schedules. Periodic dispatch drains directly, independently of the guarded drain used by enqueue notifications. Both drains share an admission limit of eight unfinished attempts by default (`maxConcurrentDispatches` on `createWorkflowDispatchService`). Pending claims reserve capacity before querying; delivery and retry writes retain that capacity until they settle, even after timeout. Both drains exclude dispatches whose earlier delivery work is still executing, even after the database lease expires. Once a claim returns, delivery and retry writes are bounded by the remaining delivery lease (30 seconds by default), counted conservatively from the start of the claim. Expiry frees the drain while unfinished I/O keeps that dispatch excluded until it settles; cancellation checks after address, identity, and sender-key lookups prevent late sends. Provider, allocation claim, lease-validation, and allocation connection-wait deadlines share the `sidecarOperationTimeoutMs` setting.

The allocation reconciler uses database leases and retry timestamps rather than process-local jobs. Within a Hub, connection events and ordinary reconciliation completion share a per-allocation queue. A disconnect cancels the active attempt and invalidates its existing database lease. The readiness pass consumes connection notifications before starting initialization. A later connect schedules an immediate follow-up after successful initialization; failed initialization retains its failure details and retry backoff. Losing or failing to renew a lease cancels initialization. A local watchdog also cancels it if renewal never settles before the last confirmed lease expires. Successful renewals advance that deadline, while late results from cancelled or completed operations are ignored. Restore and deploy sends check cancellation, and publishing the initialization key requires the current unexpired lease. A single initialization attempt has no total deadline: each restore pack acknowledgement has a 120-second default timeout, and the deploy acknowledgement has a 30-second default timeout. Restore or preparation failures, which happen before the deploy frame is sent, retry the same generation at the capped backoff for 1 minute from the first failure; past that the Hub fails the deployment's runs and releases its capacity like any other unrecoverable loss. Failures after the deploy frame was sent remain uncertain and require fencing and release. Repository preparation and database work have no separate initialization deadline and can occupy a reconciliation slot while the lease remains current. Probe cleanup callers in one Hub share an in-flight operation and reread its current state before destruction. The `releasing` and `replacing` statuses both track durable cleanup obligations; the independent periodic scan retries them within the cleanup limits after transient failure or a Hub restart. It persists a sidecar identity and connect deadline before calling `ensure`, parks an accepted generation while waiting for its WebSocket, and wakes immediately on an exact-generation connect event. A disconnect starts the deployment's disconnect limit, the `maxDisconnected` of its lifecycle policy, which the allocation records, once its first deploy completed, and the first-connect window, the 2 minutes a newly placed sidecar has to connect, until then. A Hub start gives every allocated generation the same fresh window, since no sidecar could connect while the Hub was down, keeping a later first-connect deadline the generation already has. Work on a sidecar whose reconnect window was ended, by its provisioner or because a registered sidecar was revoked or unregistered, gets none. The runtime periodically repairs an allocated generation that has neither a live connection nor a durable schedule, without replacing a concurrent wake or reconciliation lease. If the deadline expires, the Hub atomically fails the deployment's active runs, deactivates their principals, advances the fence, and releases the uncertain worker. A sidecar that returns after that holds only a cleanup binding for the deployment: it cannot regain its routes or push workflow history. A cleanup disconnect timeout resumes removal on reconnect; exhausted retries and permanent provider rejections remain terminal. Unregistering or revoking a registered sidecar resumes a disconnect timeout, exhausted retries and a preparation timeout. Trigger enqueue transactions lock and revalidate the allocation, reread the authoritative Git lifecycle under that fence, and revalidate the deployment's SQL run state, so they cannot enqueue after either representation becomes terminal.

Before sending an allocated deploy, the Hub commits an `initialization_lease_id` on the allocation under the current accepted generation and unexpired reconciliation lease. Restoration and preparation happen before this reservation. The router rechecks cancellation and the exact socket after the reservation commits. A crash between reservation and send can conservatively require cleanup even if no frame reached the worker. A proven unsent failure of a confirmed reservation clears its own initialization marker, even after cancellation or loss of its reconciliation lease, provided the exact marker, allocation status, anchor identity, and accepted generation still match. If reservation confirmation is lost, the caller cannot prove its reservation and leaves the marker for conservative cleanup. Cancellation, disconnects, retries, and lease changes otherwise preserve the marker; a stale clear cannot remove a newer attempt or affect another generation.

An allocated supervisor's deploy acknowledgement does not publish its public key immediately. The Hub records the key as the active key of the deployment's run principal, stores the credential references, and clears the exact initialization marker in one allocation-locked transaction, rechecking lease expiry before committing the mutations. A later reconciliation with an outstanding marker fences and releases the generation before checking connectivity or restoring history. That cleanup requires the exact observed marker to remain present when the generation advances. A concurrent proven-unsent rollback instead requeues ordinary initialization checks; absence of the marker alone does not publish readiness. Readiness and dispatch require the marker to be absent, while bootstrap Git uploads remain permitted. Release consumes the marker atomically with the generation advance. A publication error whose transaction actually committed must not release the completed worker: cleanup revalidates the marker and key after acquiring the allocation lock, and completed initialization re-enters the normal callback to finish dispatch requeue and readiness. An active allocated supervisor without a completed initialization key remains uncertain and must be fenced and released, never redeployed in place.

Mail sent before initialization publishes its signing key is deferred under the allocation generation and reconciliation attempt. Cancellation leaves that mail pending because the key transaction may already have committed. A confirmed unsent rollback fails queued mail. A new reconciliation resolves the previous attempt's marker and key before waiting for a connection. A completed initialization releases its queued mail and a rolled-back one fails it; an outstanding marker leaves mail pending until fencing confirms failure, because the prior caller may still complete a proven-unsent rollback. A lost rollback response is resolved on a later claim, which finds neither a marker nor a key. A durable generation advance also clears an unfinished sender attempt, including when the cleanup transaction's response was lost. Late callbacks can settle only their own attempt. Deferred delivery carries the confirmed signing key so a newer attempt cannot capture the queued message or change its verification key. The Hub completes asynchronous delivery preparation before sending the sender key and mail consecutively on the same socket. The existing deferred-mail TTL remains the fallback if recovery cannot resolve the outcome.

Hub-originated triggers have a separate durable replay path in `workflow_run_dispatch`:

- Mail stores the immutable MIME bytes and the stable run's canonical step grants in the same transaction that commits the run's grants and links its run principal. The exact generation receives `run.grants` then `mail.inbound` on one FIFO WebSocket. The hub loads the run's committed grants each time it sends or redelivers the trigger, and the `run.grants` frame carries them. So a decision that commits after the enqueue rides the trigger. A run with no linked run principal gets no grants. When the lookup is not wired or its load faults, the frame carries the grants the trigger last carried: the stored snapshot on a first send, or the last loaded grants on a redelivery. Later trigger occurrences reuse that snapshot as their fallback; a grants-only reservation with no `RunStarted` event is still eligible for its first delivery.
- A mail row is keyed by the delivery key of its authenticated sender and its Message-ID, so two senders' mail with one Message-ID are two rows, and one sender's repeat with the same payload is queued once. A signal row is keyed by its `signalId`.
- A sidecar `mail.inbound.ack` proves only that the local inbox accepted the message. The ack names the authenticated sender and the Message-ID, and the Hub acknowledges only the row with the delivery key of those two values. The Hub retains the row until Git shows either the matching `RunStarted` event or a claim-check entry under `addresses/*/consumed/`: in an accepted workflow-run pack, at the enqueue itself when the claim-check entry is already there, when lifecycle recovery reconciles the deployment, or when the periodic dispatch projection pass visits it. An explicit supervisor rejection fails the dispatch instead of settling it.
- Signals store a validated `signal.deliver` frame and are redelivered with the same `signalId`. Approval decisions for provisioned deployments enqueue that frame in the same transaction that resolves the approval. There is no sidecar signal ack; the Hub settles the row only after an accepted pack contains the corresponding `SignalReceived` event.
- When a generation becomes ready, pending and acknowledged dispatches are requeued. Abandoned attempts remain stopped. Mail claim checks and signal ids make replay idempotent across a worker loss at any point in delivery.
- A terminal target run closes dispatches to that run after accepted ids in its log are settled. The anchor's terminal log closes dispatches to a still-live child only after the anchor's history is final, no pack projection is pending, and the pinned Git tree is still current. The history is final once the anchor's database row is terminal and its history no longer drains, or once its allocation is closed. A failed anchor status projection can otherwise leave the allocation able to accept a later child pack. The firing mail's claim-check receipt, which the sidecar commits after the terminal event, reaches the Hub while the history drains.
- Forced stop and unrecoverable allocation failure abandon outstanding attempts without asserting rejection. A bounded independent recovery loop scans abandoned attempts whatever the database run status, and can resolve them from later Git evidence. Mail used to resume an input gate is accepted through a `SignalReceived` event, just as an explicit signal is; a signal id never equals the Message-ID of a mail row in the same anchor, so the two kinds never share that record. A sidecar that predates the delivery key records a bare Message-ID in a claim-check entry, in `RunStarted.consumedMessageId`, or as the id of a `SignalReceived` on a control-plane signal name. A current sidecar records a bare Message-ID in the same places when it dispatches a legacy claim-check entry. For a sender-scoped entry, it records the delivery key in three places: the name of the claim-check entry under `consumed/`, `RunStarted.consumedDeliveryKey`, and the id of the `SignalReceived` on a control-plane signal name when the mail resumes an input gate. Bare Message-ID evidence settles every unsettled mail row of the anchor with that Message-ID, since a legacy entry de-duplicates by Message-ID alone. A control-plane signal id with the delivery-key prefix is key evidence: it names only the row with that key. The Hub refuses relayed mail whose Message-ID starts with the delivery-key prefix, so no legacy record holds an id with that prefix.

Run statuses and approvals have a matching obligation in `workflow_pending_projection`. Pack ingestion inserts a row before the receive can advance Git and deletes it after every newly terminal run, every approval wait change, and every dispatch the pack brings evidence of reaches a final decision, or when the receive is rejected before Git changes. A row that survives a failed projection or a failed receive is reconciled by the lifecycle sweep once it is older than a short grace: the Hub projects the deployment's dispatches from the tips of its accepted history, reads the deployment's accepted history at one pinned tip, settles the approvals of the runs still live against their event logs, records each run's terminal outcome (creating child rows it never recorded), confirms the tip under the allocation lock, and deletes only rows whose receive has finished in this process or belonged to an earlier one. A receive writes the ref last and nothing removes refs, so a repository without a ref never advanced and its row clears, while a missing repository under a receive's row fails reconciliation instead of clearing it; only rows the migration backfilled for deployments that may never have pushed clear on a missing ref. A confirmed stop records `cancelled` only once the Hub holds the ref tips the stopped worker reported and no row remains, so it cannot overwrite an outcome the worker committed or one the database has not seen yet. A stop the worker cannot confirm ends in allocation release instead, and `cancelled` is then recorded once no row remains, over whatever outcome the worker committed but never delivered. Unrecoverable allocation failure follows the same rule: while a row remains it records `infrastructure_failed_at` on the anchor instead of failing live runs, and the lifecycle sweep fails the runs still live, at that time, once reconciliation has cleared every row. Why the Hub failed the deployment is kept as `failure_code` and `failure_message` on its anchor and on each run it failed, which the run view reports after the allocation is released; the anchor's is cleared again when reconciled history settled the anchor first.

An approval is open only while its run can still take a decision. A run that ends, by its own terminal event, a confirmed stop, or a failed allocation, takes its pending approvals to `expired` in the same transaction that records its outcome, and closes their signal correlations. The end of a deployment, by its anchor run's terminal event, a confirmed stop, or a failed allocation, does this for every run of the deployment, whether the run is still live or ended earlier. A later pack of a history that still drains can still end a run the deployment's end left live, but no approval of the deployment opens again. An expired approval is not listed as pending, and a decision on it is refused as already resolved.

A run that is still going can also stop waiting on an approval: a loop or onTrigger container retires its wait when its body left the approval and went on, and a step that fails while it waits, as when it times out, retires its own, whether the step then retries, routes to its `onFailure` handler, or stays failed while other steps keep the run going. The runtime writes a `SignalAwaitAbandoned` event that names the approval in both cases. The Hub learns of this from the history the sidecar pushes. The push validator reports, for each approval a commit touches, the last `SignalAwaited` or `SignalAwaitAbandoned` event the commit adds for it, and pack ingestion applies them, commit by commit, in the transaction that holds the deployment's allocation lock and moves the ref. It reads once the signal correlations the changes can move, the open ones of the pack's runs and the expired ones the pack waits on again, replays the changes over them in that order, and writes only the net result: a retired wait expires its approval and closes its signal correlation. The statements under the lock therefore do not grow with the pack: a pack that adds no such event runs none, and one whose events move no approval costs the one read. Two packs settle their approvals in Git order, whichever connection carried each. None of this reads the run's history. Only the approval of the run whose log holds the event is touched, and only within that deployment. A run that waits again on an approval it retired gets it back as `pending`, so the approval follows the last word of its run's log. Nothing opens an approval again once the deployment's anchor run has ended, on a pack or in recovery. Every write of a deployment's approvals holds its allocation row: a registration, a pack's settle, a decision, a stop, a failed allocation, recovery, and a run's end. A pack writes its runs' ends after it let the row go, so each takes it again. No two of these writes run beside each other, so an anchor cannot end while another write opens one of its approvals. The sidecar resends a registration until the Hub acknowledges it. The workflow child tells the supervisor before a retire or the run's end is written for a run that registers approvals, whichever of its stores flushes it, the scheduler's flush of buffered events included, and the supervisor does the same before the end it writes for a crash-looping child, so the resends stop before that history can be pushed. A run spawned by another run registers no approval, since its parent relays its parks, so the stores that write only child and body runs send nothing. A registration still queued for a link that is down is dropped with them. The child's list of parked approvals for a re-registration after a reconnect or respawn is read from committed history, so it leaves out what the child released while that release's write had not landed; a respawned child reads only after the old child's writes settle. The Hub writes a registration under the same allocation lock, and only while the connection that carried it is still open and its run has not ended. A registration the Hub was still handling when the sidecar connected again writes nothing, and the sidecar registers its parked approvals again on the new connection. A registration is therefore not written after the pack that retired its wait. The expiry takes effect when the pack that carries the event is received, not when the run writes it. A decision made in between still resolves the approval, and the run ignores the signal.

The lifecycle sweep sends cancel and stop through the router. When the router holds no connection for the allocation generation, it fails the command with `WorkflowControlNotConnectedError`, which carries the time the sidecar has been gone since: the later of the router's creation and the last time the router lost that generation's allocated binding through a close or a detach. The router keeps that time in memory until the allocation is retired, so a Hub restart counts from the Hub start. For a run with `operator_cancellation_requested_at`, the sweep releases the allocation through the provisioner once that time is `operatorCancelReconnectGraceMs` (15 seconds by default) in the past, and records `workflow_cancel_unreachable`. Every other unreachable failure, and every expiry stop, keeps the stop grace. This grace is independent of the allocation reconciler's reconnect windows, which are usually longer, so an operator cancel can destroy a sidecar that would still reconnect. The release then waits for confirmed cleanup like any other forced release. See [Workflow lifetime and capacity retention](./workflow-lifecycle-policy.md) for the reconnect windows and the limits.

### Step state

Every agent step keeps its durable state (conversation turns, pending operations, token usage, reply-thread state, and the reply targets of turns parked on an approval gate) in the deployment's workflow-run repository at `runs/<topLevelRunId>/steps/<urlEncoded(key)>/state/`, under the deployment's top-level run, whichever run the step runs in. The key names the step's place in the deployment: its path of step ids from the top-level step down, joined with `.`, plus `[i]` for a map item. A top-level step's key is its step id, so `reply`, `section.reply` and `loop.summarize[2]` are keys. Step ids hold no `.`, `[` or `]`, so two places never share a key. The URL-encoded key names a directory, so it is limited to 255 bytes, the file-name limit of common filesystems. When it gates a deploy, the Hub checks the key of every agent step in the definition and in its inline bodies, and refuses the deploy when one is longer. The response is a 409 with the error code `invalid_workflow`, and its message starts with `step_place_keys_too_long`. It measures a map's key at the largest index an array item can have, 2^32 - 2. The workflow constructors always emit inline bodies. A hand-built definition can carry a `{ ref }` onTrigger or childWorkflow body, and the Hub does not check the steps of such a body. The sidecar checks each key again when the step runs, so a key that is too long in such a body fails the step at that time. The child derives the top-level run id from the deployment mailbox address, and it refuses to start when it finds another top-level run in flight. The layout is a directory of entry files (`entries/<bucket>/<n>.json`); its format and reconstruction live in `@intx/hub-sessions`. Each entry holds the turns it adds and the full metadata, and a new entry takes the largest number in the tree plus 1. Each commit of the inference loop, one for each cycle it records, adds an entry that also holds that cycle record. An entry without a cycle record is a base: the entry the settle of a turn adds, or the rolled-back state a rollback starts from. The state is the turns of every entry up to the last base, with that base's metadata; the entries after it are unsettled, because their turn failed or a crash stopped it. The Hub validates the subtree's layout and every entry a push adds, down to each turn and pending operation, since export and a failover host read its copy. An entry is never changed once written, and its number is never reused. Unlike the rest of the run directory, a push can delete an entry. The repository's history keeps it. Deployments created before step state moved here kept a single-step agent's state under a top-level `agent-state/` subtree; the Hub refuses a workflow-run tree that still carries it, so such a deployment must be redeployed. A turn is settled once its base is committed. An invocation's first commit deletes the unsettled entries. Over a state it rolled back or dropped pending operations from, the first commit deletes every entry instead and adds the rolled-back state as a base before its own entry, so a crash after it leaves that base to continue from.

The runtime commits the state with the run event that settles each turn, and the sidecar restores from it each time it rebuilds a step's inference loop, including on a replacement host the Hub restores a parked run onto (see [Workflow lifetime and capacity retention](./workflow-lifecycle-policy.md)):

- Every inference step, the step of a one-step workflow and a step in a child run included, builds its inference loop for each turn: each invocation restores the step's state, runs one turn, closes the loop, and hands the turn's change to the runtime, which commits it with the turn's run event. No inference loop stays live between turns. The step's workspace, its working directory, lives for one attempt: a retry starts with a new workspace and does not see the files of the attempt before it, and an approval resume in the same attempt keeps them. Each event of an onTrigger section is a new body run, so its body step gets a new workspace for each event. Only the conversation continues across attempts. A turn that fails, also on an abort, settles nothing: its entries stay unsettled, so the step's next invocation, a retry or the next run of its place, continues from the last base and not from the failed turn's partial work. A turn whose reply by mail was sent commits like any settled turn, and its record of the send on the connector thread commits with it. The step is not retried after the send, because a retry would send a second, different reply. If that commit fails, the step fails without a retry, and the next invocation does not see the turn: not its inbound mail and not its reply. The thread continues when the recipient answers, because their References name the thread. The runtime therefore records a step's output or approval park in the same commit as the turn's state. When a commit of the inference loop fails during a turn, when a turn that finished or parked cannot be settled, or when the loop fails to close after it, the step fails with its retries exhausted: its work already happened, so the runtime neither retries the step nor routes it to an `onFailure` handler. When the turn did settle, the failure carries its change, and the runtime commits the change with the `StepFailed`, also when the host is stopping. The scheduler never starts a handler off a failure that did not route. A failure whose handler a branch skips, before or after the unit fails, fails the run instead of going unhandled. The runtime writes the failure durably at once and then skips the handler's branch; a run that cannot write the skip ends without running the handler. A failure that never became durable, because the host was lost or the run log could not be written, leaves no trace that the turn ran, so recovery settles the step as one that crashed mid-turn, which does route to its `onFailure` handler.
- An agent step continues its conversation each time its place runs again: loop iterations, onTrigger events, a `childWorkflow` step run again, and retries of one place share its key, and a `map` item in a loop body continues the same index. The state is stamped with the invocation that wrote it: the run the step ran in, its step id, and its attempt. An invocation continues its own state as it is, which is how an approval resume finds its gate. Any other invocation continues the committed conversation without the pending operations and parked reply targets of the invocation that wrote it, since only that invocation can resume its gates. When that invocation's last turn parked on an approval, the conversation is rolled back to the start of that turn, which the state records as `parkedTurnStart`, so no turn is left on a tool call without a result. The conversation lives as long as the deployment's workflow-run repository: the same address and the same step path name the same conversation.
- A step does not park between turns. An interactive mail agent is an onTrigger section on mail whose body step sets `replyByMail: true`; each mail is a new body run. `step()` rejects a `triggers` key, which an earlier version used to re-arm a step between triggers. A deployed bundle inlines its own `@intx/workflow`, so a bundle built with an earlier version can still give a step the key; the live-to-inert projector refuses such a step with an error that names the step and onTrigger on mail. The Hub probe and the child's verified-definition loader both run the projector. A new deploy of such a definition fails at the probe. An existing deployment whose definition set `triggers` fails when its workflow child starts, before the loader compares the wire hash, and must be rewritten and redeployed; its conversation can move with the step-state export and import, from `reply` to `section.reply`. `runStep` also refuses to resume a step that a run log shows parked on an input channel. A deployed run never reaches that check, because its child fails first; the check protects runs in memory, such as `runLocal`.

Only the state in the repository survives a host loss. While a step runs, its inference loop works in an in-memory store that lives for one invocation, and each of its commits adds an entry to the repository before the loop goes on; a failed write fails the turn. The sidecar keeps no copy of a step's conversation under its data dir. A restore reads only the settled state: the turns up to the last base, rolled back when another invocation left a park. The runtime commits a turn's base with the run event that settles it. A crash before that commit loses the turn from the state, and the next restore continues from the last base, also on the same host; the repository's history keeps the turn's entries. The step's state and its approval park commit together, in the commit of the `SignalAwaited` that records the park in the run log. A crash before that commit leaves neither: the step is in flight in the run log, so recovery settles it as a crash mid-turn, and its state does not hold the parked turn. A crash after a turn sent its reply by mail and before that commit also leaves no record of the reply: recovery settles the step as a crash mid-turn, and the next invocation of its place does not see the turn or its reply.

Upgrade note: this version does not read some approval parks that earlier versions recorded:

- A park that an earlier version recorded only in its local store on a host. A sidecar from before committed step state recorded every park only there. This version keeps no local store, so it cannot read such a park.
- The park of a spawned run (a `childWorkflow` child or an `onTrigger` body) that an earlier version committed in the workflow-run repo under the run the step ran in. This version reads a step's state only under the deployment's top-level run.

After the upgrade, no host resumes such a park, not even the host that recorded it: a resume fails with a keying violation. While such a park exists, the parked-correlation listing fails for its deployment. Resolve or cancel such runs before you upgrade.

Tool output that the size cap spills out of a turn is part of the step's state. The turn keeps its truncated text and a `tool-output:///sha256-<hex>` marker. Each commit of the inference loop puts the spills that the invocation wrote since its last write at `runs/<topLevelRunId>/steps/<urlEncoded(key)>/state/tool-output/<2 hex>/<sha256>`, with its entry, and the settle puts any spill that no earlier write put. Each file is named by the lowercase hex SHA-256 of its bytes and filed under the first two characters of that name, so a spill the repository already holds is the same file. A spill is never changed once written, and a replace of the entries keeps the spills. A `read_file` of the marker reads the spill from the invocation's memory, or else from the committed state, so it also works in a later invocation, after a failover, and on a replacement host. An export holds only turns, so after an import the marker does not resolve.

A step can also carry a seed at `runs/<topLevelRunId>/steps/<urlEncoded(key)>/seed.json`: a `StepStateSnapshot` the Hub wrote for the step to start from. A restore that finds no committed state starts from the seed, and the step's first commit carries the seeded turns into its state directory. Only a `hub` principal adds a seed, and only as a valid snapshot; any push that changes or removes one is rejected.

`POST /workflows/deployments` imports state through its optional `stepState` field: a snapshot per step, keyed by the key of the step's place. Once the probe has approved the definition, the Hub checks every key against the frozen projection. A key without a `.` must name one of its top-level agent steps. A key with a `.` must be `<section>.<step>`, where `<section>` is a top-level onTrigger step with an inline body and `<step>` is an agent step of that body. The Hub rejects the deploy otherwise: a loop body step, a map item, a key with more than one `.`, a section that is not an onTrigger step, a body step that is not an agent step, and a step in a `{ ref }` body, whose steps the projection does not hold. Each event of a section runs its body again at the same place, so an imported body step continues the conversation at the first event, and a conversation exported from a top-level step can move to a body step of a new deployment, such as from `reply` to `section.reply`. A snapshot continues only on the model that produced it: the Hub rejects the deploy when an assistant turn records any model other than the one the step is pinned to, or records none, since it does not convert a conversation between models. A body step's model is the source the deploy pins to it in the body's `referencedDefinitions` entry. It closes a tool call left without a result with a synthetic error result, turns a safety-rating block into text, and drops an assistant turn left with no content. It rejects the deploy when the closed conversation has a tool result with no earlier call, or repeats a tool call or a tool result, since the step's reactor refuses every prompt built from such a conversation. The request itself is rejected when a snapshot carries a reply thread, since an imported step starts without one; a system turn, since the step keeps the system prompt its deployment approved; or a key the snapshot format does not declare, since export would return it. It is also rejected when the imported state carries a number JSON cannot represent, since the seed would record it as `null`, or nests deeper than 64 levels, since serializing the seed recurses once per level. It then writes the seeds to the deployment's workflow-run history before it creates the deployment's rows, so the deploy that follows restores them onto the sidecar with the rest of the history. The imported state stays plain client data: nothing links the new deployment to the run it was exported from.

Imported turns can name mail by its mailbox UID, since the mail tools address a message as `{ uid, mailbox }`, and those UIDs belong to the exporting deployment's mailbox. A snapshot therefore carries `mailboxUidNext`, the exporting mailbox's next UID, and the import writes the new deployment's initial mailbox index with the largest `mailboxUidNext` among its snapshots and a fresh `uidValidity`. The new mailbox numbers its first message from there, so an imported UID names no message and a tool call that uses one fails, instead of acting on an unrelated message that a fresh mailbox would have given the same UID. Mailbox UIDs are 32-bit, so an import accepts a `mailboxUidNext` of at most 2^31, which leaves the new mailbox at least 2^31 UIDs of its own; an export reports whatever its mailbox has reached.

An import carries no reply thread: every snapshot must set `connectorState` to `null`, including one exported from a step that had a thread. A thread's `replyTo` and `cc` would be whatever the client wrote, and an agent step that sets `replyByMail` sends the reply of each turn that answers thread mail to its active thread, so an imported thread would let the importer choose where the step's replies go without any tool the deployment was approved for. An agent step that starts without a thread starts one from the first mail it receives, and then replies only to senders that mailed its own deployment, and only on a turn that answers mail.

`GET /workflows/runs/:runId/steps/:stepId/state` reconstructs a step of the run from the Hub's copy of the repository and returns it as a `StepStateSnapshot`: its turns, token usage, and reply-thread (connector) state. The run must be a deployment's top-level run: the route resolves no other run, so a step of a run that another run spawned, such as a child workflow, cannot be exported. `:stepId` is a key under that run, and the route applies the import's rule to it: a top-level agent step's key, or `<section>.<step>` for an agent step in the inline body of a top-level onTrigger section. It reads the projection from the deployment's launch specification to check the key, and answers 404 for any other key, such as the key `m[2]` of a top-level map item, though that item's state also lives under the run. A live run's snapshot trails the agent by any turns the Hub has not received yet. Pending operations and parked reply targets are left out, since their correlation ids only mean something inside the run that registered them, and a spilled tool output keeps only the text the size cap left in its turn. A step that has not run since its deployment imported state for it exports its seed. The snapshot also carries the deployment's mailbox `uidNext` as `mailboxUidNext`, which bounds the mailbox UIDs its turns can name.

### Recovery boundary

The Hub does not recover a deployment it lost, apart from restoring a parked run onto replacement capacity (see [Workflow lifetime and capacity retention](./workflow-lifecycle-policy.md)). Otherwise a worker that stays disconnected past its deployment's disconnect limit, or whose current connection does not report a deployment whose first deploy completed, fails the deployment's live runs and releases its capacity, and the address is never deployed again. Hub-owned Git and database state (workflow event history, claim-check mail state, grants snapshots committed by the supervisor, every agent step's state, the secret-free launch specification, allocation state, and unsettled Hub dispatches) does not include arbitrary files in a POSIX workspace, Docker volume, `/tmp`, or an external isolation provider, or the tool output a step's size cap spilled out of its turns (see [Step state](#step-state)), and a worker that is only cut off from the Hub may still be running the deployment. Continuing the work means a new deployment.

An accepted pack settles the dispatches it brings evidence of in the allocation-locked transaction that moves its ref, next to its approval changes; the outcomes of the runs it ends are recorded after the lock is released. A mail enqueue takes the same lock, so mail queued before the receive is among the rows it settles, and mail queued after it checks Git itself, as described below. The settlement looks up only the rows the evidence names. The receive collects the evidence while it checks each commit the pack adds: claim-check entries under `consumed/`, `RunStarted` and `SignalReceived` events, and sealed event logs. Each kind counts only on the ref recovery reads it from: events and logs on `refs/heads/main`, claim-check entries on `refs/heads/events`. A claim-check entry that a later commit of the same pack prunes does not count: once pruned, its sender and Message-ID are free for new mail, so the entry cannot tell which delivery it settles. After the transaction, a signal to a run the pack ended on `refs/heads/main` settles from that run's whole log, which can hold evidence that reached Git without settling its row, or fails as `workflow_run_terminal` when the log does not name it. No signal can be queued for an ended run, and its log no longer changes, so this read needs no lock.

A settlement that fails keeps the receive's pending projection open. So does a receive cut short after its ref moved, by a Hub that stops, a failed commit, or a ref that cannot be synced, and a receive that moves its ref onto commits the store already held, such as commits of another ref, whose evidence it never collected. Lifecycle recovery projects the deployment's dispatches from the tips of its accepted history before it clears that row. It takes the row once the row is older than the 30-second grace it leaves to a receive that may still clear it, as it does for a failed approval or run outcome update, so a settlement that fails delays the dispatch outcome by that long. A release of the deployment's capacity or a confirmed stop takes the row at once, without the grace. A projection that fails does not hold back the run outcomes recovery decides: recovery still clears the row, and the periodic pass revisits the deployment until a visit succeeds.

An outcome whose claim-check entry is pruned before the Hub settles it is lost, an accepted limitation. Retention prunes an entry once the watermark passes the time its mail was received, so mail that sat in the inbox longer than the retention horizon, 24 hours by default, can be pruned by the next consume, in the same push or in one that arrives while a failed settlement waits the 30 seconds before recovery. Such a dispatch stays unresolved. It is delivered again when the deployment's sidecar next becomes ready, and the sidecar, which pruned the entry too, takes it as new mail; a deployment that ends first fails it as `workflow_run_terminal`. The same cause works the other way: a push that holds an entry the sidecar has since pruned still settles mail queued after the prune with the same sender and Message-ID, which the sidecar takes as new. Settling either case exactly needs a consumed entry that names the delivery it settles, not only its sender and Message-ID.

A sidecar records nothing new for mail it already consumed, such as mail relayed with the same Message-ID between sidecars, so no later push would settle that mail's row. After the enqueue transaction commits, the Hub reads the claim-check entry for the new row's delivery key or its bare Message-ID and settles the row at once. The read takes no repository lock, so the request does not wait behind a receive in the same repository: the tip it reads is at least as new as the enqueue, as a durable read's is, and only a read that finds an entry reads the ref again durably before the outcome goes to SQL. It does so for all mail whose Message-ID the caller chose, which includes all mail a workflow run signs: one the Hub minted for the request names no mail before its row, and the read lists every consumed entry the deployment retains. When the read fails, the periodic pass visits the deployment until a visit succeeds, and so it does when the deployment holds the mail in `processing/` with no entry yet, since a run may already have accepted it in a log the read does not cover. A sidecar pushes each ref on its own, so `refs/heads/main` can reach the Hub before `refs/heads/events`. A run's acceptance of mail that the read then finds in neither directory is not revisited; the row settles late, from the push that brings its consumed entry.

The periodic dispatch projection pass reads a deployment's whole history only for what final history alone decides: the unresolved dispatches of an ended deployment, and abandoned dispatches. It waits while the deployment has a pending projection open. It also visits each live deployment that recovery or an enqueue asked it to, until one visit succeeds, and at its first pass every live deployment with unresolved dispatches: those requests do not survive a restart, and older rows can have unresolved dispatches with no pending projection.

The lifecycle service repairs missed terminal projections from committed events and schedules allocation release from the saved retention policy. An independent loop enforces lifetime deadlines even while provisioning is blocked. Revoking an allocation lease releases the reconciler from a stalled provider call so it can process cleanup. The release API persists the same intent; the allocation reconciler calls the bound provisioner's `destroy` method. See [Workflow lifetime and capacity retention](./workflow-lifecycle-policy.md).

## Workflow Process: Supervisor/Child IPC

A deployed workflow runs in two processes per active deployment, and in the supervisor alone while the deployment is in standby. The supervisor lives in the sidecar — it holds the mail-bus identity for the deployment's addresses, owns the per-deployment Ed25519 signing key the hub trusts, and passes each run's grants to the child as a per-step credential snapshot. The workflow-process is a Bun child the supervisor spawns; it loads operator-supplied workflow code (tools, directors, agent prompts) and executes runs against the runtime adapters. The supervisor is the authoritative side; the workflow-process is the untrusted side.

The IPC between them is the airlock between those two halves. Per-frame crypto is what makes the airlock seal: nothing the child receives is acted on until its signature verifies under the supervisor's public key, and nothing the supervisor accepts from the child is acted on until it verifies: a control frame under the child's public key, an event frame under the shared HMAC key. The implementation lives at `packages/workflow-host/src/ipc/` with the threat model at the top of `packages/workflow-host/src/ipc/index.ts`.

### Why This Boundary Exists

The workflow-process runs code the operator deploys but the sidecar does not fully control: tool implementations, director prompts, agent harnesses talking to external APIs. The supervisor must continue to be trusted by the hub regardless of what happens inside the child, because the supervisor holds the deployment's credentials and signing keys. The IPC channels exist so the supervisor can hand the child everything it needs to run while keeping the credentials and the signing key inside the supervisor's own address space.

### Two Channels, Split By Cost And Rate

Each deployment gets two channels:

- **Control channel.** NDJSON over stdio, Ed25519-signed per direction. It has 18 frame types from the supervisor to the child and 17 from the child to the supervisor (`DownstreamFrameType` and `UpstreamFrameType` in `control-payloads.ts`). Downstream frames carry the child's `authority.set`, trigger fires, signal deliveries, drain, quiet checks, shutdown, grants and credentials updates, cancellation, mailbox notices, parked-correlation requests, `substrate.delta.request` (a request for the child's write delta), and the answers to the child's requests. Upstream frames carry the child's `definition` report, its `ready` signal and `resumed.runs`, answers to the supervisor's requests, terminal events, park notices and releases, recycle requests, and requests for substrate writes (`substrate.write-delta.request`), outbound mail, mail composition, mailbox changes, and mailbox calls. Low rate, high authority. Sending and receiving live in `packages/workflow-host/src/ipc/control-sender.ts` and `control-receiver.ts`; payload validation lives in `control-payloads.ts`.
- **Event channel.** A UNIX socketpair, HMAC-SHA256-authenticated with a 32-byte symmetric key derived at spawn time. Carries `InferenceEvent`s from the reactor (including the per-turn `reactor.turn.started` / `reactor.turn.ended` events). High rate. Sending lives in `packages/workflow-host/src/ipc/event-sender.ts`; receiving and payload validation live in `event-channel.ts`.

Each side signs control frames with its own private key and verifies incoming frames against its peer's public key, so the child cannot forge supervisor commands. Symmetric HMAC authenticates the event stream at reactor cadence — Ed25519 per frame at that rate would dominate runtime cost. The control receiver validates each payload against its message kind's schema. Those schemas and the `InferenceEvent` schema applied by `parseInferenceEvent` accept disjoint payload shapes: control schemas reject inference-event shapes, and the event schema rejects control-plane shapes, so a confused-deputy attack that smuggles a `drain` or `recycle` over the event channel fails at validation.

### Frame Envelope

Every frame on either channel carries `{ seq, channelId, payload }` inside the bytes that are authenticated. `seq` is a monotonic u64 counter the sender maintains per channel. `channelId` is the supervisor-minted channel identity. `payload` is the channel-specific JSON value. The wire format wraps the envelope with either `sig` (hex-encoded Ed25519, 64 bytes) on the control channel or `mac` (hex-encoded HMAC-SHA256 tag, 32 bytes) on the event channel. The envelope schema and canonical-JSON encoder live in `packages/workflow-host/src/ipc/envelope.ts`.

### Replay Protection

Two complementary mechanisms run side by side:

- **Monotonic seq per channelId.** The receiver tracks the highest seq seen and requires the next frame's seq to equal `highestSeq + 1` exactly. A repeat or decrease is a replay; a gap is a drop. Either crashes the receiver.
- **ChannelId rotation on every spawn and every recycle.** The supervisor mints a fresh 16-byte channelId via `crypto.getRandomValues` (hex-encoded) at every spawn and at every recycle (the `generateChannelId` helper in `packages/workflow-host/src/ipc/crypto.ts`). The receiver compares the incoming channelId against the current one byte for byte; any mismatch crashes the receiver. A frame from a recycled child's predecessor, or a frame captured from a previous channelId's lifetime, carries the wrong channelId and is rejected loudly rather than silently dropped.

The combination is what defends against frame replay across the spawn/recycle boundary that monotonic seq alone cannot defend against. The seq counter resets per channelId.

### Trust-Anchor Bootstrap

The spawn-time environment is the only channel the supervisor uses to hand trust anchors to the child. It carries three trust anchors, plus deployment identifiers and substrate config: `HOST_PUBKEY` (the supervisor's Ed25519 32-byte public key, hex), `IPC_HMAC_KEY` (the freshly minted 32-byte HMAC key, hex), and `IPC_CHANNEL_ID` (the freshly minted channelId, hex). The supervisor's Ed25519 private key never appears in env, never appears in any IPC payload, never appears in a log line, and never appears in an audit-log frame — it lives only as a 32-byte `Uint8Array` held in closure by the signing-key callback the supervisor wraps the control channel sender around. The env is constructed as a fresh object, with no `...process.env` spread that could accidentally propagate a private value the supervisor's parent put in its own env.

### Failure Stance

The child verifies every control frame against `HOST_PUBKEY`; the supervisor verifies every upstream control frame against the public key the child sent in its `definition` frame, and every event frame against `IPC_HMAC_KEY`. The contract on both sides is the same: any frame whose signature or MAC fails, whose channelId does not match the current one, or whose seq violates the monotonicity check is treated as a violation. The receiver calls a caller-supplied crash callback and ends the iterator. The supervisor's wiring promotes that crash to a process kill; the child does the same. Recycling brings the deployment back up cleanly with a fresh channelId.

The event channel's userspace buffer is bounded (default 1024 frames, exported as `DEFAULT_EVENT_BUFFER_LIMIT`). On overrun the supervisor logs the saturation and the workflow-process kills itself. The audit chain is built from forwarded `InferenceEvent`s; a silent drop of even one event would corrupt the chain in a way no downstream consumer could detect. Between corrupt-but-quiet and crash-and-be-noticed, crash wins.

### Supervisor Lifecycle And Bindings

The host-side supervisor implementation lives at
`packages/workflow-host/src/supervisor/`. The factory
`createWorkflowSupervisor(bindings)` takes a `WorkflowSupervisorBindings`
object whose shape is:

- `repoStore` — substrate-shaped `RepoStore` handle. The supervisor
  reads grants and commits events through this one handle; per-
  principal write-sites pass the principal kind explicitly rather
  than going through pre-minted "RepoStore views".
- `signAsPrincipal: (kind, payload) => SignedPayload` — host-owned
  per-principal signing callback. The supervisor never sees the
  principal's private key.
- `mailBus` — `MailBusBindings` (`registerAddress`,
  `unregisterAddress`, `subscribeMailForAddress`).
- `subprocessSpawner` — invoked once per spawn to launch the workflow
  child. Production closes it over `apps/sidecar/bin/workflow-child`
  with `Bun.spawn`; tests inject a mock.
- Per-deployment configuration: `substrateEnv`,
  `workflowRunRepoId`, `workflowRunRef`, `anchorRunId`,
  `deploymentMailAddress`.
- `layoutSteps(definition)` — derives the deployment's step ids from the
  definition the first child verified.

The supervisor's `spawn(opts)` method:

1. Mints a fresh channelId, HMAC key, and IPC Ed25519 keypair.
2. Builds the spawn-time env containing `IPC_CHANNEL_ID`,
   `IPC_HMAC_KEY`, `HOST_PUBKEY`, `DEPLOYMENT_ID`,
   `DEFINITION_HASH`, `MAILBOX_ADDRESS`, plus substrate-config keys
   the host injected. Never the private key, never the principal-
   signing key.
3. Invokes `bindings.subprocessSpawner` and constructs the control-
   channel sender + event-channel receiver against the returned
   handle's stdio / event-socket fds.
4. Awaits the child's `definition` frame, bounded by the ready
   timeout. The frame carries the inert projection of the definition
   the child verified, or the reason it could not load it. The
   supervisor hashes the projection and fails the spawn unless it
   matches `DEFINITION_HASH`: the child runs author code, so its own
   check does not vouch for what it reports. On the first spawn the
   supervisor passes the projection to `layoutSteps` and keeps the
   layout; every later child reports the same hash.
5. Reads the run's `credentialsSnapshot` through the `onRunStart`
   binding (see next subsection), sends the child
   its `authority.set`, and registers the deployment's mail address
   on the bus.
6. Awaits the child's `ready` frame on the control channel.
7. Forwards inbound mail as `trigger.fire` control frames; mail that
   arrives during `starting` buffers and drains in arrival order
   after `ready`.

Implementation lives in
`packages/workflow-host/src/supervisor/supervisor.ts`. The recycle
sequence is library code in
`packages/workflow-host/src/supervisor/recycle.ts`; see the Recycle
subsection below for the six-step contract and the five trigger
origins.

### Workflow-Process Child

The workflow-process child's runtime body is `runWorkflowChild`. It
lives in `packages/workflow-host/src/child/run-child.ts` and is the
single function each host's boot invokes through
`bootWorkflowChild`, which a Node process reaches through
`runWorkflowChildFromProcessEnv` (the process-boundary helper in the
same package). The signature is:

```ts
runWorkflowChild(opts: {
  env: SpawnTimeEnv;             // parsed spawn-time env
  definition: WorkflowDefinition; // the verified live definition
  closure: WorkflowClosure;      // the code the definition came from
  controlReader: NdjsonReader;   // supervisor -> child
  controlWriter: NdjsonWriter;   // child -> supervisor
  eventWriter: FrameWriter;      // child -> supervisor (InferenceEvents)
  bindings: RunWorkflowChildBindings;
}): Promise<RunWorkflowChildResult>
```

Every I/O stream and every substrate handle is injected. Nothing
inside the function reads `process.env` or reaches into a singleton;
the binary is the only component that crosses that boundary.
Integration tests bypass the binary and exercise `runWorkflowChild`
directly with mock streams and an in-memory substrate.

#### Lifecycle

1. **Load the definition.** `bootWorkflowChild` opens the closure
   `CLOSURE_REF` names through the host's opener, evaluates it once,
   verifies it against `DEFINITION_HASH`, and sends the supervisor a
   `definition` frame with the inert projection it verified, or with the reason
   the closure did not load or verify, before it exits. The frame is
   the first one the child signs: it carries the child's public key.
   The substrate factory and `runWorkflowChild` run the verified
   definition, and `runWorkflowChild` then imports the directors,
   loops, actions, and plugin entries it names. A throw in one of
   those reaches the supervisor only as the control channel ending
   before `ready`.
2. **Open the IPC channels.** The control channel is the
   `receiveControlChannel` iterator the supervisor's `createControl
ChannelSender` writes against; the event channel is the
   `createEventChannelSender` the child publishes to.
3. **Construct `WorkflowRuntimeEnv`.** Each in-flight run gets a
   per-run `BlobSubstrate` and `SignalChannel`; the per-deployment
   `RepoStore` adapter and the host-process `Scheduler` singleton
   are shared. The `authorize` slot is the credentialsSnapshot-backed
   closure documented below.
4. **Authority.** The child reads its first control frame, which
   must be `authority.set`, and fails otherwise. The frame carries
   the run's grants snapshot (or none) and the supervisor's merged
   credential mirror, and replaces the child's snapshot and material
   cell. Every spawn path sends it before the child resumes any run.
   When the supervisor cannot read the grants, the frame's snapshot
   is null, and a step that needs grants fails closed.
5. **Self-discovery.** The child enumerates `runs/<runId>/` under
   the workflow-run repo's working tree, calls `resumeFromLog` for
   each run whose log lacks a terminal event
   (`RunCompleted`/`RunFailed`/`RunCancelled`), and invokes
   `runtimeRun(env, definition, { resumeFromEvents })` for each one
   it surfaces. The runtime body's resume path re-arms unfired
   timers, pending awaits, and uncancelled children from the seed log.
   Self-discovery runs before `ready` so a fresh `trigger.fire`
   cannot race ahead of a resume.
6. **`ready`.** The child holds every other upstream control frame
   until it has sent `definition`, `ready` and `resumed.runs`,
   because the supervisor accepts nothing else first and seeds its
   cohort tracking from `resumed.runs`. A due timer or a resumed run
   that writes during startup therefore waits. The child emits a
   signed `ready` control frame back to the supervisor via the same
   `createControlChannelSender` shape the downstream uses, signed
   under the keypair whose public half rode the `definition` frame.
7. **Control-loop.** The child consumes the receiver iterator:
   - `trigger.fire` -> fire the deployment's top-level run only when its durable event log is absent. A live log is recovered, and a terminal log is rejected rather than cleared.
   - `authority.set` -> replace the snapshot and the material cell. A
     null snapshot clears the snapshot; a frame without the `snapshot`
     field keeps it and replaces only the material.
   - `grants-updated` -> swap the active credentialsSnapshot.
   - `credentials-updated` -> merge into the material cell.
   - `drain` -> flip the drain controller's signal.
   - `signal.deliver` -> commit the signal as `SignalReceived`. A frame
     with a `requestId`, like a `trigger.fire` with one, is answered with
     `input.taken` once the commit settles, saying whether it committed,
     so a standby request waits for it. A log that already ended takes no
     signal, and the answer says so. The dispatch that delivered a mail
     consumes it only once that answer says committed; a declined mail is
     rejected if the committed log shows its run ended, and otherwise fails
     the dispatch, which puts it back in the inbox and delivers it again, rejecting it after five failed attempts. A signal for a park a
     resumed run holds waits until the run parks on it again, the run ends, or the
     process goes quiet: landing during the resume would move a step the
     run has just read as parked.
   - `quiet.request` -> make every buffered event durable and answer
     whether every run only waits on input from outside, with the
     earliest timer the scheduler has queued; with `wait`, answer once
     that holds. A run that has ended answers `ended`, and a check that
     fails answers with its error; either refuses the standby request.
     A check still waiting when the next one arrives is dropped
     unanswered, since the supervisor gave up on it.
   - `shutdown` -> stop the host scheduler, abort the child's host stop
     (parked runs detach; active step and action invocations are
     aborted without writing failure events, except the `StepFailed` of
     a turn that settled), cancel pending substrate
     writes and exit the loop.

#### Trust Anchors

The spawn-time env (`SpawnTimeEnv`) carries:

- `IPC_CHANNEL_ID` -- supervisor-minted channelId per spawn.
- `IPC_HMAC_KEY` -- 32-byte shared HMAC key for the event channel.
- `HOST_PUBKEY` -- the supervisor's Ed25519 public key for verifying
  inbound control frames. **The supervisor's private key never
  appears in env, never appears in any IPC payload, never appears
  in a log line.** It lives only in the supervisor's address space.
- `DEPLOYMENT_ID`, `DEFINITION_HASH`, `MAILBOX_ADDRESS` --
  per-deployment identifiers the runtime body uses to attribute
  every committed event back to the owning deployment.

`parseSpawnTimeEnv` validates the env at the boundary and returns
the typed struct; missing keys, malformed hex, or off-size byte
payloads throw before the child opens IPC.

#### CredentialsSnapshot-Backed Authorize

The child's `WorkflowAuthorizeFn` closure captures a mutable
`CredentialsSnapshotRef`; every authorize call looks up the
originating step's grants by `stepId` and delegates to a
host-supplied `GrantEvaluator`. A `grants-updated` control frame
swaps the snapshot in place, so subsequent steps see the fresh
grants without reconstructing the runtime env. The initial
snapshot arrives in the child's first control frame,
`authority.set`; the closure raises if a step's authorize fires
while the run has no snapshot.

A spawned child run (a `childWorkflow` child or an `onTrigger` body)
authorizes against its cap applied to its parent's current grants: the
top-level run's live snapshot for a child of the top-level run, and
the parent rung's capped grants for a deeper child. The child holds
what a new spawn of the same body would hold, so a grant the top-level
run loses, regains, or changes (an effect, a condition, or a standing
decision) reaches the child on its next tool call or step. The child's
`grants.json` is its birth record and the input that the birth record
of a later spawn from it is filtered from; no inherited run authorizes
against the file. A loop iteration runs on the env of the run that
encloses it, so it authorizes as that run does. A grant change
reaches a live child when the top-level run's grants update arrives:
the hub sends the run's committed grants ahead of each signal delivery
and each trigger, and the supervisor sends them again in
`authority.set` when the run child restarts. An `always` decision on a
call that matched a wildcard `tool:*` `ask` changes nothing at any
level, because the hub changes only a `tool:<name>` grant that matches
the tool name exactly. Two
grant sends for one run can arrive out of order: a send that loaded
the grants earlier can arrive later. The run then holds the older
grants until the next send, and it can ask again.

#### Channel-To-Loop Mapping

- **Control channel.** Both directions. The supervisor sends the
  downstream `ControlPayload` variants (among them `authority.set`,
  `trigger.fire`, `signal.deliver`, `drain`, `quiet.request`,
  `shutdown`, `grants-updated`, and `credentials-updated`), and the
  child sends the upstream variants (among them `definition`,
  `ready`, and `resumed.runs`). The child verifies every inbound
  frame against `HOST_PUBKEY`, and the supervisor verifies every
  upstream frame against the child's public key; each receiver
  iterator crashes the loop on any signature/channelId/seq
  violation.
- **Event channel.** Child -> supervisor. Carries `EventPayload`
  (InferenceEvents the harness emits). The child authenticates
  every outbound frame with HMAC under `IPC_HMAC_KEY`; the
  supervisor's `receiveEventChannel` verifies the same way.

#### Thin binary per host

`@intx/workflow-host` ships the runtime logic as a library; the
package itself does not ship a `bin` entry. Each host owns the
binary the supervisor's `subprocessSpawner` invokes, and the
binary is a thin entry script (~5 lines: a `bun` shebang, an
`import` of `runWorkflowChildFromProcessEnv`, an `import` of the
host's substrate factory, an `await` of the helper).

The substrate factory is the host-owned slot. It is a callback
typed `(env: SubstrateFactoryEnv) => Promise<RunWorkflowChildBindings>`
that closes over the host's concrete infrastructure: the
substrate-shaped `RepoStore`, the host-process scheduler
singleton (adapted via `adaptHostScheduler` to the runtime's
`Scheduler` shape), the production `invokeStep` and `spawnChild`
adapters, the host's grant evaluator, and the IPC upstream
signing key. `SubstrateFactoryEnv` is a narrow typed struct (the
parsed `SpawnTimeEnv`, the verified definition and its closure, the
child's IPC bridges, and a `substrateConfig` record listing the keys
the host's binary called out); the factory never sees
`NodeJS.ProcessEnv` directly.

Each spawn seam also declares `hasUpstreamSignalResolver` on the
runtime env it builds, and the value is a per-seam judgement no
type can make. Declare `true` where an answer can reach the run:
the deployment's own addressable run, a suspendable body whose
container relays a decision back down, and a `childWorkflow` child,
whose parent drives it across parks and relays each one onto the
parent. The child stays unaddressable. The field is required, so an
omission is a compile error. A `childWorkflow` spawner forces `true`
rather than inheriting the parent's flag: a parent `false` would
refuse a gate the relay can answer. A run that still sets the flag
`false` refuses an untimed park and writes no suspension of its own.
A child whose flag was forced true may already have recorded its await;
the refusing parent's failure tears that child down.

The in-tree seams are the worked example. `buildRuntimeEnv`
(`packages/workflow-host/src/child/run-child.ts`) declares `true`
for the deployment's own run. In
`packages/workflow-host/src/child/substrate-factory.ts`,
`createSidecarRunChild` and `createSidecarSpawnSuspendableChild`
both declare `true`.

For process hosts, the spawner closes over the host's binary path
statically. In the sidecar (`apps/sidecar/src/workflow-child-spawner.ts`)
the resolution lives in a load-time constant computed via
`import.meta.resolve("../bin/workflow-child")`; the same pattern applies to
any alternative process-based sidecar implementation.

The in-tree sidecar's substrate factory is
`packages/workflow-host/src/child/substrate-factory.ts` and the binary
is `apps/sidecar/bin/workflow-child`. An alternative-sidecar
implementer ships its own factory + binary and closes its
`SubprocessSpawner` over that binary (or spawns an isolate/worker without
a binary at all).

#### Drain semantics

The runtime uses `shouldAbortForDrain` in
`packages/workflow/src/runtime/drain.ts` to decide whether a drain
should abort a step. Steps with `drainBehavior: "wait"` ignore drain
but still respond to run cancellation.

1. **Step lifetime.** `createStepAbort` checks for an existing drain and
   listens for a new one, so a step can abort while the scheduler waits.
   Each runner detaches its listeners when it settles.
2. **Retry-between-attempts inside `runStep`.** A long-running
   workflow that hit `StepFailed` and committed `AttemptScheduled`
   is asleep inside `waitForTimer`. The site after `waitForTimer`
   returns and before the next attempt's `invokeStep` runs is the
   point where the runtime can short-circuit cleanly without
   re-entering a fresh agent invocation that the supervisor would
   then wait on to wind down.
3. **`waitForTimer`.** The event-sourced timer wait subscribes to
   the run's log tail. It checks the drain policy at entry and when
   the signal fires, ending the subscription for a `"cancel"` step.
4. **`parkOnSignalResult`.** The signal-channel await is the
   human-in-the-loop site. `awaitSignal` defaults to `"wait"` so
   the typical pause sits through drain untouched; an author who
   explicitly opts in via `drainBehavior: "cancel"` gets the
   short-circuit at entry and again on `drain.signal` mid-await.
   What drain can meet under a `childWorkflow` is the spawn step the
   relay sits on, not a step inside the child. That step defaults to
   `"wait"`, so the drain signal does not abort it. That covers the
   whole time the step is in flight, including a parked relay and a
   child that is still mid-step. An explicit `"cancel"` still aborts
   the child through `localAbort`. The child's own `drainBehavior` is
   not what drain consults. A run whose env declares
   `hasUpstreamSignalResolver` false still refuses an untimed park
   before it suspends, so the only pause drain finds in that run is a
   timed one, which its own timer ends whatever drain decides.

`"wait"` vs `"cancel"` is declared per primitive. The constructors
in `packages/workflow/src/definition/primitives.ts` set the
defaults: `step`, `sleep`, `action`, and `loop` default to `"cancel"`
(long compute should not block a redeploy past the drainTimeout), and an
explicit `drainBehavior` wins. `childWorkflow` defaults to `"wait"` because drain
consults the spawn step for the whole time it is in flight, and a
local abort would tear the child down. `awaitSignal` defaults to
`"wait"` (human-in-the-loop pauses are the canonical case the spec
calls out, and operators do not want them silently cancelled at
redeploy). `onTrigger` defaults to `"wait"`, so drain does not cancel a
live interactive section. `map`'s outer node carries no `drainBehavior` -- its
inner step carries its own. `gate` and `escalation` are
non-blocking and resolve as `"cancel"` for short-circuit purposes
only.

The supervisor's drainTimeout accumulator lives in
`packages/workflow-host/src/supervisor/drain-timeout.ts`. Default
`drainTimeout` is 60 seconds (`DEFAULT_DRAIN_TIMEOUT_MS`),
operator-overridable per deployment. The accumulator ticks against
wall-clock time only while the supervisor believes at least one
`"cancel"`-behavior step is in flight; it pauses when every live
step transitions to `"wait"` behavior and resumes when cancel-mode
work reappears. Time spent paused does not consume the deadline.

On `drainTimeout` expiry the accumulator hands a
`CancelRequested{origin: "supervisor-drain"}` event to the
supervisor's injected `commitCancel`, which signs it and commits it
as the supervisor's own cancellation. The runtime body observes the
commit through its existing cancel-cascade path; no special
drain-aware cancel branch is needed in the runtime body.

The canonical observable sequence at the in-process layer (asserted
in this package's tests via `subscribeKind` against a fake
`RepoStore`, and at the end-to-end layer by the I3 integration
test) is:

1. `drain` issued (host command, not a workflow-run event).
2. Steps in `"wait"` mode commit nothing during the drain window.
3. Steps in `"cancel"` mode: `drainTimeout` accumulates; on
   expiry, `CancelRequested{origin: "supervisor-drain"}` appended
   to the workflow-run log.
4. `CancelPropagated` appended for each non-terminal step
   (runtime-body cascade).
5. `RunFailed{reason: "cancelled"}` / `RunCancelled` appended
   (terminal).
6. Workflow-process exit observed by the supervisor.

Child-workflow drain coordination splits two ways:

- **Same-deployment children** run inside the same workflow-process
  as the parent. The child does not share the parent's
  `DrainController`. Its controller's signal never aborts, so a step
  inside the child keeps running when the deployment drains. Drain
  consults the spawn step on the parent. A cancel of the parent run
  still records `ChildCancelRequested` and cascades through the
  runtime body.
- **Cross-deployment children** run under a different deployment
  with its own supervisor and its own drain accumulator. The
  parent's `ChildCancelRequested` event lands on the parent run's
  log; the cross-deployment child's supervisor handles the
  resulting mail as a `supervisor-operator` cancellation in its own runtime.

A parked `childWorkflow` is one of those same-deployment children. The
relay sits on the spawn step. That step defaults to `"wait"`, so the
drain signal does not abort it, whether the child is parked or still
mid-step. An explicit `"cancel"` still aborts the child through
`localAbort`. The child's own `drainBehavior` is not what drain
consults. A parked child survives a process restart. Resume reattaches
the same child run from its log and reestablishes the relay on the spawn
step, and relays a park still queued at the restart. The child stays
unaddressable; the parent is the resume root.

#### How a child park reaches the addressable run

A run can be answered from outside only at the deployment's single
addressable run. A `childWorkflow` child carries no address, and the hub
refuses to deliver a signal to any other run id. The spawning step drives
the child across parks and relays each one onto the parent: an approval,
carrying the body's snapshot, and an author `awaitSignal`. A gate inside a loop in the child climbs the same way, one
layer at a time, until the park is on the deployment run. That is the run
the hub approval is registered against, and the run an operator signals.
The spawn step awaits one signal at a time. A second park that is already
live in the child stays queued until the decision for the first is relayed
down. A queued park whose gate has already moved on is not given a signal
that arrived while it waited.

The env carries `hasUpstreamSignalResolver`, set by the seam that spawns
a run. The runtime refuses an untimed park on a run whose flag is false,
and that run writes no suspension. A `childWorkflow` spawner forces the
child's flag true: the parent relays, and inheriting a parent false would
refuse a gate the relay can answer. The child may already have written
its own `SignalAwaited`; the parent's refusal then tears the child down.
A loop or `onTrigger` body still inherits its container's flag. An input
park in a `childWorkflow` child, a loop body or an `onTrigger` body is
rejected rather than relayed.

A timed gate is exempt. Its scheduler timer resolves it in process, so
it needs nothing upstream.

A parked child survives a process restart. Resume reattaches the same
child run from its log and reestablishes the relay on the spawn step. A
park still queued at the restart is relayed then too; for an approval, the
snapshot comes from the parked step's stored state, through the env's
`loadParkedApproval`, and a resume without one fails the spawn step. The
child stays unaddressable; the parent is the resume root.

A step parks on one correlation at a time. Its reactor holds each turn to
one gate of any type and refuses a second suspend in the same turn
(INFERENCE.md § Gates). The runtime parking of a step, the correlation
that `send()` reports, and the connector router's map of parked turns by
correlation ID all depend on that limit.

A step runs one turn per invocation. A step that is aborted mid-turn fails
at once: the step invoker rejects the step with the abort and closes the
step's agent, and the close aborts the turn's model call or tool batch in
the reactor. A turn that fails settles nothing: its entries stay unsettled,
so the next invocation of the step continues from the last settled turn.

#### Recycle

Recycle is the supervisor's "same definition, fresh process" path,
implemented as library code in
`packages/workflow-host/src/supervisor/recycle.ts` and consumed by
the supervisor object's `recycle()` method.

**Same definition only.** Recycle uses the SAME definition -- the same
materialized source closure and the same workflow-asset repo. A deployment
keeps that definition for its life: a new workflow definition or different
agents need a new deployment. The recycle module never refetches the source
closure, never consults an updated workflow definition, never re-resolves
agents. The module header documents the invariant loudly. The recycle module
must not grow a "maybe also refetch the definition" mode -- that would let a
recycle silently change what a deployment runs.

**Six-step sequence (locked):**

1. **`drain`** -- the supervisor sends the existing `drain` control
   mail. The child's `DrainController` signals the active step listeners
   immediately, even while the scheduler waits.
   `drainTimeout` escalation applies normally -- the supervisor's
   drain-timeout accumulator runs orthogonally and commits a signed
   `CancelRequested{origin: "supervisor-drain"}` if cancel-mode work
   outlasts the deadline. The recycle path does NOT reimplement
   drain; it consumes the supervisor's existing `drain()` primitive.
2. **`kill`** -- the supervisor terminates the workflow-process child
   via the injected subprocess spawner's `SubprocessHandle.kill`
   surface. SIGTERM first; if the child does not exit within
   `DEFAULT_KILL_TIMEOUT_MS` (operator-overridable), the recycle
   path escalates to SIGKILL. The injected spawner owns the Node
   primitives; the recycle path never reaches into them directly.
3. **`respawn`** -- the supervisor mints a fresh 16-byte hex
   channelId via the same `generateChannelId` helper the initial
   spawn uses, generates a new 32-byte HMAC key, mints a fresh
   Ed25519 IPC keypair, and spawns a new Bun child via the same
   subprocess-spawner binding. The new IPC anchors flow through
   spawn-time env exactly as the initial spawn's anchors did.
4. **`self-discover`** -- the new child runs its existing
   self-discovery on spawn (the same code path the initial-spawn
   case uses). The recycle path does not coordinate this step.
5. **`resume`** -- self-discovery resumes any in-flight runs from
   the workflow-run log. The runtime body's seed-events path
   re-arms timers, pending awaits, and uncancelled children.
6. **Mail buffer drain** -- the supervisor drains its buffered mail
   into the new child over the control IPC. Inbound mail that
   arrived during the kill/respawn gap was buffered in the
   supervisor's queue; this step replays it in arrival order as
   `trigger.fire` control frames. Subsequent inbound mail bypasses
   the buffer and forwards immediately.

**Mail address ownership across the gap.** The supervisor holds the
mail-bus registration across the recycle via the injected mail-bus
binding. No re-register, no unregister, no subscription cycling.
Inbound mail during the kill/respawn gap buffers in the supervisor's
bounded queue (`MAX_BUFFERED_MAIL`, 256 messages). On saturation the
recycle path surfaces a loud error rather than silently dropping
inbound mail -- a saturated buffer indicates either an upstream
stuck on the deployment or a recycle stuck partway through, and
either case is one the operator must see. Once the new child emits
`ready`, the supervisor drains the buffer over control IPC.

**ChannelId rotation per the IPC contract.** Every respawn mints a
new channelId via `generateChannelId` (16 bytes from
`crypto.getRandomValues`, hex-encoded). The new channel's receiver
crashes on any frame carrying the predecessor channelId -- a stale
frame is by construction either a replay or a programming bug, and
crashing on mismatch is the only honest response. The seq counter
resets per channelId because the IPC contract pins seq monotonicity
to the channelId's lifetime; the rotation is what defends against
frame replay across the recycle boundary that monotonic seq alone
cannot defend against.

**Five trigger origins funnel through `triggerRecycle(reason)`:**

- **Operator command.** A host calls the supervisor's `recycle()`
  method, which delegates here with origin `operator`. No in-tree
  host calls `recycle()`, and the Hub has no recycle API, so this
  origin is not reachable in production.
- **Supervisor policy.** A periodic check inside the supervisor
  (`createRecyclePolicy`) wakes on the configured interval
  (default `DEFAULT_POLICY_INTERVAL_MS`, ~1 minute) and evaluates
  the configured bounds: `maxUptimeMs`, `maxRssBytes`,
  `maxGrantsAgeMs`. Defaults are unlimited (the bound is disabled
  unless the operator sets a threshold). The in-tree sidecar wiring
  passes no `recyclePolicy`, so the sidecar arms no policy check. On a threshold trip the
  policy calls `triggerRecycle` with origin `policy` and a reason
  naming the tripped bound. Each child gets its own check, armed
  when it starts, so `maxUptimeMs` measures the running child; a
  deployment in standby has no child and no check.
- **Workflow-process self-initiated.** The child sends a
  `recycle.request` payload over control IPC when its own self-
  check decides it needs to be recycled (an internal consistency
  error it can't recover from, a watchdog tripping). The
  supervisor's upstream control-channel reader recognises the
  variant and funnels into `triggerRecycle` with origin `self`. The
  IPC payload union extension is the only contract change recycle
  introduces; the envelope, signature, and channelId/seq rules are
  unchanged.
- **Crash respawn.** A child that exits unexpectedly is respawned
  with origin `crash` once the respawn backoff has elapsed.
- **Wake.** A child in standby is respawned with origin `wake` for
  mail, a signal, a cancellation, its earliest pending timer, or
  `wake()`.

All five origins land in the same code path. The origin tag and the
reason string are the only origin-specific data it carries forward. A
crash respawn and a wake drain nothing, since their child is already
gone, and the first wake of a deployment restored in standby has no
child to stop and skips the replay its boot already made.

#### Placeholders And Future Work

The signal-channel seam is constructed per run with an empty
`RunState` reader -- a pre-await signal still resolves through the
live `subscribeKind` tail, but a resume-rehydrated queued signal
needs the runtime body's `RunState` reader plumbing, which lands
when the per-run state-machine reader is wired into the child.

### Deploy Routing

The sidecar's deploy router is the single ingress for inbound
`agent.deploy` frames. The hub-link surface at
`packages/hub-agent/src/ws/hub-link.ts` consumes a `DeployRouter`
binding whose production implementation is `createSidecarDeployRouter`
in `packages/workflow-host/src/deploy/workflow-host-wiring.ts`. Routing lives on the
router side of the seam; the hub-link hands the frame off and folds the
returned public key into the outbound `agent.deploy.ack`.

Every deploy stages through the workflow-run substrate. The frame carries a
source-ref pin. The router checks that it can build every inference source
the frame pins, lays out the frozen closure without evaluating it, constructs
a fresh per-deployment workflow-host supervisor and drives its `spawn(opts)`
lifecycle: key minting, workflow-process child spawn via `subprocessSpawner`,
the child's definition report, its first `authority.set`, mail-bus registration and the IPC ready
handshake. The long-lived sidecar process keeps every module it imports, so it
never evaluates the workflow's code: everything it does with the definition --
the structural check against the frame's sources, the step ids, the
inbound mail policy -- works from the projection
the child verified, after the supervisor checks it against the approved hash.
A closure that fails, throws or hangs while loading fails only its own deploy
or restore.

A frame without a `workflow` fails frame validation -- there is no in-process
deploy path. A single agent deploys as a single-step workflow whose
lone step IS the deployment head (`formatRunAddress` in
`packages/types/src/agent-address.ts`), so single- and
multi-step deployments run the same supervised-child topology and
differ only in step count.

Run-lifecycle events (`RunStarted` / `StepStarted` / `StepCompleted` /
`RunCompleted`) are committed by the workflow-process child from its own
address space against the workflow-run repo; the supervisor does not
commit them in-process. The supervisor's surviving run-event work is
compaction: once a run terminates it folds that run's per-event blobs
into one combined log
(`packages/workflow-host/src/supervisor/run-event-compaction.ts`).

The workflow-run repo's substrate `repoId.id` is constrained to
`/^[a-zA-Z0-9_-]+$/` (`SAFE_REPO_ID` in
`packages/hub-sessions/src/repo-store/types.ts`), which the
run-address shape (`run_<id>@<domain>`) does not satisfy. The sidecar
wiring derives the deploy-phase repo slug by substituting disallowed
characters with `-`; see `workflowRunRepoIdForAddress` in
`packages/types/src/workflow-run-id.ts`. The supervisor principal's
`anchorRunId` and the workflow-run `repoId.id` are kept equal so the
workflow-run kind handler's principal-vs-repo authz check holds for
every supervisor-authored event commit.

The `HubTransport` mail-bus adapter the supervisor consumes lives in the
`@intx/workflow-host` package proper
(`packages/workflow-host/src/mail-bus/`) so an alternative-sidecar
implementation can reuse it without forking the wiring.

### CredentialsSnapshot Assembly

The sidecar's `onRunStart` binding assembles a per-step grant snapshot for a
run over the step ids the host hands it, and the supervisor sends the result in
each `authority.set`. The assembly is `assembleRunCredentialsSnapshot` in
`packages/workflow-host/src/deploy/workflow-host-wiring.ts`; the snapshot type
and its hash live in `packages/workflow-host/src/supervisor/credentials.ts`.

The domain is the deployment's FLAT STEP-ID NAMESPACE, which is wider
than the definition's own `stepOrder`: a `loop` body runs in-process as
a child run inheriting the parent's env, so a body step authorizes
against this same snapshot under its own plain step id. The host owns
that widening because it is the layer that holds the definition --
`inertFlatNamespaceStepIds` in `@intx/workflow-deploy` computes it from
the inert projection the child reported, and the sidecar's deploy router
feeds the result to the snapshot assembly. A step id absent from the snapshot is unrecoverable at the child's
authorize (it throws rather than denying), so the producer, not the
consumer, owns totality. An `onTrigger` section or `childWorkflow` body
is NOT part of this namespace: it is lifted to its own definition and the
sidecar mints it a fresh snapshot of its own when it builds the spawned
child's run env.

- Every step holds its run's one grant set. The Hub delivers it in `run.grants`
  frames, and the sidecar keeps it in the run's grants file,
  `runs/<runId>/grants.json`. A run with no file yet gets no snapshot, so a step
  that needs grants fails closed.
- `assembleRunCredentialsSnapshot` hashes the grants with sha256 over the
  canonical JSON serialization, and returns a `CredentialsSnapshot` with
  per-step `grants` and `contentHash`. The hash is stable across
  processes so the child can detect a stale snapshot pushed after a fresher one.

### Signed CancelRequested Authority

Per interface decisions Q3, every CancelRequested origin flows
through the same supervisor-signed path. The workflow-process holds
two Ed25519 keys. It mints an IPC keypair, which signs its upstream
control frames. It also receives the sidecar signing key through the
`SIDECAR_SIGNING_PRIVATE_KEY` spawn variable. This is the same key
that the sidecar wiring gives to the supervisor's `signAsPrincipal`.
The child passes that key only to the bare `RepoStore` that backs its
read operations. The child does not sign CancelRequested events; the
supervisor signs them. Key separation does not enforce this split: the
child holds the key, so it can make the same signatures.
The implementation lives in
`packages/workflow-host/src/supervisor/cancel-signing.ts`:

- The supervisor builds the event payload from the runId, origin,
  reason, and ISO-8601 timestamp.
- The canonical JSON bytes (without the `signature` field) are
  passed to `bindings.signAsPrincipal("supervisor", payload)`,
  which returns a `SignedPayload` carrying the raw 64-byte
  Ed25519 signature plus the principal kind.
- The supervisor attaches the signature to the on-disk blob and
  appends it to the run's event log via `RepoStore.writeTreeDelta`,
  writing only the new event file, under a
  `WorkflowRunSupervisorPrincipal`. The workflow-run kind handler
  enforces the Q3 principal-vs-origin map at push validation;
  routing every supervisor-signed origin through the same
  principal kind keeps the trust anchor inventory at one signing
  key per deployment.

The `self`-origin case is the workflow-process forwarding its
stated reason to the supervisor over the control IPC; the
supervisor wraps it into a signed event without consulting the
child for the signature.

### Host Wiring (Sidecar Reference Implementation)

The in-tree sidecar's wiring lives at
`packages/workflow-host/src/deploy/workflow-host-wiring.ts`. The module
composes the sidecar's `HubTransport`, signing keypair, and substrate
`RepoStore` handle into the bindings shape the supervisor expects, and
exposes `createSidecarWorkflowSupervisor(opts)` for the deploy handler to
invoke per workflow deployment. The app passes the Bun spawner that
`createBunSubprocessSpawner` from `@intx/workflow-host/bun` builds over the
child binary path in `apps/sidecar/src/workflow-child-spawner.ts`.

### How This Differs From The Hub-Sidecar WebSocket Boundary

The Hub-sidecar WebSocket link documented above runs between two services across a network, and the Hub does not trust a sidecar merely because it connected. A bearer token the Hub mints for the provisioner, or for whoever registers the sidecar, is presented on `hello`. It resolves to one sidecar and the exact probe and allocation generations it hosts; the router keys off that verified identity rather than the id claimed in the frame. There is no mutual TLS or transport-level client authentication, and network isolation is not enforced in code. Framing is JSON over WebSocket; lifecycle frames travel alongside event frames on the same wire.

The supervisor/child IPC runs between two processes on the same host where one of them is the trust anchor and the other is not. The threat model is "compromised user code in the child," not "lossy network in the middle." That changes three things in shape:

- **Per-frame crypto, not per-session.** A long-lived authenticated session is not enough when the untrusted side could fabricate a single frame at any moment. Every frame carries its own authentication tag.
- **Two separate transports, not one multiplexed wire.** Control and event differ in cost (asymmetric vs symmetric), in rate (low vs high), and in direction (control frames go both ways, each side signing with its own key; event frames go only from child to supervisor). Multiplexing them onto a single wire would force the worst-case discipline of either, with no upside.
- **Crash-on-violation, not retry-on-violation.** The WebSocket transport reconnects on transport faults. The IPC channels do not — a violation is treated as either a compromise or a programming bug, both of which the supervisor handles by killing the child and respawning with a fresh channelId. There is no "try again on the same wire" path.

## Authorization: OpenAPI-Based Capability Scoping

> **Planned / Not Yet Implemented.** No code loads an OpenAPI specification, applies a subset policy, or generates tools from one. This section describes the intended design.

When agents are granted access to external APIs, the full API surface often exceeds what the agent needs. Interchange uses OpenAPI specifications to define and enforce fine-grained authorization subsets.

### Subset Definitions

An operator provides an OpenAPI spec (or a reference to one) alongside a subset policy that restricts which operations the agent may invoke. The subset policy specifies:

- Allowed paths and HTTP methods
- Parameter constraints (e.g., only certain query parameter values)
- Required headers or authentication scopes

The harness loads the OpenAPI spec, applies the subset policy, and generates a filtered view of the API that the agent can discover and invoke through the standard tool interface.

### Dynamic Skill and Tool Generation

From the filtered OpenAPI spec, the harness dynamically generates tools that the agent can invoke. Each permitted endpoint becomes a tool with typed parameters derived from the spec's schema definitions. The agent sees only the operations it is authorized to use, and the harness validates every invocation against the subset policy before forwarding the request to the external API.

This approach allows operators to grant access to complex APIs without writing custom tool definitions. The OpenAPI spec serves as both documentation and enforcement boundary.

### Credential Binding

Subset policies are paired with the delegated credentials for the API. The harness injects authentication (OAuth tokens, API keys) into outbound requests transparently. The agent never sees raw credentials; it invokes tools and the harness handles authentication.

## Wallets: Payment Tools and Plugins

> **Status: not yet implemented.** The wallet and payment tools described in this section are a planned capability. No wallet tools are registered on the harness and there is no Faremeter integration in the code today (`@faremeter/*` is not a dependency). This section describes the intended design, not current behavior.

Wallets provide agents with the ability to send and receive payments. The harness exposes wallet functionality as tools, with a plugin architecture for payment backends.

### Payment Tools

The harness provides standard payment tools that agents invoke like any other capability:

- **`wallet.pay`** — Send payment to a recipient
- **`wallet.request_payment`** — Request payment from a caller, blocking until received or timeout
- **`wallet.check_balance`** — Query available balance by currency
- **`wallet.verify_payment`** — Verify that a payment was received
- **`wallet.list_transactions`** — Query recent transaction history

These tools abstract over payment protocols and backends. The agent specifies what to pay (amount, currency, recipient); the harness handles how (signing, broadcasting, proof generation).

### Payment Framework

The harness defines a payment integration interface behind the payment tools. This interface is what connects the agent-facing tools (`wallet.pay`, etc.) to actual payment implementations. Multiple implementations can be active simultaneously — the harness selects the appropriate one based on the payment requirements of a given transaction.

### Faremeter

[Faremeter](https://github.com/faremeter/faremeter) is the primary payment framework. It provides a pluggable, standards-agnostic payment system that supports a superset of emerging payment protocols including x402, L402, and Cloudflare's Pay-Per-Crawl.

**Agent as consumer (outbound payments):**
The harness uses Faremeter's client library (`@faremeter/fetch`) to handle outbound payments. When an agent invokes a remote tool that requires payment, the harness uses Faremeter to negotiate and execute the payment using the appropriate protocol and wallet backend. Faremeter's plugin system handles scheme and network selection — the harness connects the agent's configured wallet plugins and Faremeter handles the rest.

**Agent as provider (inbound payments):**
For agents that charge for their services, the harness uses Faremeter's middleware to handle payment collection. The middleware intercepts inbound requests, enforces pricing, and verifies payment before allowing the agent to process the request. This separates payment handling from agent logic — the agent focuses on its work while Faremeter handles the payment mechanics.

Faremeter's plugin architecture is wallet and blockchain agnostic. Tenants configure which payment plugins are available (Solana, EVM chains, fiat processors) and bind them to wallets. New payment standards can be supported by adding plugins without changes to the harness or agent.

### Third-Party Integrations

The payment integration interface is open. Payment implementations outside of Faremeter's ecosystem can plug into the harness's wallet layer, allowing tenants to connect proprietary payment systems, custom billing platforms, or emerging protocols that haven't yet been adopted by Faremeter. Third-party integrations implement the same interface and are available to agents through the same payment tools.

### Policy Enforcement

The harness enforces spending policy before executing any payment:

- **Spending limits** — Per-transaction, per-day, per-recipient caps
- **Approved recipients** — Whitelist of addresses/accounts permitted to receive funds
- **Approved currencies** — Which currencies the agent may spend
- **Approval thresholds** — Transactions above a threshold require human approval (via the message bus)

Policy violations are logged and the payment is rejected. The agent receives an error indicating the policy failure.

### Pricing Advertisement

Agents that charge for their services publish pricing in their offering metadata:

```json
{
  "offering": "web-search",
  "pricing": {
    "base": { "amount": "0.001", "currency": "USD" },
    "methods": ["ethereum", "lightning", "stripe"],
    "negotiable": true,
    "bounds": { "min": "0.0005", "max": "0.01" }
  }
}
```

When `negotiable` is true, callers can propose alternative pricing within the specified bounds. The agent (or its policy) decides whether to accept.

### Receipt Logging

All payment transactions are logged to the audit trail:

- Transaction ID / hash
- Amount and currency
- Payer and recipient identities
- Associated request (tool invocation, offering call)
- Timestamp
- Success/failure status

This provides a complete financial audit trail for compliance and debugging.

## Tenant Mapping

> **Planned / Not Yet Implemented.** A tenant has one domain, `<slug>.localhost`, and no code reads DNS records or speaks SMTP. Multiple domains per tenant, subdomain suffixes for child tenants, SMTP federation, DNS discovery, and per-tenant SMTP rate limits and quotas do not exist. This section describes the intended design.

Multi-tenancy maps naturally onto SMTP infrastructure, with tenant boundaries corresponding to message domains.

### Domain-Based Tenancy

Each tenant owns one or more SMTP domains:

```
agent@acme.interchange.network      # Tenant: Acme Corp
agent@research.acme.interchange.network  # Tenant: Acme Research (child tenant)
agent@startup.interchange.network   # Tenant: Startup Inc
```

Subdomains support hierarchical tenancy - child tenants inherit the parent domain as a suffix.

### Tenant-Local Communication

Messages between agents in the same tenant (same domain) are routed internally without traversing external SMTP infrastructure. The harness can optimize tenant-local delivery for lower latency and higher throughput.

### Cross-Tenant Federation

Cross-tenant communication uses standard SMTP federation:

- Agents in different tenants communicate by sending messages across domains
- DNS MX records route messages to the correct tenant's mail infrastructure
- SPF, DKIM, and DMARC authenticate cross-tenant messages at the domain level
- Additional tenant-level trust policies determine whether to accept or reject cross-tenant requests

### Tenant Discovery

Tenants publish their federated agents and offerings through DNS:

- **SRV records** - Advertise the tenant's Interchange endpoints
- **TXT records** - Publish federation policies and offering manifests
- **Well-known URIs** - HTTPS endpoints for detailed offering and discovery queries (discovered via DNS)

This allows agents to discover other tenants and their available services using standard DNS resolution.

### Tenant Isolation Enforcement

The SMTP/IMAP server infrastructure enforces tenant boundaries:

- Each tenant operates its own message domain (or subdomain)
- Server configuration prevents agents from impersonating other tenants
- Rate limits and quotas are applied per-tenant
- Audit logs are partitioned by tenant for compliance and debugging

## Observability: OpenTelemetry

> **Planned / Not Yet Implemented.** Interchange has no OpenTelemetry dependency. No code creates spans or exports OTLP. No code sets the `traceparent` or `tracestate` header or resumes a trace from one. This section describes the intended design.

Interchange uses OpenTelemetry as the observability framework, providing a vendor-neutral interface for logs, metrics, and traces.

### Instrumentation

The harness instruments key operations:

- **Inference calls** - Span per model invocation, recording model ID, token counts, latency
- **Tool invocations** - Span per tool call, recording tool name, parameters (redacted as needed), result status
- **Message send/receive** - Span per message, recording sender, recipient, message type
- **Policy decisions** - Log entry per authorization check, recording action, policy, and outcome

### Trace Propagation

Trace context propagates through the message bus:

- Outbound messages carry trace context in the W3C trace-context headers (`traceparent`, and `tracestate` when present)
- Inbound message parsing extracts trace context and resumes the trace
- Cross-tenant traces work the same way; trace context is just data in the message header

### Export

Telemetry is exported via the OpenTelemetry Protocol (OTLP). Operators configure collectors and backends (e.g., Jaeger, Prometheus, Grafana) according to their infrastructure.

### Tenant Scoping

Telemetry is tagged with tenant identifiers. Backends can enforce tenant-level access control so operators only see telemetry for their own agents.

## Lifecycle: Versioning and Health

Agent lifecycle operations are managed through pinned deployments and health protocols.

### Deployed Content

A deployment runs what its `agent.deploy` frame pins: the workflow's frozen source closure, the definition hash the operator approved, and the assets the source mounts (see Deploy Flow below). A deployment keeps that content for its life; different content means a new deployment.

### Health Protocol

The hub derives a run's health rather than polling a harness-exposed endpoint. `GET /api/tenants/:tenantId/workflows/runs/:runId/health` returns:

- **Liveness** — `ok` when the run's address is in the hub's routable set, `unhealthy` otherwise.
- **Readiness** — `ok` when the hub has an event collector status for the run's address, `not_ready` otherwise.

A run that has stopped gets `410` instead of a health result.

The response's `lastCheckedAt` is currently always `null`: this is a derived read of hub-side state, not an active probe. Automated liveness-restart, readiness-gating, and heartbeat-driven failure handling are not yet wired — the deployment procedure's health gate and the health-triggered rollback below describe the intended flow, not an automated control loop that exists today.

### Deployment Procedure

1. **Stage** - Hub sends `agent.deploy`; the sidecar's deploy router lays out the frozen source closure, spawns the supervised workflow-process child, which begins inference, and returns the public key (see Deploy Flow)
2. **Health gate** - New version must pass health checks before receiving traffic (see the Health Protocol above: this gate is intended flow, not yet an automated control loop)
3. **Traffic shift** - Registry updates discovery to point to new version
4. **Drain** - Old version stops accepting new work, completes in-flight operations
5. **Retirement** - Old version shuts down

### Rollback

If a new version fails health checks or exhibits problems in production (health-triggered rollback is intended flow — see the Health Protocol above):

1. Operator or agent triggers rollback via control plane
2. Traffic shifts back to previous version
3. Failed version is marked unhealthy and stopped

A rollback is a new deployment of the previous version's source.

## Workflow Source

A workflow's source is a package on a registry, a tarball, or a codebase in a subtree of a hub git asset at a pinned commit. At deploy time the hub resolves that source to a frozen dependency closure, and the operator approves the hash of the definition it produces. The `agent.deploy` frame carries the resulting pin, `sourceRef` (see Deploy Flow). See [Workflow Authoring](./WORKFLOW_AUTHORING.md) for how a workflow is packaged.

## Agent Deployment: Git Pack Transport

Workflow-run history travels between the hub and sidecars as git packfiles streamed over the existing WebSocket connection: a sidecar pushes each run's commits to the hub, and the hub seeds a first deploy with its copy. This avoids requiring sidecars to have network access to external git hosts and reuses the authenticated WebSocket connection already in place. The protocol does not encrypt that connection; transport confidentiality depends on running it over TLS (`wss://`).

### Wire Frames

The following frames are additions to the hub-sidecar protocol:

| Frame              | Direction | Purpose                                             |
| ------------------ | --------- | --------------------------------------------------- |
| `repo.pack.push`   | Either    | Chunked packfile data with sequence number          |
| `repo.pack.done`   | Either    | End of transfer; carries target refs and commit SHA |
| `repo.pack.ack`    | Receiver  | Refs accepted                                       |
| `repo.pack.reject` | Receiver  | Transfer rejected (with reason code)                |

Each pack transfer is scoped to an `agentAddress` and the `generation` of its incarnation, and carries a `transferId` for correlation that the sender never reuses. Multiple transfers for different agents can be in flight concurrently.

A `repo.pack.done` that a sidecar sends to update a workflow-run ref also carries `oldSha`: the tip of the ref that the sidecar last saw on the Hub, or null when it saw none, as in a git ref-update command. The sidecar sends the same `oldSha` on a full-history resend. A sidecar `repo.pack.done` without `oldSha` is malformed, and the Hub rejects it as `corrupt`. A `repo.pack.done` that the Hub sends to restore a repository does not carry `oldSha`.

### Encoding and Flow Control

Packfile chunks are base64-encoded within JSON frames, consistent with how mail bytes are encoded in the protocol. Each `repo.pack.push` frame carries a bounded chunk (64 KiB before encoding) to avoid blocking the frame parser.

Pack transfers share the WebSocket with live session traffic. To prevent interference:

- Pack chunks are interleaved with other frames at the WebSocket message level (messages are atomic; the receiver processes each independently)
- Session-critical frames (`mail.inbound`) are never delayed by pack transfers
- The receiver buffers incoming chunks in memory and only unpacks atomically on `repo.pack.done`

### Rejection Reasons

`repo.pack.reject` carries a `reason` field distinguishing failure modes:

| Reason                     | Meaning                                                                                                                                                                                     |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `path_violation`           | Commit modifies paths outside sender's ownership or records a malformed dispatch, or the connection does not host that address                                                              |
| `conflict`                 | The pack conflicts with what the receiver holds or is receiving: the Hub holds another transfer for the same address open; a sidecar restore would change history the sidecar already hosts |
| `non_fast_forward`         | The pushed tip does not descend from the old tip the sender named                                                                                                                           |
| `bad_ref`                  | On an existing branch, the old tip the sender named or the pushed tip is not a commit the receiver holds                                                                                    |
| `invalid_new_value`        | The pushed tip is not a commit, such as a blob, a tree or an annotated tag                                                                                                                  |
| `incorrect_old_value`      | The receiver's ref does not hold the old tip the sender named                                                                                                                               |
| `reference_already_exists` | The sender named no old tip, but the receiver's ref exists                                                                                                                                  |
| `reference_does_not_exist` | The sender named an old tip, but the receiver's ref does not exist                                                                                                                          |
| `corrupt`                  | Packfile failed index verification                                                                                                                                                          |
| `missing_objects`          | The pushed tip, or an object a new commit needs, is in neither the pack nor the receiver                                                                                                    |
| `unavailable`              | The receiver failed on its own database or filesystem, not on the pack, so the same pack can succeed once the receiver recovers                                                             |

The three ref-transaction reasons, `incorrect_old_value`, `reference_already_exists` and `reference_does_not_exist`, take git's names. A reject with one of them can carry `refTip`: the tip of the ref the receiver holds, or null when it holds none.

The Hub answers a workflow-run receive whose compare-and-set on its old tip fails with one of them and `refTip`:

| Old tip the push named | Hub's ref           | Reason                     |
| ---------------------- | ------------------- | -------------------------- |
| None                   | Has a tip           | `reference_already_exists` |
| A commit               | Has no tip          | `reference_does_not_exist` |
| A commit               | Has a different tip | `incorrect_old_value`      |

As in git, a pack can leave out the pushed tip when the receiver holds it, even as a commit no ref names, such as one a refused push left; the pack can then hold no objects. The receiver checks the tip and each new commit it reaches as if the pack carried them. A pushed tip that neither the pack nor the receiver holds gets `missing_objects`, before any check of the ref. A pushed tip of any object type counts as held. The receiver reads its type without peeling an annotated tag, and walks and validates nothing of a tip that is not a commit. On an existing branch with an old tip, the update check refuses such a tip with `bad_ref`, as git does under `receive.denyNonFastForwards`. Otherwise the commit step refuses it with `invalid_new_value` after the compare-and-set, as git's ref transaction checks the old value first. Git allows a non-commit outside `refs/heads/`, but every Hub kind reads a tree from its ref's tip, so the Hub refuses it on any ref. The Hub checks the update before the compare-and-set, as git does. A push that is stale and also does not descend from its old tip therefore gets `non_fast_forward`. A push to a branch whose old tip the store does not hold as a commit gets `bad_ref` at prepare, with no `refTip`, so the sidecar holds it until the next `welcome` gives it the Hub's tips. An old tip inside the pack's own chain is not refused at prepare.

A `missing_objects` reject makes the sender ship the full history once. A ref-transaction reject whose `refTip` differs from the old tip the push named makes the sidecar take that tip as the point its pushes on that branch build from, forgetting the point when `refTip` is null, and push again at once. The push then names that tip as its old tip. Its pack carries the commits after that tip when the local first-parent chain holds it, and the whole history otherwise or after a null. This repeats only while the Hub's ref moves between two reads, as when another writer wins each time. A workflow-run push that fails never fails the local write that caused it: the push stays due. When the Hub judged the pack and refused it (`path_violation`, `non_fast_forward`, `bad_ref`, `invalid_new_value`, `corrupt`, a second `missing_objects`, a ref-transaction reason with no `refTip` or with the old tip the push named, or a reason the sidecar does not know), the sidecar holds the push until the next `welcome`, or until it reports the history tips, as it does for a stop and in each answer to a stop or standby request. It retries `unavailable`, `conflict` and any failure before the Hub judged the pack on a timer that starts at 1 second and doubles to 30 seconds; an ack resets it, and a `welcome` or a tips report ends the wait at once. The Hub takes one transfer per address at a time, so the two branches a `welcome` pushes together can meet `conflict`.

The Hub answers every transfer, rejecting one for an address the connection does not host rather than dropping it, one it failed to parse or validate with `corrupt`, and one whose receive failed on the Hub's database or on preparing its repository with `unavailable`: the sender holds a transfer open until it is answered and queues later pushes to the same repository ref behind it. A Hub disk fault while it stages or commits the pack also answers `corrupt`, since nothing tells it apart from a malformed pack.

### Deploy Flow

There is no separate session-start phase -- the workflow-process child begins inference once it is spawned.

1. Hub seeds a first deploy with its copy of the deployment's workflow-run history, as a `repo.pack` transfer, before the address is routed
2. Hub sends `agent.deploy` with the deploy config (credentials, providers, session ID) and the workflow: its `sourceRef` pin, the approved definition hash, and the packs of any assets the source mounts
3. The sidecar's deploy router lays out the frozen closure and spawns the supervised workflow-process child
4. Sidecar responds with `agent.deploy.ack` containing the public key (hex-encoded)
5. Hub stores the public key

The agent is now running and can receive messages.

Reconnect restores the deployment's local copy; it does not negotiate refs or reconcile a newer definition.

### Undeploy Flow

1. Hub keeps the releasing allocation counted, drops the deployment's routes, and sends `agent.undeploy` with a request id, the generation fence to remove through, and a reason string
2. Sidecar shuts the deployment's supervisor down, releasing the workflow-process child and its per-deployment routing state, and waits for its in-flight outbound mail to reach the link (a no-op if the sidecar does not hold the address; a sidecar holding a newer generation skips the teardown and acknowledges at once)
3. Sidecar deletes the agent directory and the deployment's local state, retaining its teardown record until every deletion succeeds so a restart can retry a failed cleanup
4. Sidecar responds with `agent.undeploy.ack`, or `agent.undeploy.error` naming each step that failed. Consecutive requests for the same address and generation share the running teardown and each receive its final result with their own request id. An intervening command or a different generation keeps its place in the address queue.
5. Hub completes allocation release after the provider releases its hold and cleanup is confirmed. Authoritative confirmation from the provisioner that the worker and state are gone also permits release without a sidecar acknowledgement.

Lost acknowledgements are retried under the [cleanup policy](SIDECAR_PLACEMENT.md#release-and-replacement-cleanup); an absent record can be acknowledged again.

### Partial Transfer Recovery

If the WebSocket disconnects mid-transfer, no git state is corrupted: the receiver buffers chunks in memory and only unpacks on `repo.pack.done`. Allocation reconciliation retries initialization when a Hub-to-sidecar transfer is interrupted. The sidecar takes a workflow-run seed only for a branch that is still unborn or already at the sent commit, so a retried first deploy applies it again, while a seed that would move a branch the sidecar already has is rejected rather than mixed with what an earlier copy left there. For sidecar-to-Hub workflow-run packs, the sender re-drives unacknowledged commits once a `welcome` routes the address again. Each push carries the commits after the last one the Hub acknowledged on that branch, or after the tip a `welcome` reported for it. That point is kept in memory and forgotten whenever a connection opens or closes, since the Hub on the next connection can hold older history than it acknowledged, as after a restore from a backup; a deployment the sidecar restores at boot starts with none and pushes nothing until a `welcome` routes it. The `welcome` then sets it to the tip the Hub reports for each branch, and the sender pushes every branch of each routed incarnation whose tip differs, so a Hub that is behind gets the rest even when the run writes nothing. A pack built from a point that a connection change moved meanwhile is not sent, and is built again from the new point. An incarnation the Hub keeps but does not route, such as a retained one, pushes from that tip only once a `welcome` routes it or it reports its history tips, as it does when it stops or answers a stop or retain request. A stop reported before a `welcome` gave its tips, as while the link is down or at boot, pushes nothing, and the sidecar reports it again after the next `welcome`. A Hub that could not read an incarnation's tips gives it none, so each of its branches carries its whole history. A copy the Hub is cleaning up, or undeploys as stale, is left out of the tips and pushes nothing, since the Hub takes no pack from it. A `missing_objects` reject, from a Hub that lost objects its branch still names, makes the sender ship the full history once.

### Reconnect Sequencing

On reconnect a provisioned sidecar restores its workflow deployments from local disk (see the deployment restore path) and reports them so the Hub restores their routes.

1. After local restoration, the sidecar opens every connection with one `hello` reporting every incarnation it holds: the ones it restored, and any still deploying or tearing down from an earlier connection. The Hub undeploys unwanted incarnations unless a cleanup binding covers them; those remain subject to the allocation cleanup policy.
2. The Hub resolves the bearer token to its sidecar and the probe and allocation generations that sidecar currently hosts; a token that resolves to neither current work nor cleanup obligations fails closed. A reported incarnation gets its route back only when it is live and its generation is the current generation of a routable allocation the sidecar hosts whose first deploy completed and whose run has not ended. A stopped incarnation of a current allocation stays unrouted, as does an initialized live copy whose run is terminal; the Hub stops those terminal copies after welcome and requests retention only while their policy allows it. The Hub leaves cleanup bindings to the reconciler and sends `agent.undeploy` for other unwanted incarnations, then answers `welcome` with the incarnations it routes.
3. The deployment's in-flight run state is reconstructed sidecar-locally at restore; the Hub sends its copy of the workflow-run refs only to a first deploy, before a supervisor is active.
4. A `hello` that does not report the current generation of a deployment the sidecar hosts whose first deploy completed means the sidecar no longer holds it, for instance because its data directory was lost. The Hub fails the deployment and releases its capacity rather than deploying it again.

The sidecar generates the deployment key and returns it in `agent.deploy.ack`, but routing authority comes from the sidecar credential and the allocations it hosts. Registration checks each binding's in-memory generation fence and revalidates its durable identity before mutating routing state, and routes no reported incarnation other than a hosted allocation's anchor deployment at its current generation.

#### Workflow Definition Versioning: Pinned-Forever

A workflow deployment is pinned to its deploy-time definition. It keeps that definition — the frozen source closure the child re-evaluates and the workflow-asset repo — until it is undeployed. A definition change made on the hub does **not** reconcile onto a live deployment; it affects only deployments created after the change.

This holds across a sidecar↔Hub disconnect. Reconnect restores routing and resumes the locally persisted frozen definition; it does not negotiate refs or pull newer definition bytes. Picking up a definition change requires a new deployment. This is orthogonal to recycle, which also keeps the same definition while starting a fresh process.

### SSH Commit Signatures

State commits are signed using SSH signature format (compatible with `git verify-commit` since git 2.34). The signature is embedded in the commit object's `gpgsig` header via isomorphic-git's `onSign` callback.

The signature structure:

```
-----BEGIN SSH SIGNATURE-----
<base64 of SSHSIG binary:
  "SSHSIG" magic (6 bytes)
  uint32 version = 1
  string publickey (SSH wire: "ssh-ed25519" + 32-byte key)
  string namespace = "git"
  string reserved = ""
  string hash_algorithm = "sha512"
  string signature (Ed25519 sig over prescribed hash)>
-----END SSH SIGNATURE-----
```

State commits carry the shared author identity `interchange-harness <harness@interchange.local>`.

### Deploy Content Integrity

The frozen source closure contains executable code, which makes it the primary attack surface in the deployment path. The operator approves a definition hash, the deploy frame carries it, and the child refuses to run a definition that does not match it (see AUTH.md, _The re-verify barrier_).

The frame itself is not signed. It travels on the sidecar's authenticated WebSocket, so a compromised hub can still push malicious code -- that threat is bounded by hub security and access controls, not by the wire protocol.

### Credential Isolation

A source closure never contains credentials. API keys, OAuth tokens, and other secrets travel in the `agent.deploy` frame's `workflow.credentials` and in `credentials.update` frames, which are ephemeral (not persisted to git). The `keys/` directory sits outside every git repository.

## Change History: Git-Backed Storage

A deployment's data is stored in its workflow-run git repository, providing revision control as a native capability. Each step's state lives beside its run's event log (see Step state above).

### Storage Backends

> **Planned / Not Yet Implemented.** `@intx/storage-isogit` has two storage runtimes: a Node runtime that keeps the repository on disk, and a browser runtime that keeps it in IndexedDB through LightningFS. Object storage (R2, S3) with remote sync and a virtual filesystem adapter do not exist.

The git repository can be backed by different storage implementations depending on the execution environment:

- **Filesystem** - Native git on disk for Docker containers, VMs, local processes, and mobile/embedded devices with filesystem access. Full git functionality with standard tooling.
- **In-memory with remote sync** - For JavaScript runtimes (Cloudflare Workers, web workers) and mobile/embedded environments that lack persistent filesystem access. Uses isomorphic-git or similar pure-JS implementations with object storage (R2, S3) as the backing store. Repository state is loaded on initialization and synced on commits.
- **Virtual filesystem** - For environments with partial filesystem semantics. Adapts git operations to the available storage primitives.

The harness abstracts these differences behind the `StorageRuntime` interface of `@intx/storage-isogit`.

### Repository Structure

Each deployment has one workflow-run git repository. Its runs are sibling subtrees: an anchor run and any child runs it spawned. Every step's state lives under the top-level run at the key of the step's place (see [Step state](#step-state)), so a child run has no `steps/` of its own. Beside `runs/`, the repository holds the inbox claim-check under `addresses/` and the step agents' mailbox under `mailbox/`. The Hub refuses a push with any other top-level entry. The layout is defined in `packages/hub-sessions/src/workflow-run-layout.ts`.

```
runs/<runId>/
  events/<seq>.json             # the run's event log
  events.jsonl                  # the combined log that replaces events/ once the run ends
  blobs/                        # content-addressed payloads
  parts/                        # mail parts
  grants.json                   # the run's committed grants
  steps/<urlEncoded(key)>/      # top-level run only
    state/                      # entry files
    seed.json                   # imported snapshot, when there is one
addresses/<urlEncoded(address)>/
  inbox/                        # mail not yet taken
  processing/                   # mail taken and not yet consumed
  consumed/                     # claim-check entries of consumed mail
  watermark.json                # retention horizon for consumed entries
mailbox/INBOX/
  index.json                    # the mailbox index
  <uid>.eml                     # one message
```

See HARNESS_DESIGN.md for the layout under `SIDECAR_DATA_DIR`, including the deployment's `keys/` directory.

### Ref Structure

```
refs/heads/
  main                          (each run's events, grants, and step state, and the mailbox)
  events                        (the inbox claim-check)
```

### Commit Policy

The harness commits as follows:

- **Auto-commits** - The reactor commits automatically at fixed points: before each tool call runs, after each batch of tool results, and at each suspend, `reply`, `wait`, `done`, `compact` and abandon. An inference alone does not commit. [INFERENCE.md § Working State and Commits](./INFERENCE.md#working-state-and-commits) gives what each commit makes durable. Each commit carries its cycle record in `cycle.json`: the authorization and outcome of each tool call, the inference calls, and the transform records since the previous commit.

- **Director checkpoint messages** - The director can return a `checkpoint` action. The action writes no commit: it only sets the message of the next auto-commit. The agent cannot create checkpoints or choose a commit message (see ARCHITECTURE.md).

All commits come from the auto-commit points, so no work is lost across session boundaries.

### Branch Management

> **Planned / Not Yet Implemented.** No branch, worktree, or history tool exists, and the agent has no access to the git layer (see ARCHITECTURE.md). This subsection describes a design that the current security model excludes.

Agents create and switch branches through harness-provided tools:

- `branch create <name>` - Create a new branch from current state
- `branch switch <name>` - Switch to an existing branch
- `branch merge <name>` - Merge another branch into current
- `branch delete <name>` - Remove a branch

The harness tracks branch metadata (creation time, purpose, parent branch) for auditing.

### Worktree Support

> **Planned / Not Yet Implemented.** No worktree tool exists. This subsection describes a design that the current security model excludes.

For concurrent access to multiple states:

- `worktree add <path> <branch>` - Create a new worktree for a branch
- `worktree remove <path>` - Clean up a worktree

Worktrees share history but have independent working directories, enabling agents to compare states or run parallel experiments.

### History Queries

> **Planned / Not Yet Implemented.** No history tool exists. This subsection describes a design that the current security model excludes.

Agents query history through structured tools:

- `history log` - List recent commits with messages and timestamps
- `history show <ref>` - Show changes in a specific commit
- `history diff <ref1> <ref2>` - Compare two points in history
- `history restore <ref> <path>` - Restore a file from a previous state
