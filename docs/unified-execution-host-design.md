# Unified Execution Host Design

> **STATUS — implemented (the unified single-agent path is built end to end).**
>
> This document is the design of record. The unified single-agent path it
> describes is built: the sidecar spawns a child that runs a real agent for
> a workflow step with materialized tools, threads agent events up, builds
> the step's agent for each turn, and persists its conversation durably
> across turns and across a child respawn. The per-message latency
> hardening the design implies was measured and landed, save one residual
> substrate optimization tracked as a separate follow-up. The recursive
> per-rung sandbox model in the later sections remains forward-looking.
>
> References are by file path and symbol name, deliberately without line
> numbers, so the document outlives the code's line numbering.

## 1. Problem and goals

### State before the unification: two execution runtimes

This section records the state before the unification. The in-process
harness runtime is retired: `provisionAgent` and
`apps/sidecar/src/default-harness.ts` are deleted, and
`packages/hub-agent/src/session-manager.ts` now holds only directory teardown.
Every agent runs as a supervised workflow-process child (see §4).

Before the unification, the sidecar ran agents through **two separate
execution runtimes** that did not share an implementation:

1. **The in-process harness runtime.** `provisionAgent` /
   `createSessionManager` in `packages/hub-agent/src/session-manager.ts`, paired
   with the concrete `HarnessBuilder` in `apps/sidecar/src/default-harness.ts`.
   This built a long-lived, mail-driven agent: a connector reactor
   (`createHarness` in `packages/harness/src/harness.ts`) that owns its own
   `MessageTransport` subscription, holds multi-turn conversation state in
   memory, drains an INBOX continuously, and routes `connector.reply` events
   back to the transport. This was the long-lived, mail-driven real-agent
   path — real tool composition, real inference, real multi-turn
   conversation.

2. **The spawned workflow-process child.** The supervisor
   (`packages/workflow-host/src/supervisor/supervisor.ts`) spawns a child
   (`packages/workflow-host/src/child/run-child.ts`) per deployment. The child
   provides durable, resumable, audited multi-step orchestration: an inbox
   claim-check substrate, a FIFO dispatch loop, per-message `runtimeRun`
   invocations, `discoverInFlightRuns`
   (`packages/workflow-host/src/child/self-discovery.ts`) resume,
   signal/drain/recycle machinery,
   and a single-writer workflow-run repo. Its step-invoker started as a stub
   returning `{ output: { reply: req.agent.id, turn: null } }` — no inference,
   no tools, the event firehose dropped. This design makes it real: the
   single-agent, multi-step, top-level `map` fan-out, and `childWorkflow`
   fan-out paths all run a real `createAgent` in the child with materialized
   tools and threaded events. A `childWorkflow`'s child steps run a real
   per-step agent through the same source-tools invoker, resolving inference
   against per-child-step sources staged at deploy and authorizing against
   grants capped to what the child body declares (INTR-310).

The net effect: the durable runtime runs real agents for the single-agent,
multi-step, `map`, and `childWorkflow` fan-out paths — workflows deploy,
dispatch, signal, resume, spawn children, and produce real per-step output
at every rung (INTR-209, INTR-310).

### Why unify

Maintaining two runtimes means two tool-composition paths, two storage
models, two inference wirings, two lifecycles, and a permanent fork between
"durable but fake" and "real but ephemeral." Every capability — a new tool
surface, an inference-source rotation, an audit field — has to be built twice
or it diverges. The durable execution model (inbox claim-check, resume,
audited run log) is exactly what a long-lived agent should have, and it
already exists; it is simply not connected to real agent execution.

An earlier review concluded this could not be unified because the harness is
a long-lived mail reactor and the step-invoker is a per-step
instantiate-send-teardown batch model
(`packages/workflow-host/src/adapters/step-invoker.ts`). That conclusion was
wrong. Both shapes are **incidental, not fundamental**: the child can host a
long-lived agent (no code boundary forbids `createHarness` running in the
child — it needs a `MessageTransport` and a `ContextStore`, both suppliable in
the child), and one child can host multiple runs (the dispatch loop and
`discoverInFlightRuns` already drive many concurrent runs; the
single-deployment binding is host wiring, not a substrate law). The blocker
was an architectural decision nobody had made — who owns the mailbox — not a
capability ceiling.

### What "done" means

- **One extensible, recursive execution host.** The workflow-process child is
  the single place real agents run, hosting both a long-lived single agent and a
  multi-step workflow, multiplexed. The host is **recursive** — every child is
  itself a spawner that can nest sub-children to arbitrary depth (the existing
  `childWorkflow` / `spawnChild` recursion) — and each spawn rung is an
  **independently-pluggable sandbox boundary** that runs in-process by default
  and isolates only when a node's declared isolation requires it. In INTR-209's
  base build the recursion runs in-process (today's behavior); the hardened
  per-rung boundaries are a deferred follow-on (Phase 6).
- **Real agent execution everywhere.** The step-invoker stub is gone; steps
  run real `createAgent` instances with real tools and real inference. The
  same composition serves the single-agent and multi-step cases.
- **The in-process runtime is retired.** `provisionAgent` and
  `default-harness.ts`'s transport/reactor ownership are deleted, not
  duplicated. `createSessionManager` is not deleted: it survives as a thin
  shim that does directory teardown over the agent repo store. The
  multiplex half of Phase 5 is not built (§5). Their tool/inference/reactor
  _composition_ moves into the child and is reused.
- **Identity is preserved.** A deploy keeps its run's
  `run_<hex>@<domain>` address; the key record, mail routing, grants, and
  reconnect continue to find it.

## 2. Target architecture

### Component picture

The execution host is **recursive**: the sidecar spawns a workflow child; that
child is itself a spawner and can spawn its own sub-children (grandchildren,
...) to arbitrary depth. The recursion **already exists** — the `childWorkflow`
primitive (`packages/workflow/src/definition/primitives.ts`), the runtime's
`spawnChild` / `SpawnChildWorkflow` seam, and `createSidecarRunChild`
(`packages/workflow-host/src/child/substrate-factory.ts`), which is self-referential
and documented as "designed for arbitrary depth." **Today that recursion runs
in-process**: a `childWorkflow` executes within the parent child's process,
reusing the parent's substrate and the same `childRunId`-scoped subtree. The
addition in this design is that **each spawn rung is an independently-pluggable
sandbox boundary** (§3d-bis): a rung runs in-process by default and spawns a
sandboxed sub-child _only when a node's declared isolation requires a stricter
boundary than the current rung_ (§3f).

```
                              HUB
   deploy / mail / signal / drain          agent.event / mail.persisted
        frames  |   ^  pack push                |  ^  timeline (up all rungs)
                v   |                            v  |
 ┌───────────────────────────────────────────────────────────┐
 │                         SIDECAR                             │
 │  hub-link ── DeployRouter (workflow-host-wiring.ts)        │
 │                 │  keys top-level child per isolation-domain│
 │                 v                                          │
 │        ┌──────────────────────────────────────────┐       │
 │        │  SUPERVISOR (per isolation-domain)        │       │
 │        │  - owns mail ingestion (top-level only)   │       │
 │        │  - inbox claim-check (durable) + dispatch │       │
 │        │  - credentials snapshot push / recycle    │       │
 │        │  - SINGLE WRITER of workflow-run repo(s)  │       │
 │        └───────────────┬──────────────────────────┘       │
 │   control IPC (NDJSON, │ event channel (fd3, HMAC)         │
 │   Ed25519) + substrate │ ^ InferenceEvents                 │
 │   write proxy          v │                                 │
 │   ┌──────────────────────────────────────────────────┐    │
 │   │  CHILD rung 0 (workflow-process)                  │    │
 │   │  - runtimeRun for the deployment's stable run     │    │
 │   │  - REAL step-invoker: createAgent + tools +       │    │
 │   │      inference + event firehose                   │    │
 │   │  - tool materialization (in-process)              │    │
 │   │  - one agent per turn (none kept live)            │    │
 │   │  - proxy RepoStore (writes -> supervisor)         │    │
 │   │  - IS A SPAWNER: spawnChild / createSidecarRunChild│   │
 │   │                                                   │    │
 │   │   childWorkflow / per-step / map-branch:          │    │
 │   │   declared isolation? ── no ──> run IN-PROCESS    │    │
 │   │                       └─ yes ─> spawn sub-child    │    │
 │   │                                 via SandboxBoundary│    │
 │   │      ┌────────────────────────────────────────┐   │    │
 │   │      │ SUB-CHILD rung 1 (own boundary:        │   │    │
 │   │      │   in-process / namespace / container)  │   │    │
 │   │      │ - same runtimeRun + step-invoker       │   │    │
 │   │      │ - IS ALSO A SPAWNER (rung 2, ...)      │   │    │
 │   │      │ - writes proxy to the SINGLE WRITER    │   │    │
 │   │      │ - events thread UP to the hub timeline │   │    │
 │   │      └────────────────────────────────────────┘   │    │
 │   └──────────────────────────────────────────────────┘    │
 │                 shared on-disk substrate (data dir)       │
 └───────────────────────────────────────────────────────────┘
```

The picture is the same component at every rung: a `runtimeRun` host that is
itself a spawner. Mail ingestion lives **only at rung 0's supervisor**
(sub-children are driven by `spawnChild`, not inbound mail — see the
mailbox-ownership confirmation at the end of §3). The workflow-run repo's
single writer is the rung-0 supervisor; every rung's writes proxy to it (§3d-bis
addresses how that proxy works across a hardened boundary). The event firehose
threads up through every rung to the hub timeline.

The isolation-domain key in the picture is the §3f design and is not built.
The built DeployRouter keys one supervisor, and so one child, per deployment
address (`deployments` in
`packages/workflow-host/src/deploy/workflow-host-wiring.ts`). The
`SandboxBoundary` sub-child is not built either (§3d-bis): every rung below
rung 0 runs in-process.

### How each workload flows through it

**A single-agent deploy** (`run_<hex>@<domain>`):

1. Hub deploy -> the deploy path mints the run address and sends
   `agent.deploy`; the run's grants follow in `run.grants` frames (see §3g).
2. The deploy carries a one-step workflow whose single step is the
   deployed agent. The DeployRouter routes it to the supervisor for the
   deployment address. (The design keys the supervisor by the address's
   isolation domain; that key is not built, §3f.)
3. The supervisor registers the run address on the mail bus, spawns (or reuses)
   the child, and sends it the run's credentials snapshot, read from the run's
   grants file, in `authority.set`.
4. Inbound mail lands at the supervisor, enters the inbox claim-check, and the
   dispatch loop emits `trigger.fire`. The child opens a `runtimeRun` for the
   one-step workflow; the **real step-invoker** instantiates the agent with
   tools + inference, delivers the message as the step input, and runs a real
   turn. The agent lives for one turn: the next turn builds it again and
   continues the conversation the last turn committed (§3b, §3c).
5. Inference events flow up the event channel -> supervisor -> hub timeline.
   Conversation state is committed to the workflow-run substrate (§3a, §3c),
   so kill+respawn resumes the run via `discoverInFlightRuns`. A turn in
   progress at the kill is lost (§3c).

**A multi-step workflow** (`run_<hex>`): identical machinery. The
supervisor owns mail at the deployment address; the dispatch loop drives
`runtimeRun` over the multi-step definition; each step uses the same real
step-invoker; per-step grants come from the credentials snapshot.
The only difference from the single-agent case is the number of steps.

**A workflow with a `childWorkflow` / `map` fan-out / per-step isolated node**:
a top-level `map` fans out by running its inner step in place through the
rung-0 child's real step-invoker (`runMap` calls `runStep` directly, not
`spawnChild`), so each item is a real per-item agent today. A `childWorkflow`
node instead routes through the spawn seam: the rung-0 child's `runtimeRun`
reaches it. No node declares isolation yet (§3f), so `spawnChild` resolves
the child definition and runs it **in-process** under the same child (`createSidecarRunChild` recursing on
itself). The spawn, sub-namespace scoping, and recursion are real and
exercised, and the child definition's per-step agent execution runs for real
too: `childInvokeStep` builds a real tool-bearing agent through the
source-tools invoker, resolves inference against per-child-step sources staged
at deploy, and authorizes against grants capped to the child body's declared
capabilities (INTR-310). In the design, if the
node declares a stricter granularity or sandbox boundary, the same `spawnChild`
path launches a **sandboxed sub-child** through the `SandboxBoundary` seam
(§3d-bis); that sub-child is itself a `runtimeRun` host with the same
step-invoker, proxies its writes to the rung-0 single writer, and threads its
events up to the hub timeline. The sub-child can recurse again. Depth is bounded
by the definitions' nesting and by a fixed spawn-depth ceiling of 32
(`MAX_CHILD_SPAWN_DEPTH` in `packages/workflow/src/runtime/child-depth.ts`).

The workloads converge on one recursive host: one step-invoker, one durability
model, one spawner shape at every rung. The single agent becomes "a one-step
workflow whose conversation continues across turns"; a `childWorkflow`
becomes "a nested rung that runs in-process unless its isolation says
otherwise."

## 3. Load-bearing design decisions

### 3a. Mailbox ownership (the hard one)

**The conflict.** Two layers both want to own "drain the mailbox and hold
conversation state":

- The **supervisor** owns durable mail ingestion: `mailBus.registerAddress` +
  `subscribeMailForAddress` -> inbox claim-check substrate -> FIFO dispatch
  loop -> first `trigger.fire`, then correlated `signal.deliver` while that
  stable top-level run is live (a terminal run is never cleared or fired
  again), in
  `packages/workflow-host/src/supervisor/supervisor.ts`.
- The **harness** owns its own ingestion: it subscribes a `MessageTransport`
  directly, runs a connector reactor, drains INBOX continuously, and holds
  multi-turn connector state in memory (`packages/harness/src/harness.ts`,
  `MailEnv.transport`).

These are incompatible if both are live. **Decision: the supervisor is the
sole mail owner. The harness's transport-subscription + INBOX-ownership half
is dropped. The agent receives synthesized step inputs, never its own
transport subscription.**

**Chosen model — supervisor owns mail; agent runs as a step:**

- Mail for _every_ address (single-agent and multi-step) lands at the
  supervisor and enters the durable inbox claim-check. The supervisor's
  dispatch loop is the only thing that pulls a message and turns it into a
  `trigger.fire`.
- For a single-agent deploy, each `trigger.fire` delivers the inbound
  message as the step input to the step's agent via the step path
  (`agent.send`-shaped delivery inside the real step-invoker), not via the
  agent's own transport.
- **Multi-turn conversation state** is no longer the harness's in-memory
  connector-router snapshot. It moves to the workflow-run substrate: the
  conversation/connector state for the agent is committed under the
  workflow-run repo (the same substrate the run log uses), so it is durable
  and resumable. The connector router's `snapshot()` /`restore()` surface
  (`createConnectorRouter` in `packages/harness/src/connector-router.ts`) is
  reused, and the step's conversation
  store (`packages/workflow-host/src/conversation-state.ts`) persists the
  snapshot with the conversation to the workflow-run substrate write path.
- **Connector/reply semantics map onto the step path** as follows. Today the
  harness routes an agent's outbound `connector.reply` back through its
  transport. Under the unified host, the agent's reply becomes the step
  output; the supervisor (the mail owner) is responsible for any outbound mail
  send. So: agent produces reply -> step output -> supervisor sends outbound
  via the mail bus. The agent never calls `transport.send` itself; the mail
  tools the agent has are backed by a transport surface whose send routes
  through the supervisor's outbound path, preserving signing and audit.

**What this requires concretely:**

- A `MessageTransport`-shaped surface for the agent whose **inbound** side is a
  no-op (the supervisor delivers inputs via the step path) and whose
  **outbound** side (`send`, `append`) routes through the supervisor's mail bus
  so replies are signed and audited exactly as today. The supervisor sends
  only as its deployment's mail address and refuses a child that names any
  other sender, because the host transport also holds the signing keys of
  the other deployments on the same sidecar. The harness's
  `MailToolWrapper` (`packages/harness/src/harness.ts`) already takes a
  `MessageTransport`; we supply this supervisor-backed transport.
- A connector-state persistence binding that writes to the workflow-run
  substrate. The step's reactor commits to an in-memory store that lives
  for one invocation, so the workflow-run substrate holds the only durable
  copy.

**Rejected alternatives:**

- _Harness owns mail, supervisor is bypassed for single agents_ (the
  "harness-beside-runtime" path). This keeps the harness's transport
  subscription live and runs it next to the workflow runtime in the child.
  Rejected: it gives process-level unification but **no durability dividend** —
  the single agent keeps the current non-durable in-memory-reactor model, so
  you pay the IPC/supervisor overhead and get nothing back. It also leaves two
  mail-ingestion paths alive in one process (the supervisor's inbox for
  multi-step, the harness's transport for single), which is exactly the fork
  we are trying to delete.
- _Both own mail, coordinate via a lock._ Rejected outright: two owners of
  conversation state is the bug. There is exactly one mailbox owner.

This is the **load-bearing decision of the whole design.** It is the thing
that is genuinely hard, and it must be settled before any build. See §6 for
its failure modes and the open question about reply latency.

**Update — per-workflow mailbox and the conversational loop.** The
"inbound side is a no-op" surface above was the initial cut. It has since
been replaced by a per-workflow IMAP mailbox committed to the workflow-run
substrate: the supervisor stays the sole mail owner and eager-commits each
inbound message into the mailbox (durable, replicated to the hub). A step
agent's mail tools ask that supervisor and take its answer, with no hub
round-trip, so `mail_read`, `mail_search`, and `mail_wait` work. Search,
fetch, flag changes, folder operations, and attachment reads all go that
way; the child does not open the run repo to answer them. When a step
sets `replyByMail` and its turn answers mail, the step invoker sends the
turn's reply through the outbound bridge before the turn returns. This
holds for every step: each top-level step, and each step of a spawned
child run such as an `onTrigger` body, also in a deployment whose only
top-level step is the section. A step's turn runs over a connector thread.
The thread is part of the step's durable state, which lives at the step's
place under the deployment's top-level run. A reply that no turn waits for
is not sent. An aborted step closes its agent, so its cycle cannot reply.
A step sends its reply before it commits its turn, so a crash between the
two fails the step without running it again: the reply goes out at most
once. The child builds the reply's `References`
from the connector thread state, and the supervisor sends the chain as the
child named it. This does not reopen the ownership decision: the child does
not open the mailbox, and there is still exactly one mail owner.

The conversational loop has two first-class shapes, both delivered:

- **An interactive mail agent (`onTrigger({ on: mail, body })`).** The
  body's agent step sets `replyByMail: true`. The section run parks between
  events (§3h); each later inbound mail is a dispatched event
  (`signal.deliver`) that starts a new body run. The body step continues the
  conversation at its place (§3c) and seeds the connector thread, so replies
  thread turn to turn. This is the equivalent of the general harness's
  continuous conversation.
- **A step with `mail_wait`.** A step holds the conversation open within its
  one turn by blocking on `mail_wait`; a newly-arrived mail is
  eager-committed and its notify wakes the wait, independent of turn
  dispatch.

### 3b. Warm-agent lifecycle

> **Superseded.** No agent stays live between turns. Every agent step, the
> step of a one-step workflow included, builds its agent and tools for each
> turn and closes them when the turn ends. The conversation continues through
> the step's committed state (§3c), and the step's workspace lives for one
> attempt. The per-turn build cost is measured by
> `tests/workflow-deploy/latency-gate.bench.ts`. The text below records the
> earlier warm-keep design.

Today the step-invoker is instantiate-send-teardown:
`packages/workflow-host/src/adapters/step-invoker.ts` builds the env, calls
`agentFactory(req.agent, env)`, does one `agent.send`, and `agent.close()`s in
a `finally`. That is correct for a multi-step workflow where each step is a
fresh agent invocation. It is wrong for a long-lived single agent, where
re-materializing tools (and re-spawning LSP) per inbound message is absurd and
loses conversation continuity.

**Decision: the step-invoker gains a warm-keep mode for long-lived single-step
workflows.** Where it lives, when it tears down, how recycle/drain interact:

- **Where it lives.** A per-address warm-agent cache inside the child,
  keyed by the agent's identity (the single step's stepId/address). The cache
  holds the constructed `Agent` (tools loaded, plugins live, LSP subprocess
  attached) across `trigger.fire` frames. The cache lives in the child's address
  space, owned by the run-loop, not in the supervisor.
- **When it's built.** Lazily on the first `trigger.fire` for the address
  (or eagerly at spawn for a hot path; lazy is the default to avoid paying
  tool construction before any mail arrives).
- **When it's torn down.** On `agent.undeploy` (deployment teardown), on child
  `shutdown`, on recycle, and when standby stops the child. A long-lived agent
  is otherwise _not_ torn down between messages — that is the entire point of
  warm-keep.
- **Recycle interaction.** The supervisor's recycle policy
  (`packages/workflow-host/src/supervisor/recycle.ts`) kills and respawns the
  child on drain/SIGTERM/SIGKILL/respawn. On respawn the warm-agent cache is
  empty; the agent is rebuilt lazily on the next trigger, and conversation
  state is restored from the substrate (§3c). Recycle therefore transparently
  re-warms.
- **Drain interaction.** Drain (`packages/workflow-host/src/drain-controller.ts`,
  `supervisor/drain-timeout.ts`) flips the drain signal; in-flight step work
  observes it at the runtime's observation points. A warm agent mid-turn on a
  cancel-mode drain aborts the turn (the step-invoker already wires
  `signal.aborted` -> `agent.close()`); wait-mode lets the turn finish. After
  drain the agent is closed as part of teardown.

**Multi-step steps stay instantiate-send-teardown.** The warm-keep mode is
gated on "single-step workflow whose step is a long-lived agent," not applied
to every step. A 5-step workflow still builds and tears down each step's agent
per invocation; warm-keep there would hold five agents (and five LSP
subprocesses) warm for no benefit.

### 3c. Durability model for the single agent

A long-lived agent today (in-process) has no durability: kill the sidecar and
the connector reactor's in-memory state is gone; reconnect re-provisions from
the persisted config but conversation continuity is whatever the agent's
isogit store last committed. Under the unified host the single agent gains the
multi-step durability model:

- **What a "run" means for a long-lived agent.** In a one-step deployment
  the deployment's first inbound message drives its one `runtimeRun` — one
  `RunStarted` -> `StepStarted` -> `StepCompleted` -> `RunCompleted` bracket,
  committed to the workflow-run repo under `runs/<runId>/...`. The run is
  then terminal, and the supervisor refuses a later mail as
  `workflow_run_terminal`. An interactive agent is an onTrigger section on
  mail (§3h): **one** section run spans every mail, with a park/deliver cycle
  per event and no terminal until the run is torn down, and each mail is a
  new body run. The one-step bracket is the one the former
  `driveTrivialRunChain` projector hand-rolled; the runtime now emits it
  natively because a real `runtimeRun` drives the step, and that projector has
  been deleted (§4).
- **Conversation state across invocations.** The step's
  connector/conversation state is committed to the workflow-run substrate as
  the turn runs: each commit of the inference loop adds an entry, and the
  settle of the turn adds the entry that confirms it. No agent stays live
  between turns: each invocation of the step's place builds the agent and
  restores that state before its turn, so multi-turn continuity survives
  child respawns without creating another top-level run.
- **Where step state lives.** A step's conversation state lives under the
  deployment's top-level run at the step's key,
  `runs/<topLevelRunId>/steps/<key>/`, whichever run the step runs in. The
  key is the step's path of step ids joined with `.`, plus `[i]` for a map
  item, so a top-level step's key is its step id. Each invocation of the
  place continues the conversation the last one committed. The step's tool
  output spills live in its state, at
  `runs/<topLevelRunId>/steps/<key>/state/tool-output/`, and commit with it.
  A step stamps the state with the invocation that wrote it (its run, step
  id and attempt); another invocation rolls back a turn that invocation left
  parked on an approval.
- **Kill+respawn mid-conversation.** If the child dies mid-turn, the in-flight
  run's log lacks a terminal event; `discoverInFlightRuns`
  (`packages/workflow-host/src/child/self-discovery.ts`) finds it on respawn and
  resumes via `runtimeRun(..., { resumeFromEvents })`. The resumed run replays
  from its event log. Recovery does not invoke the crashed step again: it
  records `StepFailed` with code `crash-mid-invocation` and
  `retriesExhausted: true`, and routes to the step's `onFailure` step if it
  declares one (`packages/workflow/src/runtime/recovery.ts`). The turn in
  progress is lost. The conversation state that earlier turns settled stays
  in the substrate, and a later invocation of the step builds its agent again
  and restores that state. This is strictly more
  durable than the in-process runtime, which had no durable run log at all.

**Commit granularity is per reactor commit, settled per turn (§3h).** While
a turn runs, the step's reactor works in an in-memory store that lives for
the invocation; the sidecar keeps no local repository of the conversation.
Each reactor commit adds an entry with its cycle record and new tool output
spills to the workflow-run repo before the reactor goes on. The runtime
commits the turn's base entry once the turn settles, in the same commit as
the run event that settles it (its completion, park, failure or
cancellation), so the state is settled **per turn**, however many times the
step's place runs. A turn that fails before it settles leaves its entries
unsettled, and the next invocation deletes them. Whether one commit per
reactor commit is acceptable write load on the single-writer ref is an
empirical question flagged in §6.

### 3d. Tool materialization and execution in the child (the other hard one)

A workflow step's tools are the step agent's own evaluated tool factories,
which the child holds from the frozen source closure. `attachStepTools` and
`createToolBearingAgentFactory`
(`packages/workflow-host/src/child/step-tools.ts`) compose the plugin chain
(posix reads `env.plugins`; the LSP plugin factory **spawns a subprocess**),
capture each bundle's disposer, and hand the resulting `toolFactories` to
`defineAgent`. On serialization the inert projection replaces
`steps[].agent.toolFactories` with `toolFactoryIds`, a list of bare
`{ id, requires }` metadata
(`packages/workflow/src/definition/workflow.ts`, `projectAgent`), so live
factories do not ride the wire definition.

**The tool-execution locus — stated explicitly, because it determines the
isolation model.** The child _is_ the sidecar binary.
`apps/sidecar/bin/workflow-child` imports `runWorkflowChildFromProcessEnv`,
`createNodeSidecarSubstrateFactory` and `SIDECAR_SUBSTRATE_CONFIG_KEYS` from
`@intx/workflow-host/child`. `createNodeSidecarSubstrateFactory` closes the
factory (`packages/workflow-host/src/child/substrate-factory.ts`) over the
Node storage runtime and the Node workspace hooks, and the factory imports
the grant cap. There is **no cross-process injection of tool
factories** — there could not be, because tool factories are closures and
closures do not cross a process boundary. Tool materialization and tool
_execution_ both happen **inside the child process**: the loader runs there,
the LSP subprocess is a child _of the child_, and a posix/shell tool's
filesystem writes land in the child's filesystem view. The child is therefore
the natural isolation boundary for everything an agent's tools can do — which
is exactly why the isolation unit and the sandbox boundary (§3f and Decision
1 below) are properties of the _child_.

**Decision: materialize and run tools in the child, rooted per-step.**

- **What the child runs:** the step agent's evaluated tool factories. The
  plugin-chain instantiation (including LSP subprocess lifecycle, posix
  `env.plugins` threading, and disposer capture) is
  `packages/workflow-host/src/child/step-tools.ts`. The real step-invoker
  calls that code when building a step's agent. "In the child" means "in the
  process the `bin/workflow-child` binary already runs," not a new process hop.
- **What's reused unchanged:** the `@intx/tool-packaging` package itself, the
  `@intx/agent` `defineAgent` / `createAgent` surface, the
  `@intx/storage-isogit` stores, the inference runtime. None of these are
  re-implemented; the substrate factory the child binary runs calls them.
- **Rooting.** A step's tools run rooted per step under the run (see
  `createSidecarStepBuildEnv`). Tools are built for each turn of every step,
  the step of a one-step workflow included (§3b).

**Layering — why `@intx/workflow-host` stays portable (the clarification
strengthens the call).** `@intx/workflow-host` takes substrate, spawner, mail
bus and step-invoker as injected bindings, and the step-invoker accepts `buildEnv` + `agentFactory`
(`packages/workflow-host/src/adapters/step-invoker.ts`,
`WorkflowStepInvokerOpts`). The package does not depend on
`@intx/tool-packaging` or `@intx/hub-agent`. The factory
(`packages/workflow-host/src/child/substrate-factory.ts`) and the plugin
attachment (`packages/workflow-host/src/child/step-tools.ts`) are what the
child binary loads. An alternative host that ships a different
`bin/workflow-child` reuses the orchestration package unchanged. The
locus (tools run _in_ the child, which is the sidecar binary) is what makes
this clean: one process, one tool runtime, and a portable orchestration
package that does not import that runtime.

This is the second genuinely hard part: the LSP-subprocess-inside-the-child
lifecycle is the riskiest sub-item, and it is what the sandbox boundary
(Decision 1) must contain. See §6.

### 3d-bis. Pluggable sandbox boundary (Decision 1)

> **Status — seam present, concrete boundaries deferred.** The child-launch
> seam described here exists (`SubprocessSpawner` / `SubprocessHandle` /
> `defaultSubprocessSpawner`), but the `SandboxBoundary` strategy and the
> concrete `os-namespace` / `oci-container` implementations are not built yet.
> The seam is slated
> to be renamed to the boundary-neutral `ChildSpawner` / `ChildHandle` as part
> of capability-based placement (see §3f). Sidecar placement has shipped
> along a separate axis: every deployment runs on a sidecar the hub provisions
> through a pluggable provisioner (`ensure` / `destroy`) contract with a
> reconciled allocation lifecycle, and the provisioner decides whether that
> sidecar is dedicated or shared. The in-tree build registers no operator
> provisioner backend, so work runs only on a sidecar a tenant or a principal
> registered, when its placement hint asks for one, and otherwise fails closed.

The child is the isolation unit (§3d). The _mechanism_ that draws that
boundary must be **pluggable**, not pinned to host subprocesses, because the
unit may need to run as a plain process today and a hardened container or
namespace tomorrow without re-architecting the supervisor.

**The seam — where it plugs in.** The supervisor takes its child-launch
strategy as an injected binding. The types `SubprocessSpawner` and
`SubprocessHandle` live on `packages/workflow-host/src/supervisor/types.ts`.
The in-tree Bun spawner is `createBunSubprocessSpawner` on
`@intx/workflow-host/bun`; `apps/sidecar/src/workflow-child-spawner.ts`
resolves the child binary and closes the spawner over it, and the deploy router
(`packages/workflow-host/src/deploy/workflow-host-wiring.ts`) threads the
spawner through to the per-deployment supervisor:

- `subprocessSpawner: SubprocessSpawner` — the function that launches the child
  from the spawn env and returns a `SubprocessHandle` (`pid`, `controlWriter`,
  `controlReader`, `eventReader`, `kill`, `exited`). The in-tree default is
  `defaultSubprocessSpawner` (`createBunSubprocessSpawner(SIDECAR_WORKFLOW_CHILD_BINARY)`),
  which calls `Bun.spawn([binaryPath], { stdio: [...], env, detached: true })`.
  The child leads its own process group. `kill` signals the whole group, and
  the spawner kills the group again before `exited` settles, so a stop also
  reaches the tool subprocesses the child started. The deploy
  router threads `multistepSubprocessSpawner` through
  `createSidecarDeployRouter`.

This seam **is** the sandbox-boundary plug point. A sandbox implementation is a
`SubprocessSpawner` (closing over its own launcher binary or isolate runtime)
that stands the child up inside the chosen boundary and returns a
`SubprocessHandle` whose four IPC surfaces (control reader/writer, event
reader, kill/exited) behave identically to the plain case. The supervisor and
child are already written against `SubprocessHandle`/`SubprocessSpawner` and do
not know how the process was launched — so a sandbox is a spawner swap, not a
supervisor change.

**Abstraction — the `SandboxBoundary` strategy.** Introduce a named strategy
the sidecar selects per child:

- `host-subprocess` (default, dev) — today's `defaultSubprocessSpawner`
  (`Bun.spawn`). No isolation beyond the OS process.
- `os-namespace` (later) — launches the child under `unshare` + `chroot` /
  `pivot_root` with an `overlayfs` rootfs, mapped uid/gid, restricted mounts.
  Provided as a `SubprocessSpawner` closing over a namespace launcher
  that execs `bin/workflow-child` inside the new namespaces.
- `oci-container` (later) — launches the child as a container
  (runc/containerd/Docker) from an image, with the IPC channels (stdio control,
  fd3 event channel) bridged across the container boundary. Provided as a
  `SubprocessSpawner` that creates/starts the container and adapts the
  container's stdio + a passed fd into a `SubprocessHandle`.

Each implementation must satisfy the `SubprocessHandle` contract exactly: the
control channel (NDJSON, Ed25519-signed) and the event channel (fd3, HMAC) must
survive the boundary, and `kill`/`exited` must map onto the boundary's
lifecycle (container stop, namespace process teardown). The fd3 event-channel
inheritance is the sharpest constraint for a container boundary — see THE
CONTRACT below and §6.

**THE CONTRACT — the tool runtime must live inside the boundary.** This is new
design surface §3d/§3f did not previously cover, and it is the load-bearing
constraint of Decision 1. Because tools materialize and execute _in the child_
(§3d), whatever boundary the child runs inside must contain the child's
**entire tool runtime**:

- The workflow's frozen closure, as the sidecar laid it out. The sidecar, not
  the child, downloads the closure's tarballs into its tarball cache and lays
  the closure out under its data dir
  (`packages/workflow-host/src/deploy/node-deployment-closure-store.ts`). The
  child only evaluates the laid-out closure, so the boundary must make that
  directory readable to the child.
- The LSP server binaries (and any other external tool binaries) the plugin
  chain spawns, present and executable in the boundary's filesystem/namespace.

Provisioning implications, stated concretely:

- A **containerized** child needs an **image (or mounted volume)** carrying the
  tool runtime: the Bun runtime + `bin/workflow-child`, the LSP server
  binaries, and the closure directory the sidecar laid out, mounted from the
  sidecar's data dir. The substrate config keys
  (`SIDECAR_SUBSTRATE_CONFIG_KEYS`) and the IPC fds must reach the container.
- A **namespaced** child needs the same artifacts present in its **rootfs**
  (via the overlay's lower layers or bind mounts): Bun, `bin/workflow-child`,
  LSP binaries, and the closure directory the sidecar laid out.
- The **plain subprocess** default inherits the sidecar host's filesystem, so
  the tool runtime is already present — which is why it is the default and why
  it imposes no provisioning work.

A sandbox implementation that draws the boundary but leaves the tool runtime
outside it produces a child that deploys but whose tools fail at evaluation
(missing closure files) or invocation (missing LSP binary). The contract is: **draw
the boundary around the tool runtime, not just around the process.**

**Sequencing — abstraction now, mechanism later.** The `SandboxBoundary`
abstraction and THE CONTRACT are designed and the seam is named **now** (they
shape the §3f isolation domain and the child-keying). The concrete
`os-namespace` / `oci-container` implementations are a **later phase**; the
default stays `host-subprocess` (`defaultSubprocessSpawner`) until then. The
unified-host build does **not** block on container/namespace infrastructure —
it ships on the plain-subprocess boundary, with the abstraction in place so the
hardened boundary is a spawner implementation added later, not a re-design.
This is called out so review does not read Decision 1 as a dependency on
container infra for INTR-209.

#### The boundary is per-rung (recursive)

The `SandboxBoundary` applies at **every spawn rung**, not just sidecar->child.
The child's own `spawnChild` path is the same seam one level down:

- Today, `createSidecarRunChild` (`packages/workflow-host/src/child/substrate-factory.ts`)
  builds the child's `spawnChild` slot via `createInMemorySpawnChild`
  (`packages/workflow-host/src/adapters/spawn-child.ts`), and that adapter
  resolves the child `definitionRef` and delegates to a `runChild` callback that
  runs the sub-workflow **in-process** — reusing the parent's `deps.substrate`
  and the parent-allocated `childRunId`. The recursion is self-referential and
  arbitrary-depth by construction.
- The refinement: `createSidecarRunChild`'s `runChild` gains the **same
  `SubprocessSpawner` / `SandboxBoundary` seam** the rung-0 supervisor has. When
  a node's declared isolation (§3f) calls for a stricter boundary than the
  current rung, `runChild` does not run the sub-workflow in-process; it **spawns
  a sandboxed sub-child** (its own supervisor + child) via the selected
  `SubprocessSpawner`, exactly as rung 0 spawns rung 0's child. When the node
  declares nothing stricter, `runChild` stays on the in-process path — the cheap
  default is preserved bit-for-bit.

So "spawner" is a capability every rung has; the only question at each rung is
whether the next node runs in-process (default) or in a fresh boundary
(isolation-driven).

#### Single-writer discipline across rungs

The workflow-run repo has exactly one writer: the **rung-0 supervisor**. This
must hold no matter how deep the nesting:

- **In-process recursion (today, the default):** every rung shares the rung-0
  child's proxy `RepoStore` (the proxy whose `writeTreeDelta` forwards over
  the control IPC to the rung-0 supervisor). A grandchild's writes
  land under `runs/<grandchildRunId>/...` of the _same_ rung-0 workflow-run repo,
  sibling to its ancestors' subtrees (sub-namespacing in
  `packages/workflow-host/src/child/substrate-factory.ts`). There is one writer and one
  repo; depth only adds `runId` subtrees. **This already works.**
- **Sandboxed sub-child (a hardened rung):** a sub-child in its own
  container/namespace can no longer share the parent's in-memory proxy object.
  It needs its own substrate-write channel back to the **rung-0 single writer**.
  Two routings are possible, and the choice is load-bearing:
  - **Chain routing:** sub-child proxies writes to its immediate parent rung,
    which forwards up to rung 0. Simple to wire (each rung already has an
    upstream control channel) but introduces the **trust-inversion sharp edge**
    (§6): a _more_-isolated grandchild routes its writes through a _less_-trusted
    parent, which can observe or tamper with them. Unacceptable when the reason
    for the stricter boundary was to distrust the parent.
  - **Direct-to-writer routing (recommended):** a sandboxed sub-child gets a
    substrate-write channel **straight to the rung-0 supervisor** (the single
    writer), bypassing intermediate rungs. The supervisor remains the sole
    writer and the sole authority that validates the sub-child's principal
    (`WorkflowRunWorkflowProcessPrincipal` scoped to the deployment). This
    preserves single-writer and avoids the trust inversion, at the cost of the
    supervisor maintaining a write channel per sandboxed rung rather than only
    to rung 0.

  **Decision: direct-to-writer for sandboxed rungs; shared-proxy for in-process
  rungs.** In-process rungs share the parent proxy because they are already
  inside the parent's trust boundary (same process); a sandboxed rung gets a
  direct channel to the single writer because its whole point is to _not_ trust
  the intermediate. This is flagged as an open question in §6 because it makes
  the supervisor's write-channel fan-out a function of sandboxed-rung count.

#### IPC and event threading across rungs

- **Control IPC (NDJSON + Ed25519) and event channel (fd3 + HMAC)** are
  per-rung: each spawn rung establishes the same `SubprocessHandle` surface with
  its immediate parent. A hardened-boundary spawner must make these channels
  survive the boundary (the fd3-across-a-container constraint, §6).
- **Event firehose up multiple rungs:** an `InferenceEvent` emitted in a
  grandchild rides that rung's event channel up to its parent rung, which
  forwards it up to rung 0, which the DeployRouter publishes via
  `publishWorkflowInferenceEvent` to the hub timeline. For **in-process** rungs
  this is a function call up the stack (negligible). For **sandboxed** rungs each
  hop is an IPC forward; deep nesting adds per-hop latency to the firehose (§6).
  Unlike substrate writes, event forwarding _can_ safely chain through parents
  (events are observational, not authoritative), so events chain up while
  sandboxed writes go direct — an asymmetry worth stating explicitly.

### 3e. Event threading

A real step's agent events reach the hub timeline. The transport underneath
them:

- Child emits via `createEventChannelSender` (HMAC over fd3) in
  `packages/workflow-host/src/child/run-child.ts`. The event channel is
  **newline-delimited**: fd3 is a byte-stream pipe, so the kernel may
  coalesce successive frames into one read or split one frame across reads.
  The sender terminates every frame with `\n` and the receiver
  (`receiveEventChannel`) buffers raw bytes and splits on that terminator,
  mirroring the control channel's NDJSON discipline. (The one-write-equals-
  one-frame assumption the channel originally carried held only because the
  channel was empty until events actually flowed; threading real events
  surfaced the framing requirement.)
- Supervisor reads the event channel and the DeployRouter forwards via
  `publishWorkflowInferenceEvent(agentAddress, generation, event, sessionId)` in
  `packages/workflow-host/src/deploy/workflow-host-wiring.ts`.
- The hub fans the event to per-agent listeners -> the timeline.

**Decision: thread the agent's `onEvent` through the step-invoker to the event
channel.** As built:

- `createWorkflowStepInvoker` (`packages/workflow-host/src/adapters/step-invoker.ts`)
  takes an optional `onEvent` sink. `subscribeAgentEvents` subscribes the
  agent's `stream()` before `agent.send`, so the inbound `inference.start` and
  the per-turn and tool-call events are captured, and forwards every
  `InferenceEvent` to the sink. Forwarding is best-effort observability: a sink
  that throws is logged and swallowed rather than aborting the step, and
  `message.received` is excluded as an assembly-internal dequeue signal.
  Omitting the sink leaves the agent's `stream()` unconsumed. The agent lives
  for one turn, so no event reaches the sink after the turn ends.
- `packages/workflow-host/src/child/substrate-factory.ts` supplies the sink instead of
  discarding it, threading it through the per-step env builder and the
  child-run env to the child's event sender. A missing sink on the child path
  is treated as a wiring defect and throws, rather than silently dropping the
  child's inference events from the hub stream.

This was a signature change on the step-invoker adapter plus a call-site
connection — bounded, but it touched the adapter's public surface, so it is
recorded here as a deliberate API change rather than a one-line edit.

### 3f. Multiplexing and workflow-declared isolation granularity (Decision 2)

> **Status — not yet built; direction refined into capability-based placement.**
> The `isolation` declaration and isolation-domain multiplex described below are
> not built yet: `deployments` still keys one child per deployment address,
> and the workflow-definition types carry no `isolation` field yet. The
> workflow-declares-isolation direction is refined into **capability-based
> placement** — a workflow declares the positive runtime capabilities it needs
> (for example `subprocess`, `filesystem`), derived primarily from the tools it
> uses; each execution boundary advertises the capability profile it provides;
> and deploy-time placement selects the cheapest boundary whose profile covers
> the required floor, failing loudly when none fits. Per-node (spawn-rung)
> placement and the security/isolation axis remain deferred.
>
> Placement per execution boundary is not built, but capability placement at
> sidecar granularity is. A workflow declares `sidecarPlacement.capabilities`
> rules that `require` or `block` a capability
> (`packages/workflow/src/sidecar-capabilities.ts`). The Hub combines them with
> tenant policy and matches them against the guarantees that each sidecar
> provisioner declares
> (`packages/hub-sessions/src/sidecar-allocation/deployment-policy.ts`). See
> `docs/SIDECAR_PLACEMENT.md`.

Today one child hosts one deployment: `deployments` keys one supervisor
(thus one child) per deployment address in
`packages/workflow-host/src/deploy/workflow-host-wiring.ts`, and the substrate factory pins one
`WORKFLOW_RUN_REPO_ID` at spawn
(`packages/workflow-host/src/child/substrate-factory.ts`). Neither is a substrate law:

- One child **already** hosts many concurrent runs (the dispatch loop and
  `discoverInFlightRuns` drive N runs; sub-namespacing is `runs/<runId>/...`).
- The scheduler is already list-shaped: `listActiveDeployments: () =>
[workflowRunRepoId]` in the substrate factory.
- The single-writer discipline serializes at the **supervisor**, so more runs
  in one child do not race — the supervisor is the serialization point.

**Decision: generalize from one-repo-per-child to a set, and make isolation
granularity a property the workflow declares — not merely an operator default.**
The DeployRouter keys children by an **isolation domain** that is _computed from
the workflow's declared isolation_; the substrate factory and scheduler accept a
set of workflow-run repos per child.

#### The `isolation` declaration — workflow-level default plus per-node override

Isolation is declarable at **two levels**: the workflow level (the top-level
default that drives the rung-0 child's domain key) and the **per-node** level
(a specific `step` / `childWorkflow` / `map` node may declare a _stricter_
boundary than its enclosing workflow, which is what triggers a sandboxed
sub-child for that node). Both share one shape:

```ts
type IsolationGranularity = "per-tenant" | "per-agent";

interface IsolationSpec {
  /** Child-process sharing granularity. */
  granularity: IsolationGranularity;
  /**
   * Sandbox boundary (§3d-bis / Decision 1) the node's child runs inside.
   * Advisory at authoring time; the sidecar's SandboxBoundary selection and
   * operator policy resolve the effective mechanism.
   */
  sandbox?: "host-subprocess" | "os-namespace" | "oci-container";
}

// Workflow-level default.
interface WorkflowDefinition {
  // ...existing fields...
  isolation?: IsolationSpec; // default { granularity: "per-tenant" }
}

// Per-node override on the primitives that can spawn a rung.
// (packages/workflow/src/definition/primitives.ts)
interface StepPrimitive {
  /* ...existing... */ isolation?: IsolationSpec;
}
interface ChildWorkflowPrimitive {
  /* ...existing... */ isolation?: IsolationSpec;
}
interface MapPrimitive {
  /* ...existing... */ isolation?: IsolationSpec;
}
// And on the matching constructor opts: StepOpts, ChildWorkflowOpts, MapOpts.
```

- **Where per-node isolation attaches.** On the three primitives that are spawn
  triggers (§ "Spawn triggers" below): `StepPrimitive` (per-step isolation),
  `ChildWorkflowPrimitive` (the nested-workflow rung), and `MapPrimitive` (the
  fan-out branch — declared on the `map` node, applied to each fan-out instance
  of its inner `step`). Added to the matching `StepOpts` / `ChildWorkflowOpts` /
  `MapOpts` constructors in `packages/workflow/src/definition/primitives.ts`.
  Primitives that cannot spawn a rung (`gate`, `sleep`, `awaitSignal`,
  `escalation`) do not carry the field.
- **Defaulting — inherit, in-process unless stricter.** Absent per-node
  `isolation` means **inherit the enclosing rung's boundary and run in-process**
  (the cheap default). A node only causes a sandboxed sub-child when it declares
  a granularity/sandbox **stricter** than the rung it would run in. "Stricter"
  is the same ordering used for the operator floor: on granularity
  `per-tenant < per-agent`, and on sandbox `host-subprocess < os-namespace <
oci-container`. A per-node declaration equal to or weaker than the current rung
  is a no-op (it still runs in-process) — a node cannot _relax_ isolation below
  its enclosing boundary (you cannot escape a container by declaring
  `host-subprocess` on a child node; the floor is monotonic going down a rung).
- **Workflow-level defaulting.** Unchanged from Decision 2: `defineWorkflow`
  normalizes an absent workflow-level `isolation` to
  `{ granularity: "per-tenant" }`.
- **Validation.** `defineWorkflow`'s `normalize` validates every `isolation`
  occurrence — workflow-level and per-node — against the allowed
  `granularity` / `sandbox` sets, throwing a structured error on an unknown
  value, and rejects a per-node declaration that is structurally malformed. The
  monotonic-floor check (a per-node value cannot weaken the enclosing boundary)
  is enforced at deploy/spawn resolution, not authoring time, because the
  enclosing rung's _effective_ boundary depends on operator policy not visible
  to `defineWorkflow`.
- **Hashing.** Every `isolation` occurrence — workflow-level and per-node —
  flows into `hashDefinition` via `projectForHash`
  (`packages/workflow/src/definition/workflow.ts`). Per-node isolation is part
  of the content-addressed definition: two definitions differing only in a
  node's declared isolation are different definitions, which is correct — the
  isolation a node runs under is deploy-affecting and the `RunStarted`
  `definitionHash` should reflect it. `projectForHash`'s `projectPrimitive` /
  `projectAgent` already project per-primitive fields; `isolation` joins them.
  (Definition-surface/versioning consideration; see §6.)

#### Spawn triggers (where a new boundary CAN be drawn)

A new sandbox boundary (a sandboxed sub-child) can be drawn only at a node that
spawns a rung, and only when that node's effective isolation is stricter than
its enclosing rung:

- **`childWorkflow`** — the nested-workflow rung (the existing recursion point).
- **per-step isolation** — a single `step` whose agent does
  untrusted/high-value work (shell/file/LSP) runs in its own boundary.
- **`map` fan-out** — each fan-out instance of the inner step runs in its own
  boundary when the `map` node declares isolation; this is the highest-fanout
  spawn case and the one most able to multiply process count (§6).

Every trigger is governed by "only when isolation requires it" — no stricter
declaration than the current rung means the node runs **in-process**, even for
`childWorkflow` and `map`, preserving the cheap path.

#### How `isolation` flows to child-keying

`WorkflowDefinition.isolation` -> the deploy frame's workflow projection -> the
DeployRouter's isolation-domain computation -> the supervisor/child the deploy
binds to:

- **Domain-key derivation** (in the DeployRouter,
  `packages/workflow-host/src/deploy/workflow-host-wiring.ts`, replacing the per-deployment-address
  `deployments` key):
  - `granularity: "per-tenant"` => domain key = the tenant id. All per-tenant
    workflows for one tenant resolve to the **same** key and therefore the same
    child.
  - `granularity: "per-agent"` => domain key = the agent/deployment identity
    (the deployment id / legacy agent slug). Each per-agent workflow resolves to
    a **unique** key and gets its **own** child.
  - The `sandbox` hint, when present, participates in the key (a `per-tenant`
    workflow requesting `oci-container` cannot share a `host-subprocess` child
    of the same tenant — different boundary => different child), subject to
    operator policy resolving the effective boundary first.
- **DeployRouter select/reuse.** On `agent.deploy`, the router computes the
  domain key, then **looks up an existing child** for that key in the
  (generalized) `deployments` map:
  - Hit => register this deployment's workflow-run repo with the existing
    supervisor (add to its repo set / `listActiveDeployments`), push the
    deployment's credentials snapshot, and route its mail address to that child.
    No new process.
  - Miss => spawn a new child via the selected `SubprocessSpawner` (Decision 1),
    seed it with this deployment's workflow-run repo, and record it under the
    domain key.
  - `agent.undeploy` removes the deployment's repo from the child's set; the
    child is torn down only when its set empties.

So two per-tenant workflows for one tenant **share** a child (amortized cost); a
per-agent workflow gets its **own** child (max isolation). The author declares
intent; the router computes the domain and shares or isolates accordingly.

#### Child-keying in the recursive case

The DeployRouter's `deployments` map keys only **top-level (rung-0)**
children — the ones a `agent.deploy` frame binds to. A **per-node** isolated
sub-child is _not_ a sibling under the sidecar's `deployments`; it is a
nested rung **under a running child**, managed by that child's own sub-child
registry:

- **Top-level (rung 0):** keyed by the workflow-level isolation domain in the
  sidecar's `deployments` (`packages/workflow-host/src/deploy/workflow-host-wiring.ts`), as
  above. This is the only map the DeployRouter touches.
- **Nested (rung ≥ 1):** when a node's effective isolation is stricter than its
  rung, the rung's `createSidecarRunChild` `runChild` (the spawner one level
  down) spawns the sub-child and records it in a **per-child sub-child
  registry** — the recursive analogue of `deployments`, owned by the child
  process, keyed by the node id + the node's run instance (for `map`, one entry
  per fan-out instance). Teardown is symmetric: the sub-child is torn down when
  its node's run reaches a terminal phase, and the registry is drained when the
  child shuts down (which the rung-0 supervisor's recycle/drain already
  cascades).
- **Sharing within a rung:** in-process nodes do not get a registry entry (they
  run inside the rung's own process). Sandboxed sub-children at the same rung
  _could_ share a sub-child if they declare the same domain+boundary, but the
  default is per-node-instance (a per-step or per-map-branch isolation is by
  nature an isolation request, so sharing is the exception, not the rule).

The relationship in one line: **the sidecar's `deployments` owns the
forest's roots; each child owns its own subtree.** No global registry tracks
arbitrary-depth rungs — each rung tracks only its direct children, matching the
recursion's shape.

#### The tunable, with cost/benefit

| Granularity           | Who chooses                                  | Process count | Blast radius        | Cost                                                             |
| --------------------- | -------------------------------------------- | ------------- | ------------------- | ---------------------------------------------------------------- |
| Per-agent (own child) | Workflow declares `granularity: "per-agent"` | High (≈ N)    | One agent           | Max isolation; full per-agent process/fd/LSP/cache cost          |
| Per-tenant (default)  | Default / `granularity: "per-tenant"`        | Medium        | One tenant's agents | Amortized tool cache + LSP per tenant; tenant-level fault domain |
| Per-everything        | Operator-only (collapse the domain key)      | 1             | Everything          | Cheapest; one crash kills all agents — dev/small only            |

**Default: per-tenant.** It amortizes the expensive shared resources (tarball
cache, LSP subprocesses, the child process itself) across a tenant's agents
while keeping the fault domain to a tenant — tenants are already the system's
natural trust/isolation boundary.

**Security framing.** `per-agent` is the choice for **untrusted or high-value
agents doing shell/file/LSP work**: because tools materialize and execute in the
child (§3d), a per-agent child means a compromised or runaway agent's tool
activity is confined to a process serving only that agent, and (with a hardened
sandbox boundary, Decision 1) confined to that boundary. The **definition author
declares it** when they know the agent is sensitive; **operator policy** can
raise the floor (below).

**Per-everything is operator-only.** No workflow can declare `per-everything`
(it would let one author collapse other tenants' isolation). It exists solely as
an operator-side collapse of the domain key for dev/small single-tenant
deployments.

#### Operator policy ceiling (open question)

A workflow _declares_ its isolation, but the operator should be able to enforce
a **minimum** regardless of declaration — e.g. "this tenant's agents are always
at least per-agent," overriding a workflow that declared `per-tenant`. The clean
model: the effective granularity = `max(declared, operator-policy-floor)` on an
ordering `per-tenant < per-agent`, resolved in the DeployRouter before the
domain key is computed. **Open question:** where the operator policy floor lives
(tenant config? a sidecar policy file? a hub-side deploy-time check?) and
whether the _sandbox boundary_ is similarly floor-able (operator forces
`oci-container` minimum for a tenant). Flagged in §6; the field shape above does
not block on resolving it — the floor is an additional input to the same domain
computation.

#### What enforces per-run isolation within a shared child

Sub-namespacing: every run's substrate access is keyed `runs/<runId>/...`
(`packages/workflow-host/src/child/substrate-factory.ts` documents this). Each run's
agent gets its own workdir/storage root; the per-step env builder roots storage
per step/run. Two runs in one child cannot see each other's state because every
substrate adapter routes through `runId`. The remaining shared surfaces inside a
multiplexed child are the process itself (a crash/OOM is shared — the
blast-radius cost above), the scheduler singleton (shared, already designed to
list multiple deployments), and the LSP subprocesses / tarball cache (shared; a
wedged LSP is a domain-level fault — tenant-level under the default). A
`per-agent` declaration removes this sharing entirely by giving the agent its
own child.

**Sequencing.** The `isolation` field, its defaulting/validation/hashing, and
the domain-key derivation are designed now. Start the build at **per-deployment
(today's behavior)**, which is the degenerate `per-agent` case, and widen to the
declared `per-tenant` sharing once single-agent durability is proven (§5), so
multiplexing is the _last_ capability added, not entangled with the harder
mailbox/durability work.

### 3g. Identity preservation

A single-agent deploy keeps its run's `run_<hex>@<domain>` address. It uses the
same child/workflow-run model as the multi-step path:

- **Address shape.** A deploy mints one run address, `run_<hex>@<domain>` via
  `formatRunAddress(generateId("workflowRun"), domain)`. Single-agent and
  multi-step deploys share the one address shape; there is no separate
  launched-agent form and no address-space discriminator. A provisioned
  deployment's completed initialization records the published identity key
  under the allocation lock, while the sidecar credential authorizes
  reconnect routing (`packages/db/src/sidecar-allocation-store.ts`).
- **Workflow-run repo id.** The child's workflow-run repo for a single-agent
  deploy is keyed by `workflowRunRepoIdForAddress(address)`
  (`packages/types/src/workflow-run-id.ts`), which sanitizes the run
  address into a substrate-safe slug. The deploy router calls that function
  (`packages/workflow-host/src/deploy/workflow-host-wiring.ts`). The read/write repo-id
  invariant (hub reconstructs the same slug for reads) is preserved.
- **Grants placement.** The supervisor's `onRunStart` binding reads a run's
  grants from `runs/<runId>/grants.json`
  (`packages/workflow-host/src/deploy/workflow-host-wiring.ts`), which the
  sidecar writes from the Hub's `run.grants` frames.

### 3h. One turn per step invocation

**Decision: every agent step runs one inference turn per invocation.** The
workflow decides when a step's place runs again: a retry, an approval
resume, a `loop` iteration, or an `onTrigger` event. The body steps of a
`childWorkflow` step run again each time that step runs again. A step that
runs again continues its conversation, because the conversation is keyed on
the step's place (§3c).
The step does not park between turns, and the step-invoker adapter returns a
reply as `{ output }` or suspends on an approval. An approval resume delivers
a body stamped with the correlationId, so the reactor correlates it with
the rehydrated gate.

**An interactive mail agent is an onTrigger section.** Write it as
`onTrigger({ on: mail, body })` with an agent step in the body that sets
`replyByMail: true`. Each mail is a new body run. The body step continues the
conversation at its place and gets a new workspace, since a workspace lives
for one attempt.

**The section's re-arm.** Between events the runtime parks the section on a
**snapshot-less input control-plane park** -- a `ControlParkKind` of
`"input"`, distinct from the approval park (which carries an
`ApprovalSnapshot` and notifies the host so the sidecar co-writes the hub
approval rows). An input park carries no snapshot and fires no host notify:
the run's owner delivers the next event on the park's channel. The park kind
is recorded on `SignalAwaited`, so parked-correlation recovery reads it and
**skips** input parks -- a snapshot-less park never reaches the
approval-snapshot lookup that a mislabelled park would fail the whole
deployment's re-registration on. The runtime mints a fresh input channel per
event (`env.newId`); the run's owner finds the current one from the reduced
`awaitingSignal.name` -- discoverable, not guessable.

**Bounds and failure shape.** A step's drain default is `cancel`; an explicit
`drainBehavior` wins. `step.timeout` bounds one invocation, so a step in an
onTrigger body has no deadline while the section is idle between events. The
timer is armed per `runStep` entry, so a crash-resume re-entry arms a fresh
one: the bound is per process incarnation, not cumulative across respawns. A
crash mid-turn is run-fatal under the at-most-once settle: the durable
`StepStarted` without a `StepCompleted` settles the step as terminal
`StepFailed`.

**Upgrade.** An earlier version let a step declare a `triggers` count and
re-armed the step on an input park between triggers. `step()` now rejects
`triggers` with an error that names onTrigger on mail. A deployed bundle
inlines its own `@intx/workflow`, so a bundle built with an earlier version
can still give a step the key. The live-to-inert projector refuses such a
step with the same advice. The Hub probe and the child's verified-definition
loader both run the projector, so:

- A new deploy of a definition whose step sets `triggers` fails at the
  probe with that error.
- An existing deployment whose definition set `triggers` fails with that
  error when its workflow child starts, before the loader compares the wire
  hash.

Such a deployment must be rewritten as an onTrigger section and redeployed.
Its conversation can move with the step-state export and import, from
`reply` to `section.reply`. `runStep` also refuses to resume a step that a
run log shows parked on an input channel. A deployed run never reaches that
check, because its child fails first; the check protects runs in memory,
such as `runLocal`. The probe cache version changed with this rule, so each
definition is probed again.

## 4. What gets retired vs reused

### Retired (deleted, not duplicated)

- `packages/hub-agent/src/session-manager.ts`: `provisionAgent`,
  `startSession`/`destroySession`/`abortSession` as the in-process execution
  surface, `restoreSessions`, `persistHubPublicKey`, `onAgentEvent` fan-out,
  the mail-commit queue. `createSessionManager` is not deleted: it survives
  as a shim that does directory teardown over the agent repo store, and the
  rest of the in-process-runtime surface is gone.
- `apps/sidecar/src/default-harness.ts`: the **transport/reactor ownership** —
  the `createHarness` call that owns transport subscription, the connector
  reactor, INBOX draining, `MailEnv.transport` wiring. The `HarnessBuilder`
  seam's harness-wiring role is retired and its composition logic moves (see
  Reused). The seam was later removed; the sidecar passes the provider
  membership check directly to the deploy router as `assertSourceBuildable`.
- The in-process trivial deploy branch (`frame.workflow === undefined`) and
  the hand-rolled run-event projector — `driveTrivialRunChain`,
  `TrivialRunCell`, `TRIVIAL_STEP_ID`, `TRIVIAL_DEFINITION_HASH`. The deploy
  router (`packages/workflow-host/src/deploy/workflow-host-wiring.ts`) has
  none of them. The native `runtimeRun` bracket replaces the projector.
- The `TrivialLaunch` / `TrivialLaunchBindings` / `trivialLaunch` seam in
  `packages/workflow-host/src/supervisor/types.ts` and
  `supervisor/supervisor.ts`: with every deploy going through `spawn()` + real
  step execution, the in-process-launch callback is dead.
- The substrate factory's top-level stub invoker `baseInvokeStep` and the
  throwing-Proxy `StepEnvBase` slots — replaced by a real step-invoker over
  `createSidecarStepBuildEnv` in
  `packages/workflow-host/src/child/substrate-factory.ts`. `childInvokeStep`
  is likewise a real tool-bearing invoker now (INTR-310): the fail-loud
  `ChildStepNotImplementedError` placeholder is gone.

### Reused (one implementation, in the child = the sidecar binary)

- Tool composition: the plugin/LSP chain in
  `packages/workflow-host/src/child/step-tools.ts`, connected via the
  step-invoker's `buildEnv`/`agentFactory`.
- Inference source resolution: the per-step source table the substrate factory
  already parses (`createSidecarStepBuildEnv`, `STEP_INFERENCE_SOURCES`).
- The agent runtime: `@intx/agent` `defineAgent` / `createAgent`, the reactor,
  the connector router and its `snapshot()`/`restore()` surface from
  `packages/harness/src/connector-router.ts` (reused for conversation state, repointed
  to the substrate per §3a).
- Storage: an in-memory context store per invocation; the step's state lives in the deployment's workflow-run repo.
- The entire supervisor/child orchestration, IPC, substrate-write bridge,
  scheduler, recycle/drain/terminal machinery — already real, unchanged in
  shape. The supervisor's timing defaults are in
  `packages/workflow-host/src/supervisor/supervisor-config.ts`: a crash
  respawn waits 1 s, doubling to at most 30 s; three unexpected exits within
  60 s latch the deployment as `crash-looping`; and a respawned child that
  stays up for 60 s resets the counter and the backoff. The "Respawn policy"
  section of `packages/workflow-host/README.md` describes them.
- **The child-launch seam** (`SubprocessSpawner` / `SubprocessHandle` on
  `packages/workflow-host/src/supervisor/types.ts`; `defaultSubprocessSpawner`
  and `SIDECAR_WORKFLOW_CHILD_BINARY` in
  `apps/sidecar/src/workflow-child-spawner.ts`): reused as-is and
  **generalized into the `SandboxBoundary` plug point** (§3d-bis). No change
  to the supervisor/child IPC contract; sandbox implementations are new
  `SubprocessSpawner`s added later.

### New design surface (did not exist before this revision)

> **Status — proposed, not yet built.** The isolation surface listed here
> (`WorkflowDefinition.isolation`, per-node `isolation`, the `SandboxBoundary`
> strategy, and the isolation-domain multiplex key) is not built yet. See
> §3d-bis and §3f for the refined capability-based-placement direction and the
> shipped provisioned sidecar-allocation substrate. The require/block
> capability placement at sidecar granularity is built (§3f,
> `docs/SIDECAR_PLACEMENT.md`).

- `WorkflowDefinition.isolation` (workflow-level) **and per-node `isolation`** on
  `StepPrimitive` / `ChildWorkflowPrimitive` / `MapPrimitive` and their
  `StepOpts` / `ChildWorkflowOpts` / `MapOpts` constructors
  (`packages/workflow/src/definition/primitives.ts`), plus `defineWorkflow`
  defaulting/validation and `projectForHash` inclusion for every occurrence
  (`packages/workflow/src/definition/workflow.ts`), per Decision 2 + the
  recursive refinement.
- The `SandboxBoundary` strategy abstraction + THE CONTRACT (tool runtime lives
  inside the boundary), **applied per-rung** (§3d-bis): the rung-0 supervisor's
  `SubprocessSpawner` seam _and_ the child's `createSidecarRunChild` /
  `createInMemorySpawnChild` `runChild` path gain the same boundary seam.
  Concrete `os-namespace`/`oci-container` spawners are deferred (later phase, §5).
- The DeployRouter isolation-domain key derivation
  (`packages/workflow-host/src/deploy/workflow-host-wiring.ts`, generalizing `deployments`
  from per-deployment-address to per-isolation-domain) **plus the per-child
  sub-child registry** (the recursive analogue, owned by each child), per
  Decision 2 + the recursive refinement.
- The recursive substrate-write routing decision (in-process rungs share the
  parent proxy; sandboxed rungs get a direct-to-rung-0-writer channel; §3d-bis).

### Trivial-named symbols' fate

Every surviving "trivial"-named symbol is renamed to reflect that the
single-step identity path is the canonical single-agent deploy, not a "trivial"
special case — or deleted where the in-process branch it served is gone:

- The one-step definition is what the workflow package evaluates to; no
  `HarnessConfig` wrapper builds it.
- `buildTrivialApprovalSet`: deleted, with no `buildSingleStepApprovalSet`
  replacement. No code builds a separate single-step approval set: every
  deploy, the single-step one included, takes the `ApprovalSet` that the
  probe gate returns as `approvedSurface`
  (`packages/hub-sessions/src/workflow-probe-gate.ts`).
- `isTrivialDeploy` / `trivialBindings` / the trivial orchestrator branch:
  **deleted** — single-step deploys route through the multi-step branch, so no
  `isSingleStepDeploy` replacement was needed.
- `deriveDeploymentId`: deleted. Call sites use `workflowRunRepoIdForAddress`
  (`packages/types/src/workflow-run-id.ts`). The deploy router
  (`packages/workflow-host/src/deploy/workflow-host-wiring.ts`) calls that
  function.
- `TrivialLaunch` / `trivialLaunch` / `trivialClaimedSlugSucceeded`: deleted
  with the in-process branch.

## 5. Phased build path

> **Build status.** Phases 1–4 have landed: the sidecar spawns a child that runs
> a real agent with materialized tools, threads events up, builds the agent for
> each turn, and persists conversation durably across turns and a respawn.
> Phase 5 has two halves. Its retirement of the in-process runtime has landed —
> `provisionAgent`, the trivial deploy branch, and the `driveTrivialRunChain`
> projector are gone; `createSessionManager` survives only as a
> directory-teardown shim. Phase 5's workflow-declared multiplex (isolation-domain keying) and
> Phases 4b/4c (isolation declaration and the sandbox-boundary abstraction) are
> not built yet; that work is refined into capability-based placement (see §3f).
> Phase 6 (hardened per-rung boundaries) remains deferred.

The whole thing ships together (INTR-209 held until done), but the build is
phased so each phase is independently verifiable and the risky work is
front-loaded. Verification prefers a **spawned-child integration test** driving
a real `agent.send` via the **inference test-provider seam** (`BaseEnv.deps`
from `@intx/inference-testing`, since real inference in CI is impractical and
non-deterministic).

### Phase 1 — Child runs a real agent for one step

- **Changes.** Edit the substrate factory as it stood for this phase
  (`apps/sidecar/src/workflow-substrate-factory.ts`; the module lives at
  `packages/workflow-host/src/child/substrate-factory.ts`): replace the
  throwing-Proxy `StepEnvBase` slots in `createSidecarStepBuildEnv` with real
  per-step storage/workdir/directors; replace `baseInvokeStep`'s
  placeholder with a real `createWorkflowStepInvoker({ workflowAuthorize,
buildEnv, agentFactory: createAgent })`. Tools empty for now.
- **Verification.** Spawned-child integration test: a one-step workflow whose
  agent uses the test inference provider returns a real `{ reply }` from
  `agent.send`, not `req.agent.id`. **This is the first proof the child runs a
  real agent.**
- **Riskiest sub-item.** Rooting per-step isogit storage/workdir correctly
  under the workflow-run repo without colliding with the run log.

### Phase 2 — Tool materialization in the child (RISKIEST PHASE)

- **Changes.** Build each step's tools from its agent's evaluated factories
  (`sourceStepToolFactories`) and the plugin/LSP chain in the child-side wiring,
  injected via the step-invoker's `buildEnv`/`agentFactory`. The sidecar applies
  the frozen closure the child evaluates (`applyFrozenWorkflowClosure`).
- **Verification.** Spawned-child integration test: an agent with a posix tool
  invokes it; the result lands in `{ turn }`. A second test with the LSP plugin
  confirms the subprocess spawns and tears down with the agent.
- **Riskiest sub-item.** **The LSP-subprocess-inside-the-child lifecycle.** If
  this proves fraught, it is the signal to revisit isolation granularity (a
  wedged LSP in a shared child is a tenant-level fault) or to reconsider scope.

### Phase 3 — Event threading

- **Changes.** Add `onEvent` to `createWorkflowStepInvoker`
  (`packages/workflow-host/src/adapters/step-invoker.ts`); subscribe the
  agent's event stream inside `invokeStep`; stop voiding `onEvent` in the
  substrate factory.
- **Verification.** The Phase-1/2 integration test asserts `inference.start` /
  turn events arrive at the supervisor's `publishWorkflowInferenceEvent` sink
  and reach the hub timeline.

### Phase 4 — Warm-agent lifecycle + single-agent durability (mailbox decision)

- **Changes.** Warm-agent cache in the child (§3b); supervisor-as-sole-mail-owner
  with synthesized step-input delivery (§3a); conversation state committed to
  the workflow-run substrate (§3c); supervisor-backed outbound transport for
  replies.
- **Verification.** (1) Two sequential messages to one address reuse one warm
  agent and preserve conversation state. (2) Multi-turn conversation over the
  inbox claim-check produces a durable, resumable run log. (3) **Kill + respawn
  the child mid-conversation; `discoverInFlightRuns` resumes and conversation
  state is restored.** This is the milestone that proves the dividend (durable
  single agent) — gate it hardest.
- **Riskiest sub-item.** The mailbox-ownership reconciliation (§3a) and reply
  latency through the inbox/dispatch path (§6).
- **Later change.** The warm-agent cache is removed: every step builds its
  agent for each turn, and conversation state continues through
  the substrate (§3b, §3c).

### Phase 4b — Isolation declaration (workflow + per-node) + sandbox-boundary abstraction (pure additions)

These pieces are designed now and land as **pure additions** before the
multiplex/recursive phases consume them. They do not change runtime behavior on
their own (every default resolves to today's per-deployment / in-process /
`host-subprocess` behavior), so they are low-risk and can land any time after
the field is needed.

- **Changes.** (1) Add `WorkflowDefinition.isolation` (workflow-level) **and
  per-node `isolation`** on `StepPrimitive` / `ChildWorkflowPrimitive` /
  `MapPrimitive` + their constructors
  (`packages/workflow/src/definition/primitives.ts`), with `defineWorkflow`
  defaulting/validation and `projectForHash` inclusion for every occurrence
  (`packages/workflow/src/definition/workflow.ts`). (2) Introduce the
  `SandboxBoundary` strategy + THE CONTRACT around the existing
  `SubprocessSpawner` seam (`SubprocessSpawner` /
  `SubprocessHandle` on `packages/workflow-host/src/supervisor/types.ts`,
  `createBunSubprocessSpawner` on `@intx/workflow-host/bun`,
  `defaultSubprocessSpawner` and `SIDECAR_WORKFLOW_CHILD_BINARY` in
  `apps/sidecar/src/workflow-child-spawner.ts`, threaded by
  `packages/workflow-host/src/deploy/workflow-host-wiring.ts`),
  with only the `host-subprocess` implementation (the existing
  `defaultSubprocessSpawner`) wired. No `os-namespace`/`oci-container` yet.
- **Verification.** (1) `defineWorkflow` defaults absent workflow-level
  `isolation` to `{ granularity: "per-tenant" }` and absent per-node isolation to
  inherit-in-process; rejects an unknown `granularity`/`sandbox` at any
  occurrence; every occurrence round-trips through `hashDefinition` (definitions
  differing only in a node's isolation hash differently). (2) The
  `SandboxBoundary` selection returns the `host-subprocess` spawner for the
  default; build unchanged from Phase 3.
- **Riskiest sub-item.** Hashing inclusion (workflow-level _and_ per-node) is a
  definition-surface/versioning change (§6) — confirm no existing fixture
  hard-codes a definition hash the new fields would shift.

### Phase 4c — In-process recursive honoring (already-exists path, wire the decision)

The in-process recursion already exists (`createSidecarRunChild` self-referential,
`createInMemorySpawnChild`, arbitrary depth). This phase makes it **consult the
declared isolation** and stay in-process when nothing stricter is declared — the
base-build behavior of the recursive model, with **no sandboxed sub-child yet**.

- **Changes.** Thread each node's effective isolation into the rung's
  `runChild` decision (`createSidecarRunChild` in
  `packages/workflow-host/src/child/substrate-factory.ts`): no
  stricter declaration => in-process (today's path, unchanged); stricter
  declaration => a structured "sandboxed sub-child required but the hardened
  boundary is not yet implemented" error (loud, not silent). Add the per-child
  sub-child registry scaffolding (§3f) even though only the in-process branch is
  taken.
- **Verification.** A `childWorkflow` / `map` with no per-node isolation runs
  in-process and its events/writes land under `runs/<childRunId>/...` of the
  rung-0 repo (existing behavior, now under the isolation-aware code path). A
  node declaring a stricter boundary surfaces the structured "not yet
  implemented" error rather than silently running in-process (which would be an
  isolation-policy violation).
- **Riskiest sub-item.** Ensuring "stricter declared but unimplemented" fails
  loud — a silent downgrade to in-process is a security bug (an
  isolation-requiring node running without isolation).

### Phase 4c-assets — Child-definition per-step asset derivation (model A)

> **Status — implemented (INTR-310).** The fail-loud
> `ChildStepNotImplementedError` placeholder is gone; a `childWorkflow`'s child
> steps run real per-step agents end to end.

Phase 4c wires the isolation decision and verifies that a child's events and
writes land under `runs/<childRunId>/...`. It does **not** say where the child
definition's per-step _assets_ come from — the inference sources its agent steps
pin, the tool trees they materialize, the grants they authorize against, and the
sink its events reach. That gap was why `childInvokeStep` began as a fail-loud
stub (`ChildStepNotImplementedError`); this section is the design that closed
it. The model is **A —
child definitions are vendored into the parent deployment**, which is already the
shape of the code: a `childWorkflow` carries its child `{ inline:
WorkflowDefinition }` (`packages/workflow/src/definition/primitives.ts`), so the
child travels inside the parent's content-addressed closure. There is no separate
child deployment and no child `workflow.json`; the assets are derived at **parent
deploy time** and resolved **in-process** at the rung-0 child.

**Definition and hash.** The child definition is resolved in-memory from the
parent's re-verified closure (`loadVerifiedWorkflowDefinitionFromClosure` ->
`childBodiesMap` -> `createInMemorySpawnChild`); the child boot hard-fails rather
than read a definition off disk. The operative deploy / approval / re-verify hash
already covers child content: `computeLiveDefinitionHash` /
`computeWireDefinitionHash` project through `projectChildWorkflow`
(`packages/workflow/src/live-inert-projector.ts`), which recurses into
`definition.inline`, so two parents whose child bodies differ hash differently.
(The runtime `hashDefinition` in `definition/workflow.ts` runs _after_ the inline
-> `{ ref }` rewrite and sees only the positional `${workflowId}__${stepId}` ref;
it is deliberately not extended — a child arm there would be dead code that throws
on function-valued tool factories.)

**Per-step inference sources.** Each child agent step pins its inference-source chain at
parent deploy through the operator-approval gate (`buildInertBodyStepSources`),
exactly as a top-level or onTrigger-body step does. The pins ride the
`referencedDefinitions` wire field, keyed by the deploy-minted
`${workflowId}__${stepId}` handle. The sidecar seals every body's pins into the
per-run record's `bodySources` (the same AES-GCM cipher and version envelope the
top-level `sources` use, namespaced by definition id in the AAD), so a body's
credential material is encrypted at rest in exactly one place. On each run-child
spawn the sidecar decrypts the record and delivers the plaintext body sources
through the spawn env (`WORKFLOW_BODY_SOURCES`), which the child looks up by ref
(`resolveBodyStepSources`); the run child never holds the cipher key. The inert
body enumerator (`enumerateInertBodies`) is generalized to lift both onTrigger
sections and childWorkflow children transitively, so a single recursive walk
records every body's sources under a ref that matches the runtime's per-rung
rewrite; the wire field and per-step approval-gate integration are shared with the
onTrigger-body path. A deployment restored from a record written before body
sources moved into it (its `bodySources` absent) falls back to the legacy
plaintext `assets/workflow/<childBodyRef>/sources.json` for the missing bodies.

**Per-step tools.** Every spawned child's steps run real tools — a
`childWorkflow` step and an onTrigger section body step alike — through the same
**source-tools** arm the top-level source step invoker uses. Tools are available
wherever inference runs; see the invariant in `packages/workflow/README.md`. The
child holds the live, re-verified `WorkflowDefinition`, so each child step's
agent carries live `toolFactories`; the invoker builds its env with the
parent's opened closure for plugin loading and feeds those live
factories straight into the tool slot. A source tool's runtime name is the bare
`definition.name`, for which the capability walk already emitted a
`tool:<name>` grant into the credentials snapshot, so the snapshot authorizes it
directly. This also keeps a body step whose id collides with a parent step id
from reading the parent step's tools: each agent's tools come from its own
evaluated definition.

**Grants (least-privilege).** The operator approves the transitive capability
set: the capability walk folds an inline child's grants into the spawning
primitive's approval (`collectPrimitiveGrants`), so nothing a child step can do
exceeds operator consent. At **runtime** the child is capped to what the child
body itself declares rather than inheriting the whole run's flat grant set.
`buildChildRunEnv`
(`packages/workflow-host/src/child/substrate-factory.ts`) caps the child
through `capAndStageChildGrants`. That helper hands the **pre-rewrite**
definition — its childWorkflow grandchildren still inline — to
`collectDeclaredResources` and `collectDeclaredCredentialConsumers`, then
filters the parent run's grants with
`filterGrantsToDeclaredResources`
(`packages/workflow-deploy/src/child-grant-filter.ts`). Both collectors walk
that same definition, so inline grandchildren fold in, with plugin tool
definitions loaded from the shared closure. The resource collector is
`walkCapabilities`. The consumer collector returns `toolConsumer(factory.id)`
for each factory the body instantiates, including a factory that appears only
inside an inline nested body and a factory whose `definitions` array is empty,
and `actionConsumer(handler)` for each action the body runs that declares
credentials.
Those strings are not grant declarations and do not enter the approval
snapshot. The filter keeps every `deny` / `ask` rule unconditionally
(dropping an `ask` floor would punch through an approval gate). An `allow`
outside the `credential:` family is kept only when its resource pattern covers
a declared resource (via `matchPattern`, so a wildcard grant survives); a
resource of `*` stays on that test. A `credential:` allow (`credential:{id}`
and `credential:*`) is kept only when `conditions.tool` is a string equal to
one of those consumers. The comparison is exact. An unconditioned credential
allow, a non-string `{ tool }` value, and a condition that names a consumer the
body does not run are dropped, and that branch does not fall through
to `matchPattern`. The parent stays the ceiling — the filter only removes
rules, never adds or rewrites one. A live child applies the same filter to
its parent's current grants on each read (the top-level run's live snapshot
for a child of the top-level run, the parent rung's capped grants for a
deeper child), so it holds what a new spawn of the same body would hold. A
grant the top-level run loses, regains, or changes (an effect, a condition,
or a standing approval decision) reaches the child on its next tool call or
step; the child's grants file is not rewritten. Each rung filters its own
parent's grants rather than the top-level grants, because an inline child's
own triggers and `mailAccept` can declare resources that its parent's walk
does not fold in. A grant change reaches a live child when the top-level
run's grants update arrives: the hub sends the run's committed grants ahead
of each signal delivery and each trigger, and the supervisor sends them again
in `authority.set` when the run child restarts. An `always` decision on a
call that matched a wildcard `tool:*` `ask` changes nothing at any
level, because the hub changes only a `tool:<name>` grant that matches
the tool name exactly. The capped set is applied **uniformly
across the child's steps** (matching the top level's flat-union model, not
per-step distinctness) and written into **both** grant sinks: the
`CredentialsSnapshot.steps[].grants` the per-child authorize closure reads for all
three decision kinds — tool-invoke, action-step effects, and credential use — and
the child's own `runs/<childRunId>/grants.json`, which is the birth record
and the input that a grandchild's birth record is filtered from in turn; no
inherited run authorizes against the file. A parent-only `effect:` or a
bare-name `tool:` the child body never declares therefore cannot authorize a
child step. A parent
`credential:` allow authorizes a child step only when its `{ tool }` condition
names a consumer that body runs. (The flat-inheritance model was not a privilege-escalation hole
against the operator — the union is operator-approved — but a child running the
whole run's grants over-grants relative to least-privilege, and holding the
_parent's_ grants rather than the child body's own is a genuine escalation
surface once a real, prompt-injectable agent runs in the child. The cap derives
the child's authority from the child body's definition rather than a deploy-staged
allowlist: the per-child-step walk breakdown is collapsed into the parent at
deploy and never rides the deploy frame, so an in-process re-walk is the source of
truth.)

**Events.** In-process child step events reach the hub through the rung-0 run's
`onEvent`, threaded down into the terminal `RunChildWorkflow` seam as a call
argument (`HostSpawnChild`, wrapped per run), mirroring the suspendable/body
seam. Forwarding is a function call up the stack, per §3d-bis, terminating in
`publishWorkflowInferenceEvent` at the DeployRouter.

**Recursion safety.** A monotone depth counter threads through the spawn seam and
fails loud past a fixed ceiling of 32 (`MAX_CHILD_SPAWN_DEPTH`,
`packages/workflow/src/runtime/child-depth.ts`). A caller may lower the
ceiling but cannot raise it. This is a **stack-safety bound**, not cycle
detection: an authored cross-definition cycle is impossible under inline vendoring
(every lifted `{ ref }` is a strict descendant), so there is nothing to detect —
but a deeply nested authored chain can still overflow the shared rung-0 stack, and
the ceiling backstops it. The counter reports absolute depth across both spawn
seams (the suspendable body rung and the terminal childWorkflow rung).

**One agent per turn.** The child invoker builds the agent for each turn and
closes it when the turn ends, as for every other step (§3b).

### Phase 5 — Workflow-declared multiplex + retire the in-process runtime

- **Changes.** Generalize the substrate factory + supervisor registry from one
  workflow-run repo to a set; replace the per-deployment-address
  `deployments` key with the **isolation-domain key computed from the
  workflow-level isolation** (per-tenant => key by tenant, per-agent => key by
  deployment; `sandbox` hint participates; operator floor applied). Wire child
  select/reuse in the DeployRouter. Delete `provisionAgent` /
  `createSessionManager` / `default-harness.ts` transport-reactor ownership / the
  trivial branch + projector / `TrivialLaunch`. Rename surviving trivial-named
  symbols (§4).
- **Verification.** (1) Two per-tenant workflows for one tenant share a child;
  a per-agent workflow gets its own — assert the `deployments`/domain-key
  mapping. (2) One child hosts two deployments' runs without cross-contamination
  (sub-namespacing holds). (3) Full INTR-209 fixture re-run on the unified host
  (§7). (4) The retired symbols have no remaining callers (build proves it).

### Phase 6 (deferred, separate initiative) — Hardened per-rung sandbox boundaries

Routing `spawnChild` through an actual hardened boundary — launching a sandboxed
sub-child into a namespace/container — lands here, **after** the unified host
ships. This is the `os-namespace` / `oci-container` `SubprocessSpawner`
implementations (rung-0 and recursive), THE CONTRACT's image/rootfs provisioning,
the fd3-across-a-boundary IPC bridging, and the direct-to-rung-0-writer substrate
channel for sandboxed rungs (§3d-bis). It is explicitly **out of INTR-209's
scope** (see §6) — the unified host ships on the in-process / `host-subprocess`
default, and the hardened boundary is added without re-architecting because the
seam and the contract are already in place.

**Milestone where steps first do real work:** end of **Phase 2** — workflow
steps run real agents with real tools, making INTR-209 genuinely functional
(no more placeholder output) even though shipping waits for Phase 5. The
recursive in-process honoring (Phase 4c) and multiplex (Phase 5) complete the
INTR-209 end state; the hardened boundaries (Phase 6) are a follow-on.

## 6. Risks, open questions, alternatives considered

### The two hard parts and their failure modes

1. **Mailbox ownership (§3a).** Failure mode: reply latency. Routing every
   inbound message through the durable inbox claim-check + FIFO dispatch adds
   substrate-write latency on the request path that the in-process harness
   (direct transport subscription) does not pay. For a chatty interactive
   agent this could be perceptible. _Open question:_ is the per-message inbox
   round-trip acceptable for interactive single agents, or does the single
   agent need a fast-path that still commits durably but does not block the
   reply on the full claim-check? This must be measured early (Phase 4).
   Second failure mode: conversation-state commit volume on the single-writer
   workflow-run ref (§3c open question) — committing connector state on every
   turn could overwhelm the single writer. Third failure mode: every turn
   builds the agent and its tools (LSP included) again and restores its
   conversation (§3b), so each turn pays that cost on the reply path, and the
   restore grows with the conversation.
   `tests/workflow-deploy/latency-gate.bench.ts` measures the per-turn cost,
   also for a long conversation.

2. **Tool materialization in the child (§3d).** Failure mode: the
   LSP-subprocess-inside-the-child lifecycle. The child already manages one
   subprocess relationship (it _is_ a subprocess of the supervisor); nesting
   LSP subprocesses under it, per agent, with correct teardown on
   recycle/drain/crash, is the most operationally fiddly part. Failure here
   amplifies the §3f isolation cost (a wedged LSP in a shared child). _Open
   question:_ does LSP need its own supervision/restart inside the child, or is
   "die with the agent" sufficient?

### Decision 1 / Decision 2 risks and open questions

3. **Sandbox boundary + tool provisioning (Decision 1, §3d-bis).** The
   abstraction is low-risk (a spawner swap behind an existing seam) and ships on
   the plain-subprocess default, so it does **not** gate INTR-209. The _concrete_
   hardened boundaries carry a real, separately-scoped provisioning burden: a
   container/namespace child needs the **entire tool runtime inside the
   boundary** (Bun + `bin/workflow-child` + LSP binaries + the closure
   directory the sidecar laid out). Flagged scope item: building the
   `oci-container` boundary is image-pipeline + IPC-bridging work
   (the fd3 event channel crossing a container boundary is the sharpest part)
   that should be its own initiative, not folded into the unified-host build.
   _Open question:_ whether the fd3 HMAC event channel can cross a container
   boundary cleanly, or whether the event channel needs a transport that
   survives containerization (a socket rather than an inherited fd).

4. **`isolation` field as a definition surface (Decision 2, §3f).** Including
   `isolation` in `hashDefinition`/`projectForHash` means it is part of the
   content-addressed identity — correct (isolation is deploy-affecting), but it
   is a **versioning consideration**: adding the field shifts the hash of every
   definition that adopts it, and any fixture or stored artifact that hard-codes
   a definition hash must be regenerated. Phase 4b verification checks this.
   _Open question:_ whether `isolation` should be excluded from the hash and
   carried as deploy metadata instead, if it turns out that two deployments
   differing only in isolation should be considered the "same" workflow for
   audit/dedup purposes. The default position is "include it"; revisit if dedup
   semantics argue otherwise.

### Recursive-host considerations and sharp edges (flagged, not papered over)

5. **Per-step / per-node differing isolation — RESOLVED (was a non-goal).** The
   earlier revision flagged "a workflow whose steps need different isolation" as
   a conscious non-goal. The recursive model **resolves it**: a step,
   `childWorkflow`, or `map` branch declares its own `isolation` (§3f), and a
   stricter declaration spawns a **nested sandboxed sub-child** for just that
   node while the rest of the workflow stays in-process. The earlier worry — "a
   single `runtimeRun` would span two boundaries" — does not arise, because the
   isolated node runs as its **own** `runtimeRun` rung (the existing
   `spawnChild` recursion), not as a foreign-boundary step inside the parent's
   run. The split-into-separate-workflow workaround is no longer required; the
   author declares per-node isolation inline. This is the main thing the
   recursive refinement buys.

6. **Trust inversion: a stricter grandchild whose writes proxy through a
   less-trusted parent.** This is the sharpest edge the recursive model
   introduces, and §3d-bis's substrate-write routing decision exists to defuse
   it. If a sandboxed sub-child (isolated _because_ its work is untrusted, or
   because the parent is untrusted) routed its substrate writes **through** its
   parent rung, a less-trusted intermediate would sit on the write path of a
   more-isolated descendant — able to observe or tamper. The design's answer:
   **sandboxed rungs write direct-to-rung-0-supervisor** (the single writer),
   bypassing intermediates; only **in-process** rungs share the parent proxy
   (and an in-process rung is already inside the parent's trust boundary, so
   there is no inversion). _Open question / residual risk:_ the direct-to-writer
   channel means the rung-0 supervisor must authenticate and authorize each
   sandboxed rung's principal independently, and maintain a write channel per
   sandboxed rung. Whether the supervisor's principal model
   (`WorkflowRunWorkflowProcessPrincipal` scoped to the deployment) is granular
   enough to distinguish rungs — or whether a sandboxed rung needs its own
   principal so a compromised rung cannot forge a sibling's writes — is an open
   question that must be settled before the hardened-boundary phase (Phase 6).

7. **Process/resource count under deep nesting and `map` fan-out.** With
   per-node isolation, a deeply nested or high-fanout workflow can spawn **many**
   sandboxed children: a `map` over N items with the inner step declared
   isolated spawns up to N sandboxed sub-children, each with its own
   process/fd/LSP/tarball-cache cost (THE CONTRACT, §3d-bis). The in-process
   default bounds this (no isolation declared => one process), but a workflow
   that declares isolation on a wide `map` is the worst case. _Open question:_
   the design does **not** yet specify a **depth ceiling** or a **fanout
   concurrency cap** on sandboxed sub-children. Both are probably needed before
   Phase 6 (a runaway `map` of isolated steps could exhaust host processes/fds);
   the cap likely belongs as an operator policy alongside the isolation floor
   (§3f). Flagged as an open question, not designed here.

8. **Credentials snapshot / grants flow to a sandboxed sub-child.** The rung-0
   supervisor reads the credentials snapshot and pushes it over the control
   IPC (`onRunStart`, `grants-updated`). For an **in-process**
   rung the snapshot is shared from the parent (same process): each in-process
   child caps its parent's current grants, which trace back to the top-level
   run's live snapshot reference, so a grant change reaches it as described
   above. For a **sandboxed**
   rung, the sub-child needs its own `grants-updated` push over its own control
   channel — and the grants it receives must be the node's grants, not the
   parent's (a stricter-isolation node may intentionally run with a narrower
   grant set). _Open question:_ whether per-node grants are assembled by rung 0
   (consistent single authority, more channels) or delegated to the parent rung
   (fewer channels, but reintroduces the trust inversion for grants). The
   direct-to-writer decision (sharp edge 6) argues for rung-0 assembling per-node
   grants too. Settle with the principal-model question before Phase 6.

9. **Event-firehose latency up multiple sandboxed rungs.** An `InferenceEvent`
   from a grandchild chains up through each rung to the hub timeline (§3d-bis).
   For in-process rungs this is a function call (negligible). For **sandboxed**
   rungs each hop is an IPC forward, so a deeply-nested isolated workflow adds
   per-hop latency to the firehose. Acceptable for audit/observability (events
   are not on the request path), but flagged so deep nesting's observability lag
   is a known property, not a surprise.

### Isolation lifecycle sharp edges

10. **A shared child cannot safely _downgrade_ isolation in place.** Once a
    per-tenant child is hosting N agents, a new deploy that requires _stricter_
    isolation (per-agent, or a stricter sandbox boundary) must get its **own**
    child — it cannot join the shared one. That is handled correctly by the
    domain-key derivation (a stricter declaration produces a different key, so it
    misses the shared child and spawns its own). The sharp edge is the reverse:
    a deploy that _relaxes_ isolation (per-agent -> per-tenant) for an agent that
    already has a dedicated child does not retroactively fold it into the shared
    child — it keeps its own until torn down and re-deployed. This is acceptable
    (relaxation is not a safety concern and converges on next deploy) but is
    called out so "isolation changes apply on next deploy, not live" is an
    explicit contract. _Open question:_ whether a live isolation change should
    force a recycle to converge immediately, or whether next-deploy convergence
    is sufficient (the design assumes the latter).

### Alternatives rejected

- **Harness-beside-runtime (path 1).** Run the existing harness, with its own
  transport subscription, next to the workflow runtime in the child. Rejected:
  process unification without the durability dividend; leaves two
  mail-ingestion paths alive in one process. (§3a.)
- **In-process-everything.** Keep the in-process harness as the one model and
  have the workflow runtime drive steps in-process in the sidecar, never
  spawning a child for single agents. Rejected as the _end state_ because it
  gives up the durable, resumable, audited execution that the child model
  provides and that multi-step workflows require — but **retained as the
  fallback** if Phase 4 shows the mailbox round-trip latency is unacceptable
  for interactive agents. If that happens, the honest answer may be a hybrid:
  multi-step on the child, single interactive agents in-process. This is the
  most likely thing that makes the project bigger than scoped.
- **Always-spawn-naive.** Route the single agent through the existing
  instantiate-send-teardown step-invoker with no warm-keep. Rejected at
  first because it re-materializes tools and re-spawns LSP per message and
  lost conversation continuity. This is now the chosen design: the
  conversation continues through the step's committed state (§3c), so a
  per-turn build keeps continuity, and the per-turn build cost is measured by
  `tests/workflow-deploy/latency-gate.bench.ts`. (§3b.)

### What could make this bigger than scoped

- The mailbox round-trip latency forcing a single-agent fast-path or a
  hybrid (the in-process fallback above). **This is the biggest scope risk.**
- The per-turn agent build (§3b) proving too slow for an interactive agent.
- LSP lifecycle in the child proving to need real supervision.
- Conversation-state durability granularity forcing a substrate-write-volume
  redesign on the single-writer ref.
- The hardened sandbox boundaries (`os-namespace` / `oci-container`) and the
  recursive direct-to-writer / per-rung-IPC work — a deliberately **deferred,
  separate initiative** (Phase 6; the abstraction + contract + in-process
  recursive honoring ship now on the plain-subprocess default). If a security
  requirement forces a hardened boundary into INTR-209's scope, the
  image/IPC-bridging work plus the trust-inversion / principal-model / depth-cap
  open questions (sharp edges 6–8) are substantial. Keep Phase 6 out of the
  unified-host build unless explicitly required.

### What I am least sure about

Two things, both empirical and both deferred past the INTR-209 base build:

- **The mailbox-ownership latency tradeoff (§3a).** Whether an interactive
  single agent can tolerate the durable inbox/dispatch round-trip on every
  message is an empirical question I cannot answer from the code. **Phase 4 must
  measure this before Phase 5 commits to deleting the in-process runtime.** If
  unacceptable, the in-process-everything fallback (hybrid) becomes the honest
  end state, narrowing the goal from "one host for everything" to "one host for
  durable/multi-step work; in-process for interactive single agents."
- **The recursive trust/principal model (sharp edges 6 + 8).** The
  direct-to-writer routing for sandboxed rungs is the right _shape_, but whether
  the supervisor's principal model can distinguish and authorize per-rung writes
  and per-rung grants — so a compromised sandboxed rung cannot forge a sibling's
  writes or read a sibling's grants — is unsettled. This only bites at Phase 6
  (hardened boundaries); the in-process base build does not hit it (in-process
  rungs are inside the parent's trust boundary by construction). But it must be
  designed before any sandboxed rung ships, and I am not yet sure the existing
  `WorkflowRunWorkflowProcessPrincipal` (scoped to the deployment, not the rung)
  is granular enough.

### Sanity-check: do the recursive refinement and the earlier decisions still hold?

The operator asked whether the recursion breaks the two load-bearing earlier
decisions. It does not — confirmed against the code:

- **Mailbox ownership (§3a) holds.** The recursion is **below the mail layer**.
  Only the **rung-0** supervisor owns mail (`mailBus.registerAddress` /
  `subscribeMailForAddress`, the inbox claim-check, the dispatch loop). A
  sub-child at any rung is driven by **`spawnChild`** (the runtime's
  `SpawnChildWorkflow` seam invoked when `runtimeRun` reaches a `childWorkflow` /
  `map` node), **not** by inbound mail — `createSidecarRunChild`'s `runChild`
  takes a materialized `input` and a parent-allocated `childRunId`, never a mail
  subscription. So there is still exactly one mailbox owner regardless of nesting
  depth; the single-owner invariant is untouched.
- **Agent lifecycle (§3b) holds.** No agent stays live between turns at any
  rung. Per-node sub-children are **per-invocation**: a
  `childWorkflow` / `map` node spawns its sub-child when `runtimeRun` reaches the
  node and tears it down when that node's run reaches a terminal phase
  (`createSidecarRunChild`'s `runChild` already `stop()`s the per-run signal
  channel in a `finally`).

No earlier decision is broken by the recursion. The recursion sits strictly
below mail and strictly below the rung-0 run; it reuses the existing
`spawnChild` seam and only adds the per-rung pluggable boundary on top.

## 7. Verification and acceptance

> **Planned / Not Yet Implemented.** Check classes 3 and 4 below depend on
> the `isolation` declaration, the isolation-domain multiplex key and the
> `SandboxBoundary` strategy. None of these exists, so the checks that use
> them have no tests today.

The unified host is proven by four classes of check:

1. **Existing INTR-209 fixture, re-run on the unified host.** The green
   `tests/workflow-deploy/multistep-signal.test.ts` fixture (and the
   `packages/workflow-host/src/deploy/workflow-host-wiring*.test.ts` suite)
   must pass unchanged against the unified host — multi-step
   deploy/dispatch/signal/drain/resume must continue
   to work, now with **real** step output instead of placeholder. A passing
   fixture with real step execution is the multi-step acceptance gate.

2. **New single-agent durability integration tests** (spawned child, test
   inference provider):
   - Two sequential mails to an onTrigger section on mail continue the
     conversation of its body step; each event builds the agent again. A
     one-step deployment answers the first mail and refuses the second.
   - Multi-turn conversation produces a durable, resumable workflow-run log.
   - Kill + respawn mid-conversation: `discoverInFlightRuns` resumes and
     conversation state is restored from the substrate.
   - Identity: the run keeps its `run_<hex>` address; its completed
     initialization records the public key; grants resolve from the run's
     `grants.json` and an authorize call that depends on a granted resource
     succeeds while an ungranted one fails closed.

3. **Multiplex + workflow-declared isolation integration tests.**
   - One child hosts two deployments' runs concurrently; assert no
     cross-contamination of run logs, conversation state, or grants
     (sub-namespacing holds), and that one run's failure does not corrupt the
     other.
   - Two `per-tenant` workflows for one tenant resolve to the **same** child
     (shared domain key); a `per-agent` workflow gets its **own** child —
     assert the domain-key -> child mapping.
   - `defineWorkflow` unit tests: absent workflow-level `isolation` defaults to
     per-tenant; absent per-node isolation inherits in-process; unknown
     `granularity`/`sandbox` at any occurrence is rejected; every occurrence
     round-trips through `hashDefinition`.
   - `SandboxBoundary` selection returns the `host-subprocess` spawner for the
     default (the hardened boundaries are out of scope for INTR-209 and are not
     gated here).

4. **Recursive in-process honoring integration tests** (the base-build recursive
   behavior; hardened boundaries deferred to Phase 6):
   - A `childWorkflow` / `map` node with **no** stricter isolation runs
     in-process; its events and writes land under `runs/<childRunId>/...` of the
     rung-0 workflow-run repo (sub-namespacing across depth holds), and the
     single writer remains the rung-0 supervisor.
   - A node declaring a **stricter** boundary (with hardened boundaries
     unimplemented) surfaces the structured "sandboxed sub-child required but not
     yet implemented" error — **not** a silent in-process downgrade (an
     isolation-policy violation must fail loud, per Phase 4c).
   - The per-child sub-child registry tears a sub-child down when its node's run
     terminates; rung-0 recycle/drain cascades to nested rungs.

Acceptance for go-live: all four classes green, the in-process runtime symbols
have no remaining callers (build-enforced), and the Phase-4 latency measurement
is within an agreed interactive budget (or the hybrid fallback is explicitly
adopted with the operator's sign-off). The hardened per-rung boundaries (Phase 6)
are explicitly **not** a go-live gate for INTR-209.

## Appendix: stable reference index

- In-process runtime (retired): `provisionAgent`, `startSession` and
  `restoreSessions`, deleted from `packages/hub-agent/src/session-manager.ts`;
  `packages/hub-agent/src/harness-builder.ts` (`BuildHarnessArgs`,
  `HarnessBundle`), deleted.
- Survived, repurposed: `createSessionManager`
  (`packages/hub-agent/src/session-manager.ts`, now a directory-teardown shim
  over the agent repo store).
- Plugin-chain composition: `packages/workflow-host/src/child/step-tools.ts`
  (`createToolBearingAgentFactory`, `attachStepTools`).
- Source-admission gate: the `assertSourceBuildable` dependency of
  `createSidecarDeployRouter` in
  `packages/workflow-host/src/deploy/workflow-host-wiring.ts`; the sidecar
  supplies a membership check against its adapter registry.
- Harness runtime: `packages/harness/src/harness.ts` (`createHarness`,
  `Harness`, `MailEnv`, `MailToolWrapper`, `createWrappedStorageOverrides`,
  connector router).
- Agent runtime: `packages/agent/src/env.ts` (`BaseEnv`);
  `@intx/agent` (`defineAgent`, `createAgent`).
- Step-invoker: `packages/workflow-host/src/adapters/step-invoker.ts`
  (`createWorkflowStepInvoker`, `WorkflowStepInvokerOpts`, `invokeStep`).
- Supervisor: `packages/workflow-host/src/supervisor/supervisor.ts`
  (mail ingestion, dispatch loop, `spawn`); `supervisor/credentials.ts`
  (`CredentialsSnapshot`, `hashGrants`); `supervisor/types.ts`
  (`WorkflowSupervisorBindings`, `SubprocessSpawner`, `SubprocessHandle`);
  `supervisor/recycle.ts`; `drain-controller.ts`.
- Child: `packages/workflow-host/src/child/run-child.ts`
  (`runWorkflowChild`, `loadVerifiedWorkflowDefinitionFromClosure`, event
  sender, `trigger.fire` handling); `packages/workflow-host/src/child/self-discovery.ts`
  (`discoverInFlightRuns`).
- Mail bus: `packages/workflow-host/src/mail-bus/hub-transport-adapter.ts`
  (`routeInbound`, `subscribeMailForAddress`).
- Substrate factory: `packages/workflow-host/src/child/substrate-factory.ts`
  (`createSidecarSubstrateFactory`, `createSidecarStepBuildEnv`, the real
  top-level step-invoker, `childInvokeStep` — the real tool-bearing
  child-runtime invoker (INTR-310), `buildChildRunEnv`,
  `capAndStageChildGrants`, `readChildStepInferenceSources`,
  `SIDECAR_SUBSTRATE_CONFIG_KEYS`, `STEP_INFERENCE_SOURCES`,
  `listActiveDeployments`, sub-namespacing).
- Child grant cap: `packages/workflow-deploy/src/child-grant-filter.ts`
  (`collectDeclaredResources`, `collectDeclaredCredentialConsumers`,
  `filterGrantsToDeclaredResources`). The factory imports all three from
  `@intx/workflow-deploy/child-grants`. Tests replace them through
  `SidecarRunChildDeps`.
- Child binary (the child _is_ the sidecar binary): `apps/sidecar/bin/workflow-child`
  (imports `runWorkflowChildFromProcessEnv`, `createNodeSidecarSubstrateFactory`
  and `SIDECAR_SUBSTRATE_CONFIG_KEYS` from `@intx/workflow-host/child`).
- Deploy router: `packages/workflow-host/src/deploy/workflow-host-wiring.ts`
  (`createSidecarDeployRouter`, `deployMultiStep`, `deployments`,
  `publishWorkflowInferenceEvent` as an injected dependency). The workflow-run
  repo id is `workflowRunRepoIdForAddress`
  (`packages/types/src/workflow-run-id.ts`).
- Child-launch / sandbox-boundary seam (Decision 1): `SubprocessSpawner` and
  `SubprocessHandle` on `packages/workflow-host/src/supervisor/types.ts`;
  `createBunSubprocessSpawner` on `@intx/workflow-host/bun`;
  `defaultSubprocessSpawner` and `SIDECAR_WORKFLOW_CHILD_BINARY` in
  `apps/sidecar/src/workflow-child-spawner.ts`; `multistepSubprocessSpawner`
  threaded through `createSidecarDeployRouter`
  (`packages/workflow-host/src/deploy/workflow-host-wiring.ts`).
- Workflow-definition surface (Decision 2, isolation not yet added):
  `packages/workflow/src/definition/workflow.ts` (`WorkflowDefinition`,
  `WorkflowConfig`, `SingularWorkflowConfig`, `defineWorkflow`, `normalize`,
  `hashDefinition`, `projectForHash`, `projectPrimitive`, `projectAgent`). The
  workflow-level `isolation` field will attach here; the refined direction
  carries capability requirements rather than an isolation declaration (see §3f).
- Per-node definition surface (recursive refinement, not yet added):
  `packages/workflow/src/definition/primitives.ts` (`PrimitiveBase`,
  `StepPrimitive`/`StepOpts`, `ChildWorkflowPrimitive`/`ChildWorkflowOpts`,
  `MapPrimitive`/`MapOpts`). Per-node `isolation` will attach to the
  spawn-trigger primitives and their constructors.
- Recursive spawn / per-rung host (already exists; the recursion point):
  `packages/workflow-host/src/child/substrate-factory.ts` (`createSidecarRunChild`
  self-referential `runChild`, sub-namespace `runs/<runId>/...`, proxy
  `RepoStore`); `packages/workflow-host/src/adapters/spawn-child.ts`
  (`createInMemorySpawnChild`, `SpawnChildWorkflow`, `RunChildWorkflow`);
  child-process principal
  `WorkflowRunWorkflowProcessPrincipal`.
- Identity: `packages/types/src/workflow-run-id.ts`
  (`workflowRunRepoIdForAddress`);
  `packages/types/src/agent-address.ts`
  (`formatRunAddress`, `parseRunAddress`, `isRunAddress`);
  `packages/db/src/sidecar-allocation-store.ts` (initialization key record);
  `packages/hub-sessions/src/hub-session-lookups.ts`
  (`resolveRoutableAddress`); sidecar reconnect identity and hosted bindings in
  `packages/hub-sessions/src/ws/sidecar-token-authenticator.ts`.
- Transport interface: `packages/types/src/mail-transport.ts` (`MessageTransport`).
- Tool packaging: `@intx/tool-packaging` (`applyFrozenWorkflowClosure`,
  `materializeClosure`, `createTarballCache`).
- INTR-209 fixture: `tests/workflow-deploy/multistep-signal.test.ts`.
