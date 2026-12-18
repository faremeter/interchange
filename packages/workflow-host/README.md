# @intx/workflow-host

Production-host implementations for the abstract
`WorkflowRuntimeEnv` from `@intx/workflow`.

The one-shot probe has separate entry points: the sidecar host imports
`createWorkflowProbeExecutor` from `@intx/workflow-host/probe`, while its
child imports `runWorkflowProbeChildFromProcessEnv` from
`@intx/workflow-host/probe/child`. A host that does not run the probe child
as a Node process takes `runWorkflowProbeChild` from
`@intx/workflow-host/probe/child/core` instead and passes its own env record,
result sink and closure opener. The child takes `walkCapabilities` from
`@intx/workflow-deploy/capabilities`. These child entry points load the
workflow definition and projection helpers without importing the supervisor,
repository storage, or execution-frame schemas. Workflow packages can use
`@intx/workflow/definition` and `@intx/agent/authoring` to preserve that
separation when their own entry modules load.

The host is the part of the workflow runtime that knows how to
talk to real infrastructure: a `workflow-run` repo, the
substrate's per-repo lock, an inference harness, child-workflow
spawning. It is intentionally host-agnostic at the import layer —
nothing in the package name or public API presumes a specific
deployment context (sidecar, CLI, integration test harness, an
out-of-process supervisor variant). Each is expected to instantiate
the same package with its own dependency-injected bindings rather
than fork another app.

The package is organized along the abstract pieces it implements:

- `adapters/` — concrete implementations of the four
  `WorkflowRuntimeEnv` adapter slots. `repo-store.ts` wraps the
  workflow-run substrate (with `seq_conflict` translated to a
  single-writer-invariant programming error). `blob-substrate.ts`
  spills above 1 MiB. `step-invoker.ts` constructs an in-process
  agent per step. `spawn-child.ts` resolves a `definitionRef` and
  delegates the spawn to a runtime-supplied callback.
- `seams/` — the substrate-shaped seams. `scheduler.ts` runs both a
  startup recovery walk and a live `subscribeKind` loop so a
  `TimerSet` committed by an active workflow process fires without
  waiting for a process restart. `signal-channel.ts` funnels live
  `SignalReceived` commits into the matching awaiter. The channel
  reads `unconsumedSignals` through its injected `readState`
  reader, but every production call site passes an `emptyState`
  reader, so that queue is always empty in production: a pre-await
  signal resolves through the live `subscribeKind` tail, and
  resume rehydration of a signal that arrived while the run was
  offline is not wired. Plumbing the runtime body's own `RunState`
  reader into the child is what that capability waits on.
- `ipc/` — control and event channel implementations the
  supervisor wraps. Threat model lives at the top of
  `ipc/index.ts`; the supervisor imports the individual primitives without
  constructing the combined control-payload union. Each message kind's top-level
  validator is built on first receipt and cached; shared payload schemas and
  the message header are still constructed at module load. The event receiver
  authenticates and validates each payload into the canonical `InferenceEvent`
  type, which the deploy router forwards without a second validation pass.
- `supervisor/` — the per-deployment supervisor. See the next
  section.
- `child/` — the workflow-process child entry function
  (`runWorkflowChild`) plus the process-boundary helper
  (`runWorkflowChildFromProcessEnv`) hosts use to compose their own
  thin binary. The package no longer ships a `bin` entry; each host
  owns the binary that wires its substrate factory into the
  process-shaped boundary. See "Child Entry" and "Hosting the
  workflow-process child" below.

Public surface (the package barrel re-exports these):

- `createWorkflowRunRepoStore` — the production `RepoStore` adapter.
- `createWorkflowRunBlobSubstrate` — the production `BlobSubstrate`
  adapter with 1 MiB inline-vs-blob spill threshold.
- `createWorkflowStepInvoker` — the production `StepInvoker` adapter.
- `createInMemorySpawnChild` — the production `SpawnChildWorkflow`
  adapter.
- `createWorkflowSupervisor` — the per-deployment supervisor
  factory. See "Supervisor" below for the bindings shape.
- `commitCancelRequested` — low-level Q3 `CancelRequested` commit
  primitive the supervisor invokes for every cancellation origin.

Plus the relevant options and callback types (`StepEnvBase`, `StepBuild`,
`RunChildWorkflow`,
`WorkflowSupervisorBindings`, `SubprocessSpawner`,
`MailBusBindings`, `PrincipalSigner`, `SignedPayload`, etc.).

### Local entry

`@intx/workflow-host/local` exports what a caller needs to run a definition
with `runLocal` and the real step invoker, with no hub and no sidecar:

- `createWorkflowStepInvoker`, `createToolBearingAgentFactory`,
  `attachStepTools` and `attachStepCredentialWiring` — the step invoker and the step tool builders
  the deployed host uses.
- `createCredentialsBackedAuthorize`, `createGrantEvaluator` and
  `createSnapshotGrantsResolver` (with its `StepGrantsResolver` type) — the
  authorize closure a run child authorizes with, its grant evaluator, and
  the per-step grants resolver over a credentials snapshot reference, which
  also gives Gate 2 a step's grants.
- `createLocalCredentialsSnapshot` — the grants a deployed source-ref run
  holds, derived from the definition.

Nothing this entry imports is a Node or Bun module, so it bundles for a
browser; `tests/workflow/local-runtime-browser-bundle.test.ts` checks that.
The package root, `/probe`, `/probe/child/core`, `/child/core` and `/deploy`
load no Node module either: they take the host's pieces injected. `/spawn`
also loads no Node module. Code that reaches isomorphic-git still expects
a `Buffer` polyfill (such as `@intx/storage-isogit/browser` or workerd's
`nodejs_compat`).
Node-only adapters live on dedicated subpaths: `/node` (on-disk closure
opening and process-env child booting), `/child` (Node child process wrapper),
`/probe/child`, `/deploy/node`, and `/testing`. The Bun-only child spawners
live on `/bun`.

## Supervisor

`createWorkflowSupervisor(bindings)` returns a per-deployment
supervisor that owns the deployment's workflow-process child: one at a
time, replaced across recycles and respawns, and none in standby. The
supervisor is host-agnostic library code; the host supplies its own
concrete bindings.

### `WorkflowSupervisorBindings`

The constructor argument shape:

- `repoStore` — substrate-shaped `RepoStore` handle. The supervisor
  reads grants and commits events through this one handle. Per-
  principal write-sites pass the principal kind explicitly; there
  is no per-principal `RepoStore` view.
- `signAsPrincipal: (kind, payload) => SignedPayload` — host-owned
  per-principal signing callback. The supervisor never holds the
  principal's private key; it asks the host to mint a signature
  under the named principal's identity. Today the only kind the
  supervisor signs as is `"supervisor"`, used for every
  CancelRequested origin in the Q3 map except `hub-admin`.
- `mailBus` — minimal `MailBusBindings` shape: `registerAddress`,
  `unregisterAddress`, `subscribeMailForAddress`. The supervisor
  registers the deployment's address at spawn time, subscribes to
  inbound mail, and unregisters on teardown.
- `subprocessSpawner` — invoked once per spawn to launch the
  workflow child. A process host closes its spawner over its
  `bin/workflow-child` script (production wires `Bun.spawn`); another host
  supplies its own worker/isolate spawner, and tests inject a mock.
- `layoutSteps` — derives the deployment's step ids
  from the definition the first child reported,
  once the supervisor has checked it against the approved hash. The
  supervisor keeps those ids for every later respawn.
- `onRunStart` — reads a run's credentials snapshot, which the
  supervisor sends in each `authority.set`.
- `substrateEnv`, `workflowRunRepoId`, `workflowRunRef`,
  `anchorRunId`, `deploymentMailAddress`,
  `ipcKeyPairFactory?` — per-deployment configuration the supervisor
  needs in its closure state.

### Deploy routing

The sidecar's deploy router is the single ingress for inbound
`agent.deploy` frames; its production wiring lives at
`src/deploy/workflow-host-wiring.ts` in
`createSidecarDeployRouter`. `createSidecarWorkflowRuntime`
(`src/deploy/sidecar-workflow-runtime.ts`) builds the router together
with what a hub link needs around it: the inbound mail, signal, drain,
grants and credentials routers, the workflow-run pack client, restorer
and pushing store, and the routing of deployment addresses on `welcome`
and disconnect. Its `restore()` restores the persisted deployments; the
host connects its link right after it resolves. Every deploy stages through the
workflow-run substrate. The router constructs a fresh per-deployment
supervisor and drives its `spawn(opts)` lifecycle: key minting, child spawn via
`subprocessSpawner`, mail-bus registration, and IPC handshake.

A frame without a workflow is rejected -- there is no in-process
deploy path.

### Lifecycle

`spawn(opts)` performs the IPC handshake (mint channelId, mint HMAC
key, mint IPC Ed25519 keypair, build spawn-time env, invoke the
spawner, wait for the child's `definition` frame and check its
projection against the approved hash), derives the step ids from
that projection through the host's `layoutSteps`, sends
`authority.set` with the snapshot `onRunStart` returns, registers the deployment's mail address, waits for
the child's `ready` frame, and begins forwarding inbound mail as
`trigger.fire` control frames. The IPC private key
never leaves the supervisor's closure — only the public key (as
`HOST_PUBKEY`) ships in spawn-time env.

`requestCancel(opts)` signs and commits a `CancelRequested` event
through `signAsPrincipal("supervisor", ...)` for every origin in
the Q3 map. The `self`-origin case carries the workflow-process's
stated reason; the supervisor wraps it into the same supervisor-
signed shape as the operator and drain origins.
When a child is active, it first flushes and pauses its runtime event
writer. The supervisor commits the signed cancellation while that writer
is paused, then releases the child to apply cancellation. A child that
does not respond still requires the caller's forced-stop deadline.

`shutdown()` unregisters the mail address, kills the child, and
disposes subscriptions. Concurrent callers await the same teardown through
confirmed child exit, including a replacement still awaiting readiness.
A replacement cannot spawn once shutdown begins.
It releases pending cancellation waits and requests the kill before waiting for
the dispatch loops, so a child that stops reading its control pipe cannot block
its own forced termination. The kill escalates from SIGTERM to SIGKILL after
the kill timeout, so a child that traps SIGTERM cannot block it either.
Already-started cancellation commits finish before the supervisor releases its
bindings, and so does every dispatch loop still running, including the loop of
a cohort a recycle has just replaced.

`drain(opts)` sends the drain control mail and waits for in-flight
runs to drain per each step's `drainBehavior`; on the drain-timeout it
escalates to a signed `CancelRequested{origin: "supervisor-drain"}`.

`recycle(opts)` tears the current child down and stands a fresh one up
against the SAME definition (same materialized source closure). A
deployment keeps its definition for its life; a different definition
means a new deployment. Operator,
supervisor-policy (max-uptime / max-rss / grants-staleness), and
workflow-process-self-initiated origins all funnel through the same path.

### Respawn policy

An UNEXPECTED child exit — a crash, OOM, panic, or signal, as opposed
to a supervisor-initiated shutdown or recycle — is detected by watching
the child process's `exited`, not the IPC channel: a clean process
death ends the channel readers without a protocol-level crash callback,
so `exited` is the only universal death signal. The supervisor
classifies the exit by which child exited and the lifecycle phase — an
exit of the current running child that no planned teardown owns is
unexpected.

On an unexpected exit the supervisor, with no external intervention:

1. Replays any mail stranded mid-flight — entries the dead child's
   in-flight dispatch left in the per-address `processing/` subtree —
   back into `inbox/` under their original `<receivedAt>-<identity>`
   keys. Those keys sort ahead of any mail that arrived during the
   kill/respawn gap, so the stranded entry is re-dispatched first and
   FIFO ordering holds across the respawn boundary. Mail a live run
   already took, its start mail or a turn it received, stays in
   `processing/`: the resumed run carries on with it, and the supervisor
   consumes it once the run reaches a new park or ends, retrying a failed
   consume a few times. A park the run only re-enters from its log does
   not count, so until then the mail stays in `processing/`, never
   delivered again. A recycle replays the same way, once it has killed the old
   child, so the child cannot take mail between the check of what its runs
   took and the replay.
2. Spawns a fresh workflow-process child against the same definition
   (reusing the recycle path's respawn machinery) and resumes dispatch.

The respawn is bounded so a persistently-broken child cannot saturate
the host. Every bound is operator-overridable via
`WorkflowSupervisorBindings`; the defaults are:

- **Exponential backoff.** Each respawn waits before spawning, starting
  at `respawnBackoffInitialMs` (1s) and doubling to a
  `respawnBackoffMaxMs` (30s) cap.
- **Crash-loop guard.** If the child exits unexpectedly
  `crashLoopMaxCount` (3) times within `crashLoopWindowMs` (60s), the
  supervisor stops respawning and latches the deployment to a terminal
  `crash-looping` state.
- **Stable-run reset.** Once a crash-respawned child stays up for
  `crashLoopStableResetMs` (60s), the crash counter and the backoff
  reset, so a flap followed by stability does not permanently latch.
  A stop for standby is no crash: the wait goes on while the child is
  stopped, and starts over for a child woken before it ends.

`crash-looping` is an in-memory, per-process phase — no external reader
observes it. The durable, externally-queryable signal is the run's
status: on latch the supervisor (the sole writer of the workflow-run
repo) commits a `RunFailed` for the deployment's stable run, flipping
its `workflow_run.status` to `failed` through the same pack path every
other terminal run uses. External automation that watches run status
sees the crash-loop as a failed run. The commit lands before the latch's
teardown resolves and before the host hears of the self-termination, so a
host that reads the stopped deployment's history finds it.

### Failed dispatch

When the supervisor rejects malformed mail, it records `malformed_mail`
on the consumed entry so the Hub can distinguish rejection from delivery.
A parked run keeps waiting for the next valid message.

If the supervisor cannot prepare or deliver the run's grants or
credentials, it records `workflow_dispatch_failed` on the consumed entry.
The supervisor log holds the detailed cause.

A dispatch can fail after it moved its mail from `inbox/` to
`processing/`. The dispatch loop then settles that mail itself, with the
child still running:

- Mail no run took goes back to `inbox/` under its original key, so it is
  dispatched again ahead of newer mail. That covers a failure before the
  mail reached the child, such as a failed write of its parts, and mail
  the child declined for a run that is still live. After a decline the
  supervisor also asks the child what its runs are parked on, since the
  declined delivery used up the input channel the dispatch knew.
- Each failure counts against the mail, and the next try waits first:
  1 s, then four times longer each time
  (`dispatchRetryBackoffMs`). The fifth failure rejects the mail with
  `workflow_dispatch_failed`, which the Hub shows on its dispatch. A wait
  that ran out because the run stayed busy or parked puts the mail back
  too, without counting and without a wait.
- A dispatch that fails with no mail to put back, such as a dequeue whose
  write failed, is tried again after a wait of its own: 1 s, doubling up
  to 30 s. New mail ends the wait early. Dequeues that keep failing for
  two minutes, such as on an inbox entry that cannot be read, stop the
  deployment: the supervisor commits a `RunFailed` with the reason and
  reports the self-termination, as the crash-loop latch does.
- Mail the child was handed and has not answered for stays in
  `processing/`: the child can still commit it. Its `input.taken` answer
  settles it, even after the dispatch gave up: committed mail is consumed
  once the run next parks or ends, and declined mail goes back to the
  inbox. Newer mail is dispatched meanwhile.
- A write that fails to put mail back or reject it is tried again after a
  wait, up to 30 s apart, and the dispatch takes no other mail until it
  lands.

A respawn's replay still puts back whatever is left, and a standby
attempt is refused while any such mail is not yet back in the inbox or
with its run.

### Standby

`enterStandby()` stops the child once every run only waits on input
from outside, and keeps the deployment: its mail subscription,
address registration, and history stay as they are.

1. Once nothing the supervisor drives is in flight, it asks the child,
   with `quiet.request`, to report when it is quiet. Dispatch and signals
   go on meanwhile, so a busy deployment enters standby at its next quiet
   moment. An input the child took counts as in flight until the child
   answers it: `input.taken` answers each `trigger.fire` and
   `signal.deliver` the supervisor sends, saying whether the child
   committed the input. A dispatch waiting for its run to park or end
   does not: its mail stays in `processing/` with the run, as it does
   across any respawn (see Respawn policy).
2. The child is quiet when no run loop or step works: every step waits
   on a signal, a timer, or a nested run, and no input it committed is
   still on its way to the run that waits for it. A map counts as
   working until it ends, since resume cannot continue one in flight,
   and so does a step with a timeout, whose deadline lives only in the
   child (a gate's timeout is a timer in the log, and does not count),
   and a step waiting to retry, whose wait resume does not
   continue. It makes every buffered event durable before it answers,
   and reports the earliest timer its scheduler has queued.
3. The supervisor then holds dispatch and signals back and asks once
   more. If the child is still quiet, the supervisor holds the child's
   further writes and records the correlations the child is parked on.
   The child checks the deployment run's durable state. If it waits on
   a signal, approval or timer and no step waits on mail, it reports
   `deferMail`. Mail in the inbox or held for the next input can then
   wait for another wake. A first trigger or any open mail input still
   needs a child: the standby attempt lets the dispatch hand that mail
   to the child and waits until the child takes it. Unanswered
   deliveries, unsettled dispatch failures and failed replays still
   prevent standby. Otherwise the supervisor sends `shutdown`, and
   kills the child if it does not exit. A write after
   the quiet answer means the child is working again: before the stop
   the standby attempt goes back to waiting for quiet, and after it the
   child is woken for that work.

Once the child is stopped, and before anything can wake it, the supervisor
calls the host's `recordStandby` with what a restart needs: the correlations
the child was parked on, its earliest timer, the tip of the run's history
ref, read before the child reported its parks, and the definition the first
child verified. A failure there runs the child again and refuses the standby
attempt.

`enterStandby()` resolves with the earliest timer the child had queued, if
any. It rejects with `StandbyRefusedError` when the run ends, mail a
failed dispatch or replay left still needs the child, the run's history or
the inbox cannot be read,
the child does not report what it is
parked on, the standby cannot be recorded, or the child reports that its
quiet check failed. Its subclass `StandbyAbandonedError` is used when
`wake()`, `abandonStandby()`, a cancellation, a shutdown or, for a conditional
attempt, an explicit `enterStandby()` calls it off,
and `StandbyDeferredError` is used while the child is
starting or restarting, so the host can ask again once it runs.
`abandonStandby()` does nothing to a finished standby attempt, and runs the
child again when it comes after the stop began; `wake()` and a cancellation
that abandon one run the child themselves.

`enterStandby({ minQuietMs })` makes the attempt conditional: instead of
waiting for work in progress to finish, it refuses immediately with
`StandbyNotIdleError` (carrying `quietForMs`, 0 while working, while mail
needs the child, or while a timer is due) unless the child is already in
standby or has been quiet for at least `minQuietMs` with no timer due within it. A child
stopped for a timer due sooner would wake before it stayed stopped as long as
its runs had to wait. Its first check looks at the supervisor's own activity
and held mail, asks the child with a memory-only quiet probe (`probe: true`),
and checks the inbox unless a live run has no known input. It holds
nothing back. The final check holds input back and confirms whether mail
can wait before stopping the child. An explicit `enterStandby()` calls off a
conditional attempt before the stop begins and defers with
`StandbyDeferredError` so the host can ask again once it settles, and shares a
stop that has already begun.

`checkIdle(minQuietMs)` runs only that first check and starts no attempt, so
it stops and holds back nothing. It resolves when a conditional attempt would
go on to its final check, or when the child is in standby already, and rejects
as the attempt would have. While a standby attempt runs it defers, and an
attempt that starts calls a pending check off.

A supervisor in standby respawns its child through the recycle path for mail,
a signal (delivered to the new child), a cancellation (committed first),
its earliest pending timer, or `wake()`, and then calls `onWake`, with
`requested` set when `wake()` started it. That respawn waits for a cancellation being committed, since the new child
applies it from its log. With `deferMail`, mail arriving during or after the
stop waits for the next wake. Replay returns undelivered mail from
`processing/` to the queue in its original order. A redelivery of mail a
run already took does not wake it. A hub
re-establishment while in standby, or while the child stops for it,
re-registers the correlations the child reported, without asking it.

`restoreInStandby(opts, standby)` restores a deployment its host recorded in
standby. With no child to report the definition, the recorded one lays the
steps out, once it hashes to the approved one as a child's report must. If
the history tip changed and the record has `deferMail`, the supervisor
compares both committed trees. The recorded waits remain valid when the
trees are identical or differ only under `mailbox/`. The supervisor takes
the deployment's mail, re-sends the correlations on reconnect and arms the
recorded timer, waking at once for one already due, all without a child. The
boot replay of `processing/` runs as on a spawn. After a successful replay,
the supervisor checks for queued mail only when mail can wake the child.
A failed replay wakes an unpaused child. Mail a live run took stays with
the run. The first wake starts the child through the recycle path after the
boot replay. Other history changes, such as a cancellation, start the child
as on `spawn`. The same applies if the tip cannot be read or the recorded
definition is no longer approved. The result says why so the host can
report the wake.

### Host wiring

A host that wants to instantiate a supervisor constructs the
bindings against its own infrastructure. The in-tree sidecar's
supervisor and deploy router live in this package
(`src/deploy/workflow-host-wiring.ts`), and a host can build them
through `createSidecarWorkflowRuntime`. The host entry passes the Bun
spawners that `@intx/workflow-host/bun` builds over its child binaries, and
from `@intx/workflow-host/deploy/node` the deployment closure store over its
data dir, the child-state remover and the dispatch diagnostics.
`@intx/workflow-host/deploy` itself loads no Node module, so another host
passes its own. Such a host creates its data dir in the runtime it passes,
and makes it durable, before the router restores: the boot inventory reads
a missing data dir as a misconfiguration and fails, rather than as a first
boot, and the run records sync only what they create under it. The
child binary calls `createNodeSidecarSubstrateFactory` from the `/child`
entry.

## Child Entry

`runWorkflowChild` is the workflow-process child's runtime body.
Each host ships a thin entry script that wires its substrate
factory into the process boundary via
`runWorkflowChildFromProcessEnv`, which parses the env, opens the
Node default channels and closure, and calls `bootWorkflowChild`;
tests call `runWorkflowChild` directly with mock streams and an
in-memory substrate.

### Signature

```ts
runWorkflowChild(opts: {
  env: SpawnTimeEnv;             // parsed via parseSpawnTimeEnv
  definition: WorkflowDefinition; // evaluated from closure, verified
  closure: WorkflowClosure;      // the workflow's code closure
  controlReader: NdjsonReader;   // supervisor -> child
  controlWriter: NdjsonWriter;   // child -> supervisor
  eventWriter: FrameWriter;      // child -> supervisor (InferenceEvents)
  bindings: RunWorkflowChildBindings;
}): Promise<RunWorkflowChildResult>
```

Every I/O stream and every substrate handle is injected. Nothing
inside the function reads `process.env` or reaches into a singleton
— the binary owns the only crossing of that boundary. Injected I/O
is the testability contract: an integration test instantiates the
child against in-memory NDJSON streams, a memory-backed substrate,
and a stub `StepInvoker`/`SpawnChildWorkflow` without ever
forking a process.

### Lifecycle

1. (`bootWorkflowChild`) Open the closure through the host's opener,
   evaluate and verify it once, and report the result in a
   `definition` frame: the inert projection it verified, or why it
   could not load it.
2. Open the control channel and event channel via the IPC primitives.
3. Construct a `WorkflowRuntimeEnv` from the production adapters
   (`createWorkflowRunRepoStore`, `createWorkflowRunBlobSubstrate`)
   and substrate-shaped seams (`createWorkflowHostSignalChannel`,
   plus the host-process scheduler singleton carried on
   `bindings.scheduler`).
4. Read the first control frame, which must be `authority.set`, and
   apply its grants snapshot and credential material.
5. Enumerate `runs/<runId>/` at startup to distinguish the deployment's
   top-level run from the bodies it spawned. Resume the top-level run if
   it is still live.
6. Emit `ready` and then `resumed.runs` on the control channel.
   Every other upstream control frame waits until both are out.
7. Loop on `trigger.fire`, `authority.set`, `grants-updated`,
   `credentials-updated`, `drain`, `shutdown`, `signal.deliver`,
   `quiet.request` and `parked-correlations.request` frames. For standby
   and reconnect, read the known top-level run's committed log. Its steps
   expose the input and approval waits. Follow a relayed approval into a
   live body only to recover its snapshot.

### Authorize Closure

The child's `WorkflowAuthorizeFn` closure is backed by a
`CredentialsSnapshotRef`. The first `authority.set` frame sets it,
and a `grants-updated` control frame swaps the snapshot in place, so subsequent steps see fresh grants
without reconstructing the env. The closure looks up the
originating step's grants by `stepId` and delegates to a
host-supplied `GrantEvaluator`.

A spawned child run applies its cap to its parent's current grants,
which it inherits with the credential material (`ChildInheritance`):
the top-level run's live snapshot for a child of the top-level run,
and the parent rung's capped grants for a deeper child. The child
holds what a new spawn of the same body would hold, so a grant the
top-level run loses, regains, or changes reaches a live child on its
next tool call or step, once the top-level run's grants update
arrives (ahead of a signal delivery or a trigger, or in
`authority.set` on a restart).
A decision on a call that matched a wildcard `tool:*` `ask` changes
nothing, because the hub changes only an exact `tool:<name>` grant.
Two grant sends for one run can arrive out of order, and then the run
holds the older grants until the next send. The child's grants file is
not rewritten.

## Hosting the workflow-process child

`@intx/workflow-host` ships the runtime body
(`runWorkflowChild`) and the process-boundary helper
(`runWorkflowChildFromProcessEnv`) as a library. The package
itself does NOT ship a `bin` entry; each host owns the binary the
supervisor's `subprocessSpawner` invokes.

The contract is intentionally narrow:

1. **The host owns the binary (for process hosts).** It is typically five
   lines: a `bun` shebang, an `import` of `runWorkflowChildFromProcessEnv`,
   an `import` of the host's substrate factory, and an `await` of the
   helper. The host's spawner closes over the binary path statically (e.g.
   `import.meta.resolve("@intx/<host>/bin/workflow-child")`) so the path is
   fixed at wiring-module load time, not via runtime env.
2. **The host owns the substrate factory.** A `SubstrateFactory`
   is a callback that receives the typed `SubstrateFactoryEnv`
   struct -- the parsed `SpawnTimeEnv` (IPC trust anchors +
   deployment ids), the verified `definition`, the code `closure` it
   was evaluated from, plus a narrowed `substrateConfig` record carrying
   only the keys the host listed in
   `RunWorkflowChildFromProcessEnvOpts.substrateConfigKeys`. The
   factory returns `RunWorkflowChildBindings`: substrate `RepoStore`,
   principal, per-deployment repo ids, scheduler, step invoker, action
   credentials factory, child spawner, grant evaluator. The action
   credentials binding turns the run's credential wiring into the
   factory that builds the credentials each action handler's `perform`
   scopes resolve through. The factory consumes the typed struct, never
   `NodeJS.ProcessEnv` directly. Each spawner declares
   `hasUpstreamSignalResolver` on the runtime env it builds: `true`
   for a run an answer can reach -- the deployment's own addressable
   run, a suspendable body whose container relays a decision back
   down, and a `childWorkflow` child whose parent relays each park
   onto that run. The child stays unaddressable. The field is
   required, so an omission is a compile error. A `childWorkflow`
   spawner forces `true` rather than inheriting a parent `false`,
   which would refuse a gate the relay can answer. A run that sets
   the flag `false` still refuses an untimed park before any
   suspension is written. The in-tree seams declare `true`:
   `buildRuntimeEnv` for the deployment's own run, and in the
   sidecar's substrate factory both `createSidecarRunChild` and
   `createSidecarSpawnSuspendableChild`.
3. **The helper fails loudly.** A missing or malformed spawn-time
   env throws via `parseSpawnTimeEnv`; a substrate-config key the
   host listed but the supervisor did not populate throws before the
   factory runs; factory rejection and runtime-body rejection
   propagate unchanged. The helper does not catch or coerce; the
   host's binary decides the exit semantics (the convention is
   `process.exit(1)` with a stderr message on rejection).

Use the `/child` entry to keep supervisor orchestration and parent wire
validators out of the child. Its control receiver validates each message with
an ArkType schema cached on first receipt of that message kind.

Example host binary (`apps/<host>/bin/workflow-child`):

```ts
#!/usr/bin/env bun
import {
  SIDECAR_SUBSTRATE_CONFIG_KEYS,
  createNodeSidecarSubstrateFactory,
  runWorkflowChildFromProcessEnv,
} from "@intx/workflow-host/child";

await runWorkflowChildFromProcessEnv(createNodeSidecarSubstrateFactory(), {
  substrateConfigKeys: SIDECAR_SUBSTRATE_CONFIG_KEYS,
}).catch((cause) => {
  process.stderr.write(
    `workflow-child: ${cause instanceof Error ? cause.message : String(cause)}\n`,
  );
  process.exit(1);
});
```

The reference in-tree binary passes `SIDECAR_SUBSTRATE_CONFIG_KEYS` and
`createNodeSidecarSubstrateFactory()` from the `/child` entry. That closes
`createSidecarSubstrateFactory` over the Node storage runtime and the Node
workspace hooks, which both take host paths. The factory imports the grant
cap from `@intx/workflow-deploy/child-grants`. The child
binary path is resolved and bound in
`apps/sidecar/src/workflow-child-spawner.ts`. An alternative process host
follows the same pattern: build a substrate factory against its own
infrastructure, such as `createSidecarSubstrateFactory({ runtime,
hostWorkspaces })` over its own storage runtime, ship a short entry script,
and close its `SubprocessSpawner` over that script.
`@intx/workflow-host/spawn` holds what that spawner needs: the
`SubprocessSpawner` and `SubprocessHandle` types, `EVENT_CHANNEL_FD`, and
`ndjsonReaderFromStream` and `frameReaderFromStream`, which turn the child's
stdout and event-channel pipe, as web streams, into the handle's readers. The
host keeps only its process-specific code: how it launches and signals the
child and how it writes to the child's stdin. A host on Bun needs none of
that: `createBunSubprocessSpawner(binaryPath)` and
`createBunProbeChildSpawner(binaryPath)` from `@intx/workflow-host/bun`
launch its binaries, and the child gets exactly the env it is given.

A host that does not run the child as a Node process boots it from
`@intx/workflow-host/child/core` instead. It parses the spawn env with
`parseSpawnTimeEnv` and `readSubstrateConfig`, then calls
`bootWorkflowChild` with its own control and event channels, a closure
opener that reads the `CLOSURE_REF` its materializer minted, and the
child id its spawner reported. It boots one child per JavaScript realm:
the workflow runtime counts the work in flight in module state, so two
children in one realm would hold each other's quiet checks. `bootWorkflowChild`
refuses to start while a prior child or any of its runs or deliveries remain
unsettled. When a child stops, parked runs detach cleanly and active step/action
invocations receive a host-stop abort without writing terminal or failure
events to the workflow log (any unfinished invocation settles under
crash-mid-invocation on resume), so a host can await `whenRealmSettled()` and
reuse or drop the realm once teardown, the storage cleanup of settled child
runs included, settles.
`tests/workflow/node-free-graph.test.ts`
keeps that entry, `/probe/child/core`, `/probe` and `/deploy` free of Node
modules and globals outside a short reviewed list.

### Scheduler adapter

The host-singleton `SchedulerHandle` returned by
`createWorkflowHostScheduler` does not match the runtime's
`Scheduler.scheduleIn` shape directly. `adaptHostScheduler(handle)`
returns the runtime-shaped `Scheduler` the substrate factory hands
to `RunWorkflowChildBindings.scheduler`. The adapter is a thin
wrap: the host scheduler's live `TimerSet` ingest already queues
the timer at commit time; `scheduleIn` returns a dispose that
forwards to `handle.cancelQueued(runId, timerId)` so a runtime
body that settles on a sibling event before the deadline cancels
the queued entry cleanly.
