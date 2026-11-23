# @intx/workflow

Workflow definition surface, state machine, and abstract runtime
for multi-step agent workflows.

This package is host-agnostic. It exposes the data types that
describe a workflow, the state machine that interprets a run's
event log, and the abstract `WorkflowRuntimeEnv` the runtime body
takes its dependencies from. It does not know how a run is
persisted, scheduled, or spawned — those are the host's job.

Multi-entry exports:

- `@intx/workflow/projection` — inspect declared plugins, project a live
  definition to inert data, hash that projection, and derive an `inlineBodyRef`
  without loading the workflow execution runtime.
- `@intx/workflow/definition` — `WorkflowDefinition`, `defineWorkflow`,
  `hashDefinition`, the `stepId` shape rule. The on-disk form a
  workflow lives in. It also carries the canonical step walk
  (`walkStepTree`, `walkWorkflowSteps`, `executableStepIds`); see
  "Walking a definition's steps" below.
- `@intx/workflow/state-machine` — the event union, the transition
  function, the `RunState` projection. Pure functions over the
  workflow-run log.
- `@intx/workflow/runtime` — `runtimeRun` (the body that drives a run
  forward) plus the `WorkflowRuntimeEnv` interface every concrete
  host implements. The body switches on env keys; it never branches
  on the host process it runs in.
- `@intx/workflow/runlocal` — an in-memory adapter for tests. The
  scheduler, RepoStore, blob substrate, and spawn-child callback all
  exist purely in process memory so tests can drive the runtime
  without a substrate. Its `actionCredentials` option gives action
  handlers mediated credentials; `createActionCredentialsFactory` from
  `@intx/harness` builds one.

For a production host (workflow-run repo backing, scheduler that
honors wall-clock fire times, signal channel that observes commits,
DI seams for mail bus / signing key / subprocess spawner), see
`@intx/workflow-host`. For the deploy-time capability walk, the
operator-approval gate that consumes it, and the address derivation
and per-step inference-source pinning a deploy needs, see
`@intx/workflow-deploy`.

## Tools are available wherever inference runs

Every agent step can call tools, no matter which primitive encloses
it. A step at the top level, a step inside a `loop` body, a step
inside an inline `onTrigger` section body, and a step inside a
`childWorkflow` child all get the same tool-bearing execution
environment. There is no nesting depth and no primitive at which an
agent silently runs at reduced capability.

This is an invariant of the system, not a property of the primitives
that happen to exist today. A new body-bearing primitive inherits it:
if the primitive runs inference, its steps get tools.

The `childWorkflow` boundary is where that word carries weight. A
step in a child gets the same tools, and a tool declared
`approval: "ask"` reaches the provider exactly as it does at the top
level. What the child cannot do is hold the resulting approval:
nothing upstream can answer a park inside it, so the runtime refuses
the park and fails the step, naming the gate. The capability is not
quietly withdrawn -- the step that depends on it stops, and the
operator's approval decision is the reason a run failed rather than
a decision that had no effect. Keep such a step in the deployment's
own run, in a `loop` body, or in an `onTrigger` section body, where
a decision can be relayed down.

A toolless execution path is not an acceptable shortcut, and the
reason is that it is silent. The deploy-time capability walk descends
into every inline body, so an agent's `tool:<name>` reaches the
frozen surface and the operator is required to approve it before the
deploy is accepted. A runtime that then builds that agent without its
tools does not fail: the provider receives an empty tool list, the
step completes, and nothing is logged at any level. The operator made
a security decision that had no effect, and the only evidence is the
work the agent did not do. Two layers answering the same question
differently is the defect, whichever layer is more permissive.

The corollary for the authorization layer: a tool reaching the
provider is not authority to invoke it. The run's grants still gate
every call, and a spawned body's grants are capped to what the body's
own definition declares. Tools being present is what makes that gate
meaningful — a gate over an empty toolset decides nothing.

## Walking a definition's steps

`stepOrder` lists the steps of ONE definition record. A workflow's
executable surface is larger: a `loop` carries an inline body, and an
inline `onTrigger` section or `childWorkflow` carries a full nested
definition. A consumer that answers "which steps run here" off
`stepOrder` alone under-counts every nested body.

`walkStepTree` is the one traversal every such consumer goes through. It
visits steps in pre-order (a step before the bodies it carries, and a
body's steps before the next sibling), throws on a `stepOrder` entry with
no matching step, and takes the descent as an explicit argument rather
than an implicit house rule. Two named descents cover the cases in use:

- `EXECUTABLE_STEP_DESCENT` — loop bodies, inline onTrigger bodies, and
  inline childWorkflow bodies. This is the setting that yields every step
  id the deployment can execute. `executableStepIds(definition)` is the
  deduplicated id list under it, and the deploy-time capability walk
  descends with it so an operator approves everything a step can run.
- `LOOP_BODY_DESCENT` — loop bodies only. This is the setting that stays
  inside one flat step-id namespace: a loop body resolves against the
  enclosing definition's map, while an inline section or child body is
  lifted to its own definition keyed under its own ref. The deploy's
  per-step inference-source pin descends with it.

`walkWorkflowSteps` and `walkNestedWorkflowSteps` are the live
`WorkflowDefinition` entry points; they read each primitive's nested
bodies through `nestedWorkflowBodies`, whose switch is exhaustive so a
newly-added primitive kind fails at compile time rather than silently
reading as a leaf. `walkStepTree` itself is generic over the step and
tree types, so the inert wire projection — whose step values are
`unknown` and are validated as the caller descends — rides the same
traversal.

## A selector names something that must exist

A selector that names a path or a field fails the run rather than
resolving to a hole. A `from` path throws on a missing key, an
out-of-range index, and an in-range index a sparse array leaves
unfilled; the one hole it admits is an own key whose value is
`undefined`. The `step`, `action`, and `loop` runners canonicalize
an input that is wholly `undefined` to `null`, and that check does
not descend, so a hole nested inside a resolved object survives it.
The `childWorkflow` runner does not canonicalize at all: it tests
whether the input selector is present, not what the selector
resolved to, so a hole there spawns the child with an `undefined`
input while the parent's `StepStarted` value loses the key in
serialization. An agent step's two sinks agree because both see the
JSON form, where the key is absent; a handler that receives the input
object by reference sees the key present. A `project` throws when the
source object does not carry a listed field as an own property, and
when the own value of a listed field is `undefined`. Neither shape
reads an inherited member, so a path segment or a field named `toString`,
`constructor`, or `hasOwnProperty` throws even though the member is
reachable on every JSON-derived object. An own key of that name is a
normal key and resolves normally; `merge` and `project` both build
their result by defining keys, so an own `__proto__` key lands as data
and never changes the result's prototype.

The vocabulary therefore has no optional field. `fields: ["x"]` is a
claim that the source carries a value for `x`, and the run fails at the
selector that made the claim rather than at some later step that
received `undefined`. A field that is genuinely sometimes absent is
modeled by the producing step, which emits the key with an explicit
`null`.

`merge` inherits this. Later operands override earlier ones for
overlapping keys, so an operand carrying a hole erases a real value an
earlier operand supplied. A `project` operand cannot carry one, because
it throws on an absent field and on a field whose own value is
`undefined`. A `from` operand carries whatever the producing step
emitted, so it is the shape that can.

## Consuming a real agent step's structured output

Structural selectors (`map.over`, `input.from`, `project`, `merge`) do
pure path navigation. They cannot destructure or parse a value; they
only walk keys and indices that are already present as JS structure.

The production step-invoker (`createWorkflowStepInvoker` in
`@intx/workflow-host`) surfaces every real agent step's output as a
`{ reply, turn }` envelope: `reply` is the agent's final text and `turn`
is the final assistant `ConversationTurn`. An agent's structured output
therefore lands as the reply _string_ (a real agent that "returns
`{ tasks }`" surfaces `{ reply: "{\"tasks\":[…]}", turn }`), and the
terminal-tool call arguments do **not** survive on `turn` — the final
turn is the follow-up text turn, whose content is a single text block,
not the earlier `tool_use` block. So the only structured surface the
envelope exposes is the reply text.

Consequently a bare `map.over` / `input.from` selector cannot fan out
over — or read a field from — a real agent step's output. To feed a real
agent's structured output into a downstream `map.over` or `input.from`,
bridge it through a parse `action`: a host handler (wired via
`env.invokeAction`) reads `steps.<agent>.output.reply`, parses it, and
returns a plain object the downstream selectors can navigate (e.g.
`steps.parsePlan.output.tasks`). A loop's pure `while`/`carry` LoopFns
are the other host-JS seam that can read the envelope directly, since
they receive the resolved child output as data. `tests/workflow-deploy/
per-level-pipeline-real-agents.test.ts` is a worked example of the
parse-`action` bridge. This is documented guidance, not a defect: the
selector DSL is intentionally a pure, statically-inspectable path
vocabulary (so the deploy-time capability walk can compute grants
without executing user code), and parsing an opaque agent reply is host
work that belongs at an `action`/LoopFn seam.

## A step replies by mail only when it sets `replyByMail`

A `step`'s final text is its output. The step sends that text as mail on
the inbound thread only when it sets `replyByMail: true` and the turn
answers mail. A turn answers mail when its input is a Mail, or when it is
the approval resume of a turn whose input was a Mail. The option is absent
by default, and `runStep` resolves an absent option to `false` on
`StepInvokeRequest.replyByMail`. Every agent step can send the reply.
Two steps that set the option and answer the same Mail both reply, so a
deployment that must answer each Mail once sets the option on one step
only. A reply goes out at most once: a crash after the send and before
the step commits its turn fails the step without running it again.

The live-to-inert projector carries the option only when the author set
it, so a definition that does not set it keeps its definition hash.

## A step runs one turn per invocation

An agent step runs one inference turn each time it runs, and the workflow
decides when its place runs again: a retry, an approval resume, a `loop`
iteration, or an `onTrigger` event. The body steps of a `childWorkflow` step
run again each time that step runs again. The step does not park between
turns. Its drain default is `cancel`, and an explicit `drainBehavior` wins.
A one-step mail deployment answers one mail, and then its run is terminal.
An interactive mail agent is `onTrigger({ on: mail, body })` with an agent
step in the body that sets `replyByMail: true`. Each mail is a new body run,
and the body step continues the conversation at its place with a new
workspace.

`step()` rejects a `triggers` key. For `triggers: 1`, the default, the
error says to remove the key and redeploy. For any other value, the error
names onTrigger on mail. A deployed bundle carries its own copy of this
package, so a bundle built with an earlier version can still give a step
the key. The live-to-inert projector refuses such a step with the same
advice, and the Hub probe and the workflow child both run it. A new deploy
of such a definition fails at the probe. An existing deployment whose
definition set `triggers` fails when its workflow child starts. The
projector does not drop the key, because the approved definition hash
includes it. Remove `triggers: 1` and redeploy. Rewrite a deployment with
any other value and redeploy it. Its conversation can move with the
step-state export and import, from `reply` to `section.reply`.

`runStep` refuses to resume a step that a run log shows parked on an input
channel, and the error says to redeploy. A deployed run never reaches this
check, because the projector refuses its definition first. The check
protects runs in memory, such as `runLocal`, that start from such a log.

## Crash and suspension behavior of a `loop` body

Two facts govern what a `loop` body can and cannot survive.

First, crashes. An `action` runs at most once in an iteration, under the
premise and exceptions that the `ActionPrimitive` doc comment states. A
mid-invocation crash fails that iteration, and resume does not call the
crashed handler again -- and this is true everywhere, not just in a loop: a
top-level action or agent step that crashes mid-invocation also fails that
step (it is not re-invoked on resume). The loop's response depends on
`onIterationFailure`. Absent, or `"end"`, the failed iteration fails the run,
the same as any other step. `"tolerate"` records a genuine iteration failure
and continues with the same input, without calling `while` or `carry`. The
next iteration runs the body again, so its action can perform the same effect
again. A cancelled iteration, or a failure that is an abort teardown, fails the
loop either way. If every attempt is tolerated, the loop exhausts and publishes
`final: null`.

Second, suspension. The body-ban forbids a loop body from containing a `sleep`
or an `onTrigger`. It does NOT forbid an `awaitSignal`, a `childWorkflow`, or a
nested `loop`. A loop iteration runs through the suspendable-child seam, so its
body can park on an `awaitSignal` and resume: the park relays up through the
container's signal path and delivery resumes the iteration, the same way an
onTrigger section body parks. A parked iteration also survives a crash -- a
restart re-drives the loop, re-establishes the container's signal relay, and
resumes the iteration on the next delivery -- so an `awaitSignal` loop body is a
durable human-in-the-loop pause, not just an in-process one. A restart relays
the parks of a body with several at once that the container had not reached
yet, one at a time, the same way as for a `childWorkflow`; an approval among
them takes its snapshot from the parked step's stored state.

A loop body may also spawn a `childWorkflow` grandchild: the child is lifted to
a ref and runs as its own child run, depth-counted against the tree-wide spawn
ceiling exactly like any other child.

A `childWorkflow` child carries no address of its own. The spawning step
drives the child across its parks and relays each one onto the parent: an
approval, carrying the body's snapshot, and an author `awaitSignal`. A gate
inside a loop in the child climbs the same way, one layer at a time, until
it reaches the deployment's addressable run. The hub approval is registered
on that run.
The spawn step awaits one signal at a time. A second park that is already
live in the child stays queued until the decision for the first is relayed
down. A queued park whose gate has already moved on is not given a signal
that arrived while it waited.

A parked child survives a process restart. Resume reattaches the same
child run from its log and reestablishes the relay on the spawn step. A
park still queued at the restart is relayed then too; for an approval, the
snapshot comes from the parked step's stored state, through the env's
`loadParkedApproval`, and a resume without one fails the spawn step. The
child stays unaddressable; the parent is the resume root.

On drain, the relay sits on the spawn step. That step defaults to
`"wait"`, so the drain signal does not abort it, whether the child is
parked or still mid-step. An explicit `"cancel"` still aborts the child
through `localAbort`. The child's own `drainBehavior` is not what drain
consults.

An untimed park is still refused in a run whose env says nothing upstream
can answer it. That run writes no suspension. A child may already have
recorded its own await, because a `childWorkflow` spawner forces the
child's flag true; the parent's refusal then tears the child down. A gate
carrying a `timeout` is unaffected, because its own timer resolves it
without anything upstream.

Where the spawn step sits at a workflow root, an `onFailure` handler on it
routes a child that ended `failed` and does not route one that ended
`cancelled`. A spawn step in a `loop` body cannot carry `onFailure` at all --
routing is honored only at a workflow root, and a loop body is not one.

To hold a human gate inside a child, write the `awaitSignal` in the child.
The deployment run is what an operator addresses. A signal posted there is
relayed down. The child run id is not an address.

Of those homes the `onTrigger` section body carries the same relay. Its run id
is `<parentRunId>__<sectionId>__<eventIndex>` (`sectionBodyRunId`), so two runs
do not share a body log. A body already recorded as `<sectionId>__<eventIndex>`
stays on that id. A `workflow_run` row already written under the old id still
collides at the hub until that row is gone.

A loop body may contain a nested `loop`. An inner loop resolves its body ref
from the same top-level bodies map (a loop iteration inherits its parent's env),
its body-child run ids carry the container run id so iterations stay unique
across nesting, and its own signal park relays up through the outer container
exactly as a leaf gate relays up through its container -- one layer at a time
until it reaches the run whose channel has a real upstream. On crash the resume
composes per level: whichever levels durably parked re-establish their relay,
and a level whose container relay had not yet flushed re-drives it fresh from the
body's own parked gate when its `runLoop` re-runs during re-adoption. Nesting
depth is bounded at definition time (a small static limit), since deep nesting
is authored, not dynamic. One topology is unsupported and fails loud on resume:
two sibling loops in the same body both parked on author signals at once (the
container relays one name at a time).

`sleep` stays banned: a parked sleep leaves the step `awaiting-timer`, and every
container park -- including a nested loop's -- relays a signal park, not a timer
park, so a loop body still has no timer-park resume path (separate work,
INTR-485). `onTrigger` stays banned too -- a run carries a single subscription
layer.

Practical guidance: use a loop to repeat a self-contained unit -- which may park
on an `awaitSignal`, spawn a `childWorkflow`, or run a nested `loop` -- until a
pure `while`/`carry` says stop. An untimed `awaitSignal` inside a `childWorkflow`
the body spawns waits, and climbs through the spawn step, the same way a gate in
the loop body itself does. Model a `sleep` delay at a top-level step or an
onTrigger section, not in a loop body. Keep a loop body's action idempotent
where practical, since a mid-invocation crash is not re-run: the iteration
fails, and the loop fails the run unless `onIterationFailure` is `"tolerate"`.

These primitives are composed end to end by the interchange-demo dispatch
orchestrator -- an outer per-level `loop` wrapping a Phase-5 verification `loop`
whose per-task fix `loop` nests a retry `loop` and parks on an `awaitSignal`
operator escalation, with a shared-ledger re-drive that runs each effect
once and the demo's resume cases handled through engine resume. It is
authored on the engine, and its behavior asserted, in
`tests/workflow/dispatch-orchestrator.test.ts` (a stubbed-invoker
routing/resume test) and
`tests/workflow-deploy/dispatch-orchestrator-real-agents.test.ts` (the same
composition driven by real agents through the production step-invoker).
