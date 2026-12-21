# Workflow Authoring

## What this document is, and what it is not

This is a **skeleton, not a guide**. It is an enumeration of the facts an
author must know to write a workflow against `@intx/workflow` and deploy it
through `@intx/workflow-host`. Each entry states the fact and names the
symbol or module that is its home in the source tree today. None of the
entries is written up properly yet. That work is still to do.

The list came from one method, and the method is the reason the list is
worth a file of its own. Someone authored a complete workflow against this
API cold, with no guide, and recorded every fact they had to read source or
test files to learn. The result is `examples/workflow-quickstart`. At the
time that author wrote them down, none of the twenty-four entries the list
then held was stated in `README.md`, `CONVENTIONS.md`, `DEV.md`, `docs/`, or
any package README. That is a fact about the day the list was made, not a standing claim
about the tree.

Two properties make the form below correct, and a rewrite must keep both:

- **Each entry names where the fact lives in the source tree.** An author who
  needs the full truth can go read that symbol. A guide that only paraphrased
  the behaviour would send nobody anywhere. Where a fact has both a prose home
  and an implementation, the entry names the prose home first, because that is
  what a reader should read.
- **The pointer doubles as a staleness check.** When a named symbol moves or
  disappears, the entry is wrong, and it is visibly wrong. A paraphrase rots
  silently.

**Entries describe current behaviour, not intended behaviour.** Some of the
behaviour below is surprising, and some of it may be changed rather than
documented. An entry that a later change invalidates must be corrected here
in the same change.

**Entries graduate, and the list must show it.** A fact whose home becomes a
doc comment on the symbol that owns the behaviour has found its proper home,
and the entry's job narrows to a pointer. That is the intended direction of
travel for every entry here, so more of them will move this way. Repoint such
an entry at its new home rather than leave it claiming the fact is written
down nowhere.

`examples/workflow-quickstart` is a working consumer that exercises a number
of these facts, and its README explains the ones that shaped its design. It
is the best companion to this list. The pointers below still name the source
symbol that defines each behaviour, because that symbol is the authority.

---

## Packaging

**1.** The `interchange.workflow` module must export EXACTLY ONE value that
validates as a `WorkflowDefinition`. Zero is an error and so is two. A loop
body, a `childWorkflow` body and an `onTrigger` body are each a full
`defineWorkflow` result, so any of them defined in the same module must stay
a module-private `const`. An export makes the entry ambiguous and the
deployment is refused.

Where it lives today: `selectWorkflowDefinition`,
`packages/workflow-host/src/workflow-definition-loader.ts`

**2.** `interchange.loops` and `interchange.actions` resolve a loop's
`while`/`carry` and an action's `handler` BY EXPORT NAME against the named
module's namespace object. The ref is a plain string with no compile-time
link to the export. A rename of the export without a rename of the ref fails
at establish, not at authoring time.

Where it lives today: `loadWorkflowLoopFnsFromClosure` and
`loadWorkflowActionHandlersFromClosure`,
`packages/workflow-host/src/workflow-definition-loader.ts`

**3.** An absent `interchange.loops` or `interchange.actions` field fails
CLOSED. It composes to a registry that throws on any lookup. A workflow that
declares a loop but ships no loops module therefore deploys, and then fails
when its refs are resolved. This is the opposite of `interchange.directors`:
a step with no `director` uses the built-in registry, and a custom director
id that does not resolve fails the deploy probe, not a later establish.

A director id is `<package-name>/<local-name>`. A prefix matching the
workflow package's own name loads the workflow package's own
`interchange.directors` module; any other legal prefix loads the module of
the package laid out under `node_modules/<package-name>`, and only when the
workflow package lists that package in its `dependencies` or
`optionalDependencies`. Each of those fields is an object of package names
to ranges, and a null one or an empty array lists no packages, as npm reads
them. Any other value fails every probe and boot, and for a workflow
deployed from a source tree the Hub refuses it at push or closure
resolution. A package that a published tarball's bundled `node_modules`
brings along without such an entry does not load. On the sidecar, a declared
package loads only from the link the materializer made to its pinned copy: a
slot that is a copy the tarball bundled, a link that points back inside the
workflow package, or a slot under a scope directory the tarball made a link
fails the load with an error naming the package, so the probe and every boot
fail rather than reading it as absent. A plugin follows the same rule, and
the package found under its name must give that same name in its own
`package.json`, since its tools are approved under it.
A workflow deployed from a source tree carries only the external packages
its workspace members list in `dependencies`, so a package it lists only in
`optionalDependencies` is not fetched for it: it loads only when another
package in the closure brings in a version that satisfies its range. A
`catalog:` or `workspace:` specifier there is read as the semver wildcard
`*`: any semver version in the closure satisfies it, and a version that is
not semver, such as `dev`, loads only for a specifier that names it exactly.
A director id whose package is not declared, whose slot cannot be resolved,
or that carries no package prefix, is unresolvable. The id prefix is an npm
package name, not a path: `.` / `..` segments and extra slashes beyond a
scope cannot look up a package outside the workflow's own `node_modules`. A
package's exported director ids must sit under its own name, so the approved
`director:<id>` grant names the package whose code runs.

Where it lives today: the same two loaders, plus
`loadWorkflowDirectorRegistryFromClosure`,
`packages/workflow-host/src/workflow-definition-loader.ts`

**4.** The five `interchange.*` fields each name a module -- `tools`,
`workflow`, `directors`, `loops` and `actions` -- and all five may name the
SAME module. Each is a relative path to a file inside its package whose
name holds no NUL, `?` or `\`, and the loader refuses any other. The Hub
checks the path itself at push in a single-package workflow's `workflow`,
`directors`, `loops` and `actions` fields, and during closure resolution for a
monorepo workflow member, refusing one that leaves its package, ends in `/`,
`.` or `..`, or holds one of those characters; that it names a file, and a
non-workflow dependency's fields, are checked at load. The deploy probe
resolves the workflow package's `directors`, `loops` and `actions` entries
without evaluating them, so one that names no file inside the package fails
the probe rather than a later boot, even when the definition never reaches
it. Every deployed loop
fixture points `workflow`, `loops` and `actions` at one bundled entry. Every field is optional, and an omission is not caught at deployment:
per entry 3, an absent `loops` or `actions` fails closed only when a ref is
resolved, and an absent `directors` falls back to the built-in registry.

Where it lives today: `PackageJSON` and `canonicalEntryPath`,
`packages/types/src/package-json.ts`, with the push check in
`packages/hub-sessions/src/workflow-kind.ts` (the fixtures are
`tests/workflow-deploy/fixtures/loop-*-workflow.ts`)

**5.** A deployed action handler is a BARE MODULE EXPORT. It receives exactly
`(input, ctx, signal)` and nothing else: no closure over host configuration.
The one injected service is the handler's consumer-scoped credentials
capability, which `ctx.perform` gives each `run` as `{ credentials }`. Its
consumer is `action:<handler>`. The action declares each handle it resolves
in `credentials: [...]`, and a root `credentialBindings` entry with
`action: "<handler>"` binds each declared handle. Deploy refuses a declared
handle with no binding, except the reserved hub handle `interchange.hub`,
which the hub binds itself (see 32). Any other per-deployment configuration
it needs must arrive through its `input` selector, which in practice means
the author threads it from the trigger payload.

Where it lives today: the `ActionHandler` doc comment,
`packages/workflow/src/definition/primitives.ts`. The mechanism that makes
the handler a bare export is `loadWorkflowActionHandlersFromClosure`
(`packages/workflow-host/src/workflow-definition-loader.ts`), which returns a
bare `(ref) => ActionHandler`.

---

## Loop semantics

**6.** THE MOST IMPORTANT ONE. `while` and `carry` are called as
`(iterationOutput, iterationInput)`, and only for an iteration that
completed. On convergence, `runLoop` breaks BEFORE it calls `carryFn`.
`carry` is the last attempt's INPUT. On convergence that is the state the
converging iteration worked from, and `final` is that same iteration's
OUTPUT. A `while` that judges the iteration output is the natural form and
it works: the value it settled on is `final`. A `while` that judges the
carry state also works, and leaves its answer in `carry`. An author must
pick the field that matches the argument their `while` reads. The scoped
per-iteration step ids are not selector paths, so `final` is the only way a
downstream step reaches inside a completed iteration.

`onIterationFailure` is absent or `"end"` unless the author sets
`"tolerate"`. A tolerated failure does not call `while` or `carry`, so the
next attempt receives the same input, and the attempt still counts toward
`maxIterations`. `final` stays the last completed attempt's output, or
`null` when every attempt was tolerated, so `final` and `carry` can describe
different attempts. A cancelled attempt, or a failure that is an abort
teardown, fails the loop. The field stays off the definition when unset, so
an existing loop's hash does not change.

Where it lives today: the `LoopPrimitive` doc comment,
`packages/workflow/src/definition/primitives.ts` (implemented by `runLoop`,
`packages/workflow/src/runtime/loop.ts`)

**7.** A loop iteration's output, as `while`/`carry` see it, is the body run's
per-step output RECORD keyed by step id, not the last step's value. A
one-step body named `shorten` yields `{ shorten: <that step's output> }`.
`final` publishes that record unchanged, so a downstream selector must go
through the body step id.

Where it lives today: the `final` bullet of the `LoopPrimitive` doc comment
in `packages/workflow/src/definition/primitives.ts`. In
`packages/workflow/src/runtime/loop.ts`, `runLoop` builds each new iteration's
output from the child log with `readStepOutputs`. On resume it uses
`resolveIterationOutput` to recover completed iterations from the parent log.

**8.** The loop's step output shape is
`{ outcome: "converged" | "exhausted", iterations: number, carry: unknown, final: unknown }`.
`final` is `null` when every attempt was a tolerated failure. Keys may be
ADDED to it but never renamed or removed: the record is persisted
inline on the loop's `StepCompleted`, and a resumed run whose log predates a
rename fails on the missing key.

Where it lives today: the `LoopPrimitive` doc comment,
`packages/workflow/src/definition/primitives.ts` (implemented by `runLoop`,
`packages/workflow/src/runtime/loop.ts`)

**9.** `onExhausted` must name a step that lists the loop in its own `after`.
The "converged" arm is every OTHER after-dependent of the loop. The runtime
prunes the not-taken arm's whole downstream closure, so exactly one arm runs.

Where it lives today: `routeLoopOutcome`,
`packages/workflow/src/runtime/loop.ts`

**10.** A loop iteration's `AuthorizeContext.runId` is
`<parentRunId>__<loopId>__<index>`, distinct per iteration. That is what lets
a host give each iteration its own workdir. The agent conversation does not
start over with the iteration. An agent step's conversation belongs to its
place in the deployment: its path of step ids, plus the item index for a
`map` item. The step continues that conversation each time its place runs
again:

- A loop body step continues it in the next iteration. A `map` item in a
  loop body continues the conversation of the same index.
- An `onTrigger` body step continues it at the next event.
- The body steps of a `childWorkflow` step continue it each time the
  `childWorkflow` step runs again, as in a loop.
- A turn that fails settles nothing, so a retry continues from the last
  settled turn and does not see the failed turn's partial work. A turn
  whose reply by mail was sent commits like any settled turn, and its record
  of the send on the connector thread commits with it. The step is not
  retried after the send, because a retry would send a second, different
  reply. If that commit fails, the step fails without a retry, and the next
  invocation does not see the turn: not its inbound mail and not its reply.
  The thread continues when the recipient answers, because their References
  name the thread.
- The next invocation rolls back a turn that parked on an approval to the
  start of that turn. This applies when the park was never resumed, for
  example because its step failed after the park. It also applies when a
  resume parks again, because the resume keeps
  the start of the original turn, and when a resume fails, because that
  resume settles nothing. Thus the conversation that the next invocation
  sees can lack an approved action that a resume ran. The effects of that
  action stay.

The conversation lives as long as the deployment's run repository. The same
address and the same step path mean the same conversation.

To move a conversation to a new deployment, export it from the old run and
import it through the deploy's `stepState` field. The key of the import can
name a different place than the export. For example, export `reply` from a
one-step deployment and import it as `section.reply` when the new deployment
puts the agent step `reply` in the body of the `onTrigger` section `section`.
The first event of the section then continues the conversation. An import or
export names a top-level agent step, or an agent step in the inline body of a
top-level `onTrigger` section. It cannot name a map item, a step in a loop
body, a step more than one level down, a step in a section that is not an
`onTrigger` section, a body step that is not an agent step, or a step in a
`{ ref }` body, whose steps the Hub cannot check. The model of the new
step must be the model that produced the conversation.

The files of a step do not continue with its conversation. A step's
workspace, its working directory, lives for one attempt, for every step,
also the step of a one-step workflow. A retry starts with a new workspace
and does not see the files of the attempt before it. An approval resume in
the same attempt keeps the files. Each event of an `onTrigger` section is a
new body run, so a body step gets a new workspace for each event. A step that must keep data across turns keeps
it in its conversation or in its output.

Where it lives today: `loopBodyRunId`,
`packages/workflow/src/runtime/step-scope.ts` (`runLoop` in
`packages/workflow/src/runtime/loop.ts` is the caller); `stepPlaceKey`,
`packages/types/src/step-place.ts`; `createDurableConversationStore`,
`packages/workflow-host/src/conversation-state.ts`

**11.** `escalation` needs no handler ref and no resolver. It is a pure
runtime node that emits `{ escalatedTo, payload }`. That makes it the cheapest
possible `onExhausted` arm.

Where it lives today: `runEscalation`,
`packages/workflow/src/runtime/primitive.ts`

---

## Step invocation

**12.** `runLocal`'s defaults supply no external capability. Its DEFAULT
`invokeStep` runs no inference at all. It calls the workflow `authorize` and
returns `{ output: null }`. A step whose agent declares tools therefore never
calls a tool under the default invoker. A local run of a tool-bearing
workflow needs a caller-supplied `invokeStep` that constructs a real agent.

To run a definition outside a sidecar the way a deployed source-ref run
does, use the real step invoker from `@intx/workflow-host/local`:

```ts
const snapshotRef = {
  current: createLocalCredentialsSnapshot({ definition, directors, delivery }),
};
const resolveGrants = createSnapshotGrantsResolver(snapshotRef, "local run");
const authorize = createCredentialsBackedAuthorize(
  resolveGrants,
  createGrantEvaluator(),
);
const invokeStep = createWorkflowStepInvoker({
  workflowAuthorize: authorize,
  agentFactory: createToolBearingAgentFactory(),
  buildEnv: async (req) => {
    const stepId = req.authzContext.stepId;
    if (stepId === undefined) throw new Error("step has no id");
    const env = { ...stepEnvBase(stepId), capabilities };
    attachStepTools(env, {
      factories: req.agent.toolFactories.map((factory) => ({
        factoryId: factory.id,
        declaredCredentials: [],
        factory,
      })),
      pluginFactories: [],
    });
    attachStepCredentialWiring(env, {
      materialCell,
      resolveGrants: () => resolveGrants(stepId),
      providers,
    });
    return { env, conversation: undefined };
  },
});
await runLocal(definition, {
  authorize,
  invokeStep,
  hasUpstreamSignalResolver: false,
}).complete;
```

- `createLocalCredentialsSnapshot` gives every step id the grants a
  deployed run holds: the capability walk's `tool:` and `effect:` grants, a
  `credential:` use grant for each binding in `delivery`, and any `grants`
  the caller passes (a hub's requirement grants need hub state).
- The step env base holds the inference sources, context storage
  (`@intx/storage-isogit/browser` in a browser), an absolute `workdir`
  (required when the host has no `process.cwd`), the directors, and `deps`
  with the inference adapter's `fetch`. `capabilities` is the step's
  `RuntimeCapabilities` (`createRuntimeCapabilities({})` from
  `@intx/types/runtime-capabilities` is enough); the step tool builders layer
  each tool's `credentials` capability onto it. `materialCell` holds the
  `CredentialDelivery`, and `providers` is a credential provider registry,
  such as `createHttpCredentialProvider` with an injected `fetch`.
- Limits of a local run: a `childWorkflow` child authorizes against the
  parent's full grant set, where a deployed child gets a narrower capped set.
  An `ask` tool parks its step on an approval, but `runLocal` gives its
  caller no way to learn the park's correlation id, so a local run cannot
  answer the approval. With `hasUpstreamSignalResolver: false`, as above,
  such a step fails at once. Pass `true` only when the caller answers an
  `awaitSignal` gate by name through the run's `signal`; an `ask` tool in
  that run waits for an answer that never comes.
- Pass `pluginDefinitions` to `createLocalCredentialsSnapshot` when an agent
  declares plugins; the walk refuses a plugin it has no declarations for.

`runLocal` gives action handlers no credentials by default: an action that
declares `credentials` fails before its handler runs. Pass
`actionCredentials` to supply them. `createActionCredentialsFactory` from
`@intx/harness` builds a factory over a material cell, a grants resolver and
a provider registry, the same builder the deployed host uses. A
`childWorkflow` child inherits the option. `runLocal` refuses the option
together with a custom `invokeAction`, because a custom action-runner does
not use it.

`runLocal` holds no deployment mail key, so by default an action's
`mailSigner.compose` (item 33) fails. Pass `mailSigner` to supply a signer,
for example a fake in a test. A `childWorkflow` child inherits it, and
`runLocal` refuses it together with a custom `invokeAction`.

Where it lives today: `createDefaultStepInvoker` and `RunLocalOptions`,
`packages/workflow/src/runlocal/run-local.ts`; the local entry,
`packages/workflow-host/src/local.ts` (exercised by
`tests/workflow/run-local-real-step-invoker.test.ts`)

**13.** The step invoker owns the step's OUTPUT SHAPE. Whatever it returns
becomes the step's `output`, which is what downstream selectors read and what
a loop's `while`/`carry` receive. Nothing in the definition or the runtime
declares it. The deployed host returns `{ reply, turn }`.

Where it lives today: `stepResultFromSend`,
`packages/workflow-host/src/adapters/step-invoker.ts`

**14.** A step input that is not a string is `JSON.stringify`'d before
`agent.send`. This determines how a step agent's system prompt must be
written: it sees JSON text, not a structured payload.

Where it lives today: `synthesizeInputContent`,
`packages/workflow-host/src/adapters/step-invoker.ts`

**15.** The agent layer is workflow-unaware: its `AuthorizeFn` has no slot for
workflow vocabulary. The step's `AuthorizeContext`
(`{ stepId, attempt, runId }`) reaches the workflow-typed `authorize` only
because the invoker captures it in a closure. A host that skips that
adaptation silently drops the context from every tool and capability check
the step makes.

Where it lives today: `wrapAuthorize`,
`packages/workflow-host/src/adapters/step-invoker.ts`

**16.** An invoker may return
`{ suspend: { correlationId, kind: "approval", approvalSnapshot } }` instead
of an output. Only an `"approval"` suspend is representable: a step runs one
turn per invocation and does not park between turns.

Where it lives today: `StepInvokeResult`,
`packages/workflow/src/runtime/env.ts`

**17.** A step's `inference` selector resolves beside `input` into per-call
options for that step's model call: `maxTokens`, `temperature`,
`thinking: { enabled, budgetTokens }`, and `effort`
(`low | medium | high | max`). Each provider adapter maps `effort` onto what
its model accepts (see `docs/INFERENCE.md`, Thinking and Reasoning). Where a
model has no place for it -- thinking set off on classic Anthropic or Gemini,
the Gemini image models, gpt-5.6 Chat Completions with tools -- the adapter
drops it with a warning and the step does not fail. When the thinking budget
an effort maps to does not fit under the output cap, the adapter refuses the
request before it reaches the provider, the same as a provider rejecting it:
the agent fails over to no other source, answers with an error reply, and the
step completes with that reply as its output. On classic Anthropic, where the
cap is 4096 unless set, an effort above `low` needs an explicit `maxTokens`.
`null` or `undefined` means the agent's defaults. A non-object, or any other
key (`systemPrompt`, `tools`, `providerOptions`, ...), fails the step as a
selector error: a run may not displace the definition approved at deploy
time. The options ride that send alone, are not recorded on `StepStarted`,
and sit beneath any option the director names outright.

Where it lives today: `resolveStepInference`,
`packages/workflow/src/runtime/selectors.ts`; `mergeInferenceOptions`,
`packages/inference/src/reactor.ts`

---

## Actions and effects

**18.** Actions get NO default-input convention. `applyDefaultInput` covers
only `step` and a `map`'s inner step, so an action with no `input` selector
receives nothing. Every action's input selector must be written out.

Where it lives today: `applyDefaultInput`,
`packages/workflow/src/definition/workflow.ts`

**19.** `ctx.perform` refuses any `capability` not listed in the action's
`effect.requires`, calls `env.authorize` before the effect, and on a ledger
hit returns the recorded result WITHOUT a run of the effect. The capability
string is the author's own vocabulary. The deploy-time walk turns each one
into an `effect:<cap>` grant. A handler gets its credentials only inside
`run`, as `run: async ({ credentials }) => ...`, so every authenticated call
that `run` awaits goes through the effect grant and the ledger. So `action()`
refuses `credentials` without an `effect.requires` capability. The scope
closes when `run` settles: after that, `credentials.resolve` rejects and every
handle from the scope refuses use. A ledger hit does not call `run`, so it
resolves no credential. This guards against an author mistake; it is
not an isolation boundary, because a handler can still call `fetch` itself.

Where it lives today: `EffectContext`,
`packages/workflow/src/runtime/env.ts`

**20.** A crash resume does not call an action's handler again. It skips a
completed action, and it fails an action that was in flight with
`crash-mid-invocation`, in a top-level run and in a body run. The effects of
that handler possibly did not finish. The rule rests on a premise about the
store and has known exceptions, and the effect ledger is not what stops a
repeat. Two handler-author obligations follow:
every external effect goes through `ctx.perform`, and an effect that a
workflow can perform again is safe to repeat. The `ActionPrimitive` doc
comment states the rule, the premise, the exceptions, the effect on `after`
dependents and the obligations in full.

Where it lives today: the `ActionPrimitive` doc comment,
`packages/workflow/src/definition/primitives.ts` (enforced by `runAction`,
`packages/workflow/src/runtime/invocation.ts`, and
`settleCrashedInvocations`, `packages/workflow/src/runtime/recovery.ts`;
exercised by
`packages/workflow/src/runtime/resume-mid-action-step.test.ts` and
`packages/workflow/src/runtime/loop-action-crash-resume.test.ts`, and on a
deployed sidecar by
`tests/workflow-deploy/body-action-restart-effect-once.test.ts` and
`tests/workflow-deploy/body-action-crash-mid-effect.test.ts`)

---

## Testing

**21.** A tool call the authorize seam REFUSES still comes back to the model
as a well-formed `tool_result` that carries the refusal text. The model
answers it, the step completes, the loop converges, and the run reaches a
clean terminal status. Run status, step outputs, iteration count and even the
PRESENCE of a `tool_result` all look healthy on a run where the tool never
executed. A test that asserts a tool ran must assert on the `tool_result`'s
CONTENT.

Where it lives today: `toolResultTexts`,
`tests/workflow-deploy/nested-tool-invoke-helpers.ts`, whose docstring states
the rule and whose callers are the deployed tool-invoke round-trips. The
`examples/workflow-quickstart` README records it too, and the assertion in
`tests/workflow-quickstart/cli.test.ts` depends on it.

**22.** bun 1.4.2's console reporter never prints passing test NAMES. It
prints the file header (and only when the file writes output) plus aggregate
counts. Neither a pty nor the dots reporter changes that. The junit reporter
(`--reporter=junit --reporter-outfile`) is the only way to get a per-test name
list out of a green run.

Where it lives today: nowhere in the repository.

---

## Definition-time rules

**23.** `defineWorkflow` REJECTS a `schedule` trigger outright (it is
reserved, not implemented), and rejects an `inboundMailPolicy` on a workflow
with no mail trigger. A `mailAccept` needs no mail trigger: every run has an
address, so a workflow of any trigger may declare who it accepts mail from.
`defineWorkflow` also rejects a grant requirement in the `mail.accept`
namespace, so `mailAccept` is the only way to author an accept-rule. It
rejects a grant requirement in the `mail.send` namespace too. A run gets its
send grant from the hub at its first trigger, and other send grants come
only from operators. Every key of `inboundMailPolicy` defaults to REJECT, so
a workflow declaring none receives only mail the signature gate found nothing
to complain about.
Before that gate, the hub refuses hub-relayed mail from a sender that no
`mailAccept` rule and no operator grant admits. A workflow declaring no
`mailAccept` receives hub-relayed mail only when an operator grant on the run
principal admits the sender. Such a grant cannot admit the first mail that
fires the run, so the first mail that fires such a workflow is always
refused. Every other message is dropped before the workflow sees it. The HTTP trigger route is governed by its own
authorization, not by this gate. Mail cannot start a deployment that has no
mail trigger: the hub refuses the first mail to it. The `mailAccept` rules of
such a workflow take effect after its own trigger starts the run.

A workflow that sends mail and waits for the reply declares `correspondent`,
whatever its trigger:

```ts
defineWorkflow({
  id: "vendor-quote",
  trigger: { type: "manual" },
  mailAccept: { correspondent: true },
  steps: { ask: step({ agent: quoteAgent }) },
});
```

Where it lives today: [`INBOUND_MAIL_POLICY.md`](./INBOUND_MAIL_POLICY.md)
for the policy itself; `normalize`,
`packages/workflow/src/definition/workflow.ts` for the rejections

**24.** A loop body may contain `awaitSignal`, `childWorkflow` and a nested
loop, but may NOT contain `sleep` or `onTrigger`. The `awaitSignal` permission
is a definition-time one only: an untimed gate inside a `childWorkflow` the
body spawns passes this check and is relayed at runtime onto the parent
(entry 27). A same-name awaiter in that child and the parent is rejected
here, because the relay puts both names on the parent's channel.

Where it lives today: the `LoopPrimitive` doc comment,
`packages/workflow/src/definition/primitives.ts` (enforced by
`validateLoopBody`, `packages/workflow/src/definition/workflow.ts`, which
also imposes the nesting-depth bound the doc comment does not state)

**25.** `defineTool` requires a package-namespaced bundle id
(`"@vendor/pkg/name"` or `"pkg/name"`). The model-facing tool NAME is a
separate, unconstrained string.

Where it lives today: `validateNamespacedId`,
`packages/agent/src/namespace.ts`

**26.** An `onTrigger` section body run id is
`<parentRunId>__<sectionId>__<eventIndex>`, from `sectionBodyRunId`. A body
already recorded as `<sectionId>__<eventIndex>` stays on that recorded id.
The next event of that parent, which has no recorded child yet, gets the
prefixed id. A new run uses only prefixed ids.

A `workflow_run` row already written under `section__<index>` keeps that
primary key. Completion does not delete the row, and this change does not
rewrite it. Two deployments that already share the key keep colliding until
the row is gone: the second terminal takes the foreign return and is
dropped. A section body's approval park is registered on the parent run,
not on the body id.

Where it lives today: `sectionBodyRunId`,
`packages/workflow/src/runtime/step-scope.ts`; the recorded-id lookup in
`runOnTrigger` and `planOnTriggerResume`,
`packages/workflow/src/runtime/on-trigger.ts`; `workflow_run.id`,
`packages/db/src/schema/workflow-run.ts`

**27.** A `childWorkflow` child carries no address of its own. The spawning
step drives the child across parks and relays each one onto the parent run:
an approval, with the body's snapshot, and an author `awaitSignal`. A gate inside a loop in the child
climbs the same way until it reaches the deployment's addressable run. The
hub approval is registered on that run. A signal posted at the deployment
run id is what reaches the child. The child run id is not an address. The
spawn step awaits one signal at a time. A second park that is already live
in the child stays queued until the decision for the first is relayed down.
A queued park whose gate has already moved on is not given a signal that
arrived while it waited.

A parked child survives a process restart. Resume reattaches the same
child run from its log and reestablishes the relay on the spawn step, and
relays a park still queued at the restart. The child stays unaddressable;
the parent is the resume root. On drain the
relay sits on the spawn step, which defaults to `"wait"`, so the drain
signal does not abort it. That covers the whole time the step is in
flight, including a parked relay and a child that is still mid-step. An
explicit `"cancel"` still aborts the child through `localAbort`. The
child's own `drainBehavior` is not what drain consults.

An untimed park is still REFUSED in a run whose env says nothing upstream
can answer it. The step that asked fails, naming the gate, before any
suspension is written. A gate carrying a `timeout` is exempt, because its
own timer resolves it in process. The seam that spawns a run states the fact
as `hasUpstreamSignalResolver`. The deployment's own run sets it true. A
`childWorkflow` spawner forces it true as well, because the parent relays,
and inheriting a parent false would refuse a gate the relay can answer. A
loop or `onTrigger` body inherits its container's flag. An input park inside
a `childWorkflow` child, a loop body or an `onTrigger` body is rejected: no
container relays an input park.

Where it lives today: the "Crash and suspension behavior of a `loop` body"
section of `packages/workflow/README.md`, the `hasUpstreamSignalResolver`
doc comment, `packages/workflow/src/runtime/env.ts`, and the
`AwaitSignalPrimitive` and `ChildWorkflowPrimitive` doc comments,
`packages/workflow/src/definition/primitives.ts` (enforced by
`parkOnSignalResult`, `packages/workflow/src/runtime/signal-park.ts`)

**28.** An action step inside an `onTrigger` body or a `childWorkflow` body
runs. `buildChildRunEnv` installs `invokeAction` for that body only when the
pre-rewrite body reaches an action: `createDefaultActionInvoker` closed over
the body's capped authorize and a new in-memory effect ledger. Handlers for
the actions this env runs are resolved at spawn. A loop nested in the body
inherits that env through `createLoopIterationHandle`, so its action steps
use the same invoker and ledger. A grandchild is a different env. An action
there, including one the deployment establish pass does not check, is
resolved when that grandchild's own `buildChildRunEnv` runs. A body action
gets the same credentials in `perform`'s `run` as a top-level action, built
from the run's live material. Bind the body's handler in the root
`credentialBindings`: deploy resolves only root bindings and refuses bindings
on a body. The child run's grants keep a credential use grant only for a
consumer the body runs: a tool factory, or an action that declares
`credentials`. A body action follows the crash rule in entry 20, with the
same premise and exceptions, because its body run resumes from its own log.
So the body's in-memory ledger does not have to survive a restart.

Where it lives today: `buildChildRunEnv`,
`packages/workflow-host/src/child/substrate-factory.ts`;
`createDefaultActionInvoker`, `packages/workflow/src/runlocal/run-local.ts`;
`createLoopIterationHandle`,
`packages/workflow/src/runtime/loop-iteration-handle.ts` (a restart around an
action in a top-level `childWorkflow` or `onTrigger` body is exercised by
`tests/workflow-deploy/body-action-restart-effect-once.test.ts` and
`tests/workflow-deploy/body-action-crash-mid-effect.test.ts`)

**29.** A caller addresses an `onTrigger` body's `awaitSignal` by the
`correlationId` on the container's relay `SignalAwaited`, together with the
author `signalName`. The relay mints that id when the park is committed.
Resume of a park that is still open reuses the id on that event. A delivery
with no `correlationId` does not complete that park. A loop that is the
deployment container, a top-level `awaitSignal`, and a relay park logged
with no `correlationId` stay name-FIFO, including a signal queued before
the await.

Where it lives today: `driveContainerSignalRelay`,
`packages/workflow/src/runtime/child-relay.ts`; `handleSignalReceived`,
`packages/workflow/src/state-machine/transition.ts`;
`DeliverSignalRequest`, `packages/types/src/workflows.ts`

**30.** Two `onTrigger` sections may await the same author signal name.
A section may also share that name with a top-level `awaitSignal` or
with a `loop` that relays the name. The section park is correlated, so
a name-only delivery still binds the gate or the loop and does not
complete the section. Two same-name gates inside one section body, two
top-level gates, and a gate beside a loop stay rejected.

Where it lives today: `validateConcurrentAwaitSignalNames` and
`collectRelayedAwaitSignalNames`,
`packages/workflow/src/definition/workflow.ts`; the name-mode guard in
`driveContainerSignalRelay`, `packages/workflow/src/runtime/child-relay.ts`

**31.** A tool declares the credential handles it resolves in
`defineTool({ ..., credentials: [{ handle }] })`. The declaration is part of
the approved projection and its hash. Deploy refuses a declared handle that
no root `credentialBindings` entry names for the tool, and a binding that
names a handle the tool does not declare. The reserved hub handle
`interchange.hub` needs no binding; the hub binds it itself. The check works
per factory id: the factories that share an id share one set of declarations,
and every tool they provide can resolve every handle bound to that id. An id
whose factories declare nothing is not held to its bindings. A credential
failure reaches the author in one of three ways:

- At install and approve, the probe gate refuses the definition with
  `credential_bindings_invalid` and names each problem.
- When the step's agent is built with delivered credential material, a
  declared handle with no delivered binding throws, and the step fails with
  `StepFailed`. A child run that received no credential material skips this
  check, so its tool fails at `resolve` instead, as in the next case.
- When a tool resolves a handle at run time and the consumer holds no
  `credential:{id}` / `use` grant, the resolve throws inside the tool call.
  The model receives an error `tool_result`, and the step and the run can
  still complete (see 21). Assert on the tool result's content.

Where it lives today: `defineTool`, `packages/agent/src/tool.ts`;
`checkCredentialBindings`,
`packages/workflow-deploy/src/credential-binding-check.ts`;
`reconcileDeclaredCredentials`, `packages/harness/src/credential-capability.ts`

---

**32.** A run calls the hub REST API as its own run principal. A tool or an
action declares the reserved handle `interchange.hub` (in
`defineTool({ credentials })` or `action({ credentials })`) and adds no
`credentialBindings` entry for it. An action resolves the handle inside
`perform`'s `run`, as any other handle. The handle resolves to an `http`
mediated credential pinned to the hub's origin, so the consumer fetches
relative paths such as `/api/tenants/self/workflows/runs/<runId>`.

- The `self` tenant segment names the run's own tenant, so run code does
  not need its tenant id. An explicit tenant id also works. A request
  whose URL names another tenant gets 403.
- The run holds only the grants its definition's grant requirements
  delegate to it. Name the run itself as `workflow-run:self`; see "Grant
  Requirements on Definitions" in AUTH.md.
- A run token reaches every tenant route, and the route's grant check
  decides what the run may do there. A few routes also refuse a run for a
  reason that no grant changes, such as the smart-HTTP git routes, which
  take only a git token; "Workflow run tokens" in AUTH.md lists them. A
  requirement for an administrative action, such as `grant:*` `create` or
  `approval:*` `resolve`, gives the run that authority, and so does a wider
  pattern that matches it, such as `*` `*`; see the same section. To limit
  a requirement to one consumer, give it a `{ "tool": "<consumer>" }`
  condition. A route outside `/api/tenants/:tenantId` does not
  authenticate a run token, so such a route that requires authentication
  answers 401.
- A `childWorkflow` body and a loop body share the top-level run's
  principal, so their calls act as the top-level run.
- The token stops working when the run principal is deactivated, for
  example when the run ends. A consumer can read the header it sends, so do
  not log or return the request headers.

Where it lives today: "Workflow run tokens" in `docs/AUTH.md`;
`createRunTokenAuth`, `packages/hub-api/src/middleware/run-token-auth.ts`.

**33.** Run code composes conversation messages signed with its deployment's
mail key. The key stays in the sidecar: the sidecar composes and signs the
message, and the run code gets the result. The signer sends nothing.

- An action gets the signer inside `perform`'s `run`, as
  `run: async ({ mailSigner }) => ...`. It closes when `run` settles, like
  the scope's `credentials`.
- A tool resolves it from its capabilities as `mail.signer`.
- `compose({ to, content, attachments })` resolves with
  `{ messageId, rawMessage }`. `rawMessage` is the signed RFC 2822 message,
  base64-encoded. The From address is always the deployment's own address.
  The type is always `conversation.message`, and there is one recipient.
- Attachments take the shape of the hub's REST mail body
  (`{ mimeType, data, name? }`, `data` base64) and pass the same checks. The
  sidecar also refuses a message whose base64 form is longer than a mail
  request may be, so one message carries at most about 24 MiB of
  attachments.
- When the sidecar refuses to compose, the error passes
  `isMailComposeError` from `@intx/types`. Its `attachmentError` carries the
  structured attachment error when an attachment fails the checks. Do not
  use `instanceof`: a workflow bundle inlines its own copy of the class.
- Every other failure rejects with a plain `Error`. Examples are a host with
  no signer (the `runLocal` default), a signer used after its window closes,
  and a compose cut off by the child's shutdown.
- Address the message to the target run's own address,
  `<targetRunId>@<tenant domain>`; the hub refuses any other `To`. Keep the
  `Message-ID` that `compose` stamps. To send it, post `{ rawMessage }` to
  `/api/tenants/self/workflows/runs/<targetRunId>/mail` through the
  `interchange.hub` credential (item 32). The hub checks the headers and the
  signature, then relays the message as the run's own mail. The run needs
  `manage` on the target run and a `mail.send` grant for it; every run holds
  `mail.send:*:*` from its first trigger. To mail itself, a run declares a
  `workflow-run:self` `manage` requirement (item 32). That grant also opens
  the other `manage` routes on the run, such as stopping it. The mail tools'
  `tool:mail_send` grant does not apply to this path.
- Each `compose` stamps a new Message-ID. Compose a message in the same
  `perform` as the work that uses it. A crash or a retry after that work and
  before the record composes a new message with a new Message-ID, and the
  ledger does not stop it.

Where it lives today: `MailSigner`, `packages/types/src/mail-signer.ts`;
`PerformScope`, `packages/workflow/src/runtime/env.ts`; the child bridge,
`packages/workflow-host/src/child/mail-compose-bridge.ts`; the hub's checks,
"Mail send grants" in `docs/AUTH.md`.

**34.** A deployment in standby has its workflow child stopped while every
run only waits on input from outside. Three things an author writes keep a
run from counting as waiting, so its deployment stays out of standby until
they end: a step with a `timeout`, from its start to its end, even while it
is parked on an approval; a `map`, until it ends; and a step waiting to
retry. A fresh child could not keep the step's deadline, continue the map,
or continue the retry wait. A step's deadline covers one turn, so a step with
a `timeout` in an `onTrigger` body does not count while the section waits
for its next event. An `awaitSignal` gate's `timeout` does not
count, because it is a timer in the run's log. All of this applies equally to
the standby a `standbyAfter` lifecycle policy asks for.

Where it lives today: the standby paragraph of
`docs/workflow-lifecycle-policy.md`; `beginWork`,
`packages/workflow/src/runtime/activity.ts`, called by `runStep`,
`packages/workflow/src/runtime/invocation.ts`, and `runMap`,
`packages/workflow/src/runtime/primitive.ts`, and the doc comment of
`waitForTimer`, `packages/workflow/src/runtime/timer.ts`.

**35.** A step's final model text goes out as mail only when the step sets
`replyByMail: true`. Without the option, the final text is only the step's
output, and the deployment sends no mail for the step. The option applies
only to a turn that answers mail: the step's input is a Mail, or the turn is
the approval resume of a turn whose input was a Mail. Then the reply goes on
the inbound thread, or to the sender of a Mail that is not on the thread. A
turn that answers no mail sends nothing, also when the step sets the option.
Every agent step can send the reply. Two steps that set the option and
answer the same Mail both reply, so a deployment that must answer each Mail
once sets the option on one step only. A reply goes out at most once: an
agent step sends its reply before it commits its turn, and a crash between
the two fails the step without running it again, so the conversation does
not hold that turn.
The singular shorthand takes the option next to `agent`.

```ts
steps: {
  reply: step({ agent, replyByMail: true }),
},
```

A step runs one turn per invocation. A one-step mail deployment answers one
mail, and then its run is terminal: the deployment refuses a later mail as
`workflow_run_terminal`. An interactive mail agent is an `onTrigger` section
on mail whose body has an agent step that sets `replyByMail: true`. Each
mail is a new body run. The body step continues the conversation at its
place (entry 10) and gets a new workspace.

```ts
steps: {
  section: onTrigger({
    on: { type: "mail", to: address },
    body: defineWorkflow({
      id: "reply-body",
      trigger: { type: "manual" },
      steps: { reply: step({ agent, replyByMail: true }) },
    }),
  }),
},
```

`step()` rejects a `triggers` key, which an earlier version used to let a
step answer more than one mail. A deployed bundle carries its own copy of
`@intx/workflow`, so a bundle built with an earlier version can still give
a step the key. The live-to-inert projector refuses such a step with an
error that names the step. The error depends on the value:

- `triggers: 1` was the default. The error says to remove the key and
  redeploy. The step then runs as before.
- Any other value asked the step to answer more than one mail. The error
  names onTrigger on mail.

The Hub probe and the workflow child both run the projector:

- A new deploy of a definition whose step sets `triggers` fails at the
  probe with that error.
- An existing deployment whose definition set `triggers` fails with that
  error when its workflow child starts.

The projector refuses the key and does not drop it, because the approved
definition hash of an existing deployment includes the key. Remove
`triggers: 1` and redeploy. Rewrite a deployment with any other value as
above and redeploy it. Export its conversation as `reply` and import it as
`section.reply` to keep it (entry 10).

Where it lives today: `StepPrimitive.replyByMail`,
`packages/workflow/src/definition/primitives.ts`; the default, `runStep`,
`packages/workflow/src/runtime/invocation.ts`; the send, `runConversationTurn`,
`packages/workflow-host/src/adapters/step-invoker.ts`; the refusal of
`triggers`, `rejectStepTriggers` in
`packages/workflow/src/definition/primitives.ts`, which `step()` and the
projection in `packages/workflow/src/live-inert-projector.ts` both call.
