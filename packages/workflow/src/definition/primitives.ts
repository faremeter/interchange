// Workflow definition primitives.
//
// Authors compose a workflow's DAG by calling these constructors and
// keying their results into `defineWorkflow({ steps: { ... } })`. Each
// constructor returns a primitive descriptor whose `id` field is
// populated by `defineWorkflow` from the record key; that lets authors
// reuse the same constructor result under different keys without
// repeating themselves.
//
// `drainBehavior` defaults differ per primitive: `sleep` defaults to
// `"cancel"` because long compute should not block a redeploy past
// `drainTimeout`. `childWorkflow` defaults to `"wait"`: drain consults
// the spawn step for the whole time it is in flight, including a parked
// relay and a child that is still mid-step, and a local abort would tear
// that child down. `awaitSignal` defaults to `"wait"` because
// human-in-the-loop pauses are the canonical case the spec calls out and
// operators do not want them silently cancelled at redeploy. A `step`
// defaults to `"cancel"` when its trigger budget is
// `1` (batch) and `"wait"` when the budget is larger (multi-turn or
// unbounded) -- a long-lived step is definitionally interactive.
// `map`'s outer node carries no `drainBehavior` -- its inner step
// carries its own.

import type { AgentDefinition, BaseEnv } from "@intx/agent";
import { ToolCredentialHandle } from "@intx/types/package-json";
import type { Type } from "arktype";

// Type-only import: an action handler's `ctx` parameter is the runtime's
// EffectContext. This is a type-level cycle (runtime/env.ts imports
// Primitive from here), erased at runtime by `import type`, so there is
// no runtime import cycle.
import type { EffectContext } from "../runtime/env";
import type { Selector } from "./selectors";
// Type-only import: a loop or onTrigger body is a full WorkflowDefinition.
// This is a type-level cycle (workflow.ts imports Primitive from here),
// erased at runtime by `import type`, so there is no runtime import cycle.
import type { WorkflowDefinition } from "./workflow";
import type { Trigger } from "./triggers";

export type DrainBehavior = "cancel" | "wait";

export interface RetryPolicy {
  /** Maximum number of attempts including the first. */
  maxAttempts: number;
  /** Initial backoff in milliseconds; subsequent attempts double it. */
  initialBackoffMs: number;
  /** Cap the backoff so large `maxAttempts` does not produce gigantic timers. */
  maxBackoffMs?: number;
}

export interface PrimitiveBase {
  /**
   * Stable id within the workflow. The constructors leave this empty;
   * `defineWorkflow` populates it from the record key. The runtime
   * always sees a fully-populated value.
   */
  id: string;
  /**
   * Step ids this primitive depends on. The DAG executor schedules a
   * primitive once every dependency has reached a terminal phase.
   * Omitting `after` makes the primitive eligible to start immediately
   * after `RunStarted`.
   */
  after?: readonly string[];
}

/**
 * `agent` is typed as `AgentDefinition<BaseEnv>` at the primitive
 * level. The author may have constructed it with a narrower
 * `AgentDefinition<MailEnv>`; the workflow runtime erases that
 * type-level requirement because the `StepInvoker` boundary
 * (`runtime/env.ts`) hands the agent off to a runtime-supplied
 * callback that decides how to instantiate it. Production wires that
 * callback through to `createAgent`, where `validateEnv` enforces the
 * actual presence of every required env key via tool-factory and
 * director `requires` metadata; the `step()` constructor takes the
 * narrower type for compile-time author ergonomics and erases at
 * storage. The runtime body never reads `agent.toolFactories` itself.
 */
export interface StepPrimitive extends PrimitiveBase {
  kind: "step";
  agent: AgentDefinition<BaseEnv>;
  input?: Selector;
  /**
   * Per-call inference options for this step's model call, resolved beside
   * `input`. Must resolve to `null`, `undefined`, or an object limited to
   * `PerCallInferenceOptions` keys; anything else fails the step as a
   * selector error. Absent means the agent's defaults.
   */
  inference?: Selector;
  reads?: readonly Selector[];
  writes?: readonly Selector[];
  retry?: RetryPolicy;
  /** Per-step timeout in milliseconds; enforced via an `AbortSignal`. */
  timeout?: number;
  drainBehavior?: DrainBehavior;
  /**
   * How many triggers this step services before it completes.
   *
   * - A positive integer `N`: the step services N triggers, then completes.
   *   `1` (the default when absent) is the ordinary batch step -- one trigger,
   *   one turn, done. A terminal top-level run is not fired again; another
   *   batch execution requires a new deployment.
   * - `"unbounded"`: the step never completes on its own; it absorbs every
   *   trigger as another turn (a long-lived interactive agent) until the run
   *   is torn down.
   *
   * Between triggers the runtime re-arms the step on a snapshot-less input
   * control-plane park; each delivered trigger is the next turn's input.
   * Absent means `1` -- read through `stepTriggerBudget`, the single point of
   * that default.
   *
   * A step whose budget is not exactly `1` may not carry a `retry` policy
   * with `maxAttempts > 1` (`validateRetryTriggerCombination` rejects the
   * combination): a retried attempt re-invokes the step with its launch
   * input and starts with no resume, so a mid-run failure would re-service
   * the launch trigger and never re-service the consumed one.
   */
  triggers?: number | "unbounded";
  /**
   * Names the handler step a permanent failure of this unit routes to: the
   * failure that remains after any retries are exhausted. Absent means a
   * permanent failure fails the run.
   */
  onFailure?: string;
  /**
   * Send the step's final model text as mail on the inbound thread. The
   * step replies only on a turn that answers mail: its input is a Mail, or
   * it is the approval resume of a turn whose input was a Mail. On any
   * other turn the final text is only step output. Absent means `false`,
   * resolved in `runStep`. Every agent step can send the reply. Two steps
   * that set this option and answer the same Mail both reply. A reply goes
   * out at most once. If the step crashes after the send and before it
   * commits its turn, the step fails and does not run again. The step's
   * conversation then does not contain that turn: not its inbound mail and
   * not its reply. The next reply threads from the last committed message.
   */
  replyByMail?: boolean;
}

export interface MapPrimitive extends PrimitiveBase {
  kind: "map";
  over: Selector;
  step: StepPrimitive;
  retry?: RetryPolicy;
}

export interface GatePrimitive extends PrimitiveBase {
  kind: "gate";
  when: Selector;
  then: string;
  else: string;
}

/**
 * Parks the run until a signal named `name` is delivered, then completes with
 * that signal's payload. This is the human gate: the run holds here while a
 * decision is made somewhere outside it.
 *
 * `timeout` (milliseconds) gives the gate a second exit. Such a gate resolves
 * on its own timer with nothing delivered, routing to the step `onTimeout`
 * names, or failing the step when no route is declared. Because the timer runs
 * in the same process as the gate, a timed gate needs nothing from outside the
 * run and is valid anywhere.
 *
 * An untimed gate has the one exit, so it can only end where something outside
 * the run can deliver. A run the control plane can address delivers directly.
 * A loop body, an `onTrigger` section, and a `childWorkflow` child relay the
 * park onto that run. The runtime refuses the gate at the park, before any
 * suspension is recorded, only when this run's env says nothing upstream can
 * answer it. A timed gate is exempt: its own timer resolves it.
 *
 * The same refusal covers the parks the runtime takes on a step's behalf, so
 * this rule is not confined to a gate an author writes here.
 */
export interface AwaitSignalPrimitive extends PrimitiveBase {
  kind: "awaitSignal";
  name: string;
  timeout?: number;
  onTimeout?: string;
  drainBehavior?: DrainBehavior;
}

export interface SleepPrimitive extends PrimitiveBase {
  kind: "sleep";
  duration?: number;
  until?: string;
  drainBehavior?: DrainBehavior;
}

/**
 * Spawns an OWNED child workflow. The child is an import: its full
 * `WorkflowDefinition` is embedded inline (mirroring an inline `onTrigger`
 * body and a `loop` body), so the child's grants fold into the parent's
 * approved surface and no separately-deployed asset is read. `input`
 * selects the child run's launch payload.
 *
 * The child carries no address of its own. The spawning step drives it
 * across parks and relays each one onto the parent run: an approval, with
 * the body's snapshot, an author {@link AwaitSignalPrimitive}, and the input
 * park a trigger budget takes between turns. A gate inside a `loop` in the
 * child climbs the same way, one layer at a time, until it reaches the
 * deployment's addressable run. The hub approval is registered on that run.
 * The spawn step awaits one signal at a time. A second park that is already
 * live in the child stays queued until the decision for the first is relayed
 * down. A queued park whose gate has already moved on is not given a signal
 * that arrived while it waited.
 *
 * A parked child survives a process restart. Resume reattaches the same
 * child run from its log and reestablishes the relay on the spawn step.
 * The child stays unaddressable; the parent is the resume root. On drain
 * the relay sits on this step. The step defaults to `"wait"`, so the drain
 * signal does not abort it. That covers the whole time the step is in
 * flight, including a parked relay and a child that is still mid-step. An
 * explicit `"cancel"` still aborts the child through `localAbort`. The
 * child's own `drainBehavior` is not what drain consults.
 *
 * A run whose env says nothing upstream can answer refuses an untimed
 * relay before that run writes a suspension. The child may already have
 * recorded its own await, because its spawner forces the flag true; the
 * refusal then tears the child down. A gate carrying a `timeout` is
 * exempt: its own timer resolves it.
 *
 * A child that ends `failed` or `cancelled` fails the spawn step.
 * `onFailure` routes a failed child and does not route a cancelled one, and
 * only where `onFailure` is honored at all: a direct entry of a workflow
 * root. A spawn inside a `loop` body may not carry `onFailure`.
 */
export interface ChildWorkflowPrimitive extends PrimitiveBase {
  kind: "childWorkflow";
  definition: ChildWorkflowBody;
  input?: Selector;
  drainBehavior?: DrainBehavior;
  /** See {@link StepPrimitive.onFailure}. */
  onFailure?: string;
}

/**
 * The embedded child definition, in one of its two lifecycle forms.
 * Authored inline (the constructor wraps the author's `WorkflowDefinition`
 * as `{ inline }`); the deploy step materializes that inline child into its
 * own workflow asset and rewrites it to `{ ref }`, so the runtime spawns the
 * child as a run resolved by ref. The `{ ref }` arm is only the internal
 * extracted-child handle -- never an author-facing separate-deployment id.
 * Exactly one arm is present -- a discriminated union, not two optionals, so
 * neither "both" nor "neither" is representable and consumers switch
 * exhaustively. Mirrors `OnTriggerBody`.
 */
export type ChildWorkflowBody =
  | { inline: WorkflowDefinition }
  | { ref: string };

export interface EscalationPrimitive extends PrimitiveBase {
  kind: "escalation";
  to: string;
  data?: Selector;
}

/**
 * Declares the effect capabilities an action's handler may exercise.
 * The deploy capability walk collects each entry as an `effect:<cap>`
 * grant for operator approval, and the runtime's EffectContext refuses
 * any effect whose capability is not listed here.
 */
export interface EffectSpec {
  requires: readonly string[];
}

/**
 * A deterministic host-effect node: git/build/commit work that must be
 * a first-class, checkpointed step without an agent in front of it.
 * `handler` is a string ref the host `invokeAction` callback resolves to
 * a handler function, mirroring how `step.agent` is resolved by
 * `invokeStep` -- kept a string so the definition stays hashable.
 *
 * Crash behavior. The runtime calls the handler at most once for each
 * action step of a workflow run. `runAction` commits the step's
 * `StepStarted` before the call. On resume, the runtime skips a completed
 * action, and it settles an in-flight action as `StepFailed` with the code
 * `crash-mid-invocation` without a second call. The effects the handler
 * started possibly did not finish. The rule applies to a top-level run and
 * to a `childWorkflow`, `onTrigger` or loop body run, because each body run
 * resumes from its own log.
 *
 * Premise. The store never loses a committed part of a run log that the
 * runtime acted on, including a body run's log for as long as it keeps the
 * parent's `ChildSpawned`. That holds across a crash or restart of the
 * workflow process or the sidecar on the same sidecar data. Two known cases
 * break it, and the handler can then run again: a host crash or power loss
 * (the store does not fsync, so a committed `StepStarted` can be lost), and
 * a replacement worker that resumes from the hub's copy of the log, which
 * can lag the lost worker's local log.
 *
 * Repeats by design. A loop with `onIterationFailure: "tolerate"` runs a
 * failed iteration's body again with the same input in a new body run, and
 * an `onFailure` target can perform the same effect. The effect ledger does
 * not stop either repeat, because its key holds the run and the step (see
 * `EffectLedger`).
 *
 * Dependents. A failed action with no `onFailure`, including one that
 * failed with `crash-mid-invocation`, does not stop the steps that list it
 * in `after`: a failure is a terminal phase, and they still run. An action
 * with `onFailure` routes the failure: the runtime skips those steps and
 * runs the `onFailure` target.
 *
 * Handler contract (the runtime cannot enforce these; the handler author
 * owns them): every external effect must run through the EffectContext's
 * `perform`, because a direct call bypasses the capability check and the
 * effect grant; and an effect that a workflow can perform again must be
 * safe to repeat (an idempotent external system, or check-then-act).
 */
export interface ActionPrimitive extends PrimitiveBase {
  kind: "action";
  handler: string;
  input?: Selector;
  effect?: EffectSpec;
  timeout?: number;
  drainBehavior?: DrainBehavior;
  /** See {@link StepPrimitive.onFailure}. */
  onFailure?: string;
  /**
   * The credential handles this action declares for its handler. The scope
   * is per handler: inside `perform`'s `run`, the handler may resolve any
   * handle a step running that handler declares and a root binding names for
   * it. Deploy refuses a declared handle with no binding, and a binding for a
   * handle no such step declares. `action()` validates each handle's
   * format and rejects a duplicate, rejects a non-empty list without an
   * `effect.requires` capability, and omits the field when the list is
   * empty. The handles are part of the approved projection and the
   * definition hash, in the order the author wrote them.
   */
  credentials?: readonly string[];
}

/**
 * An action handler: deterministic host TypeScript that performs its
 * external effects through the capability- and ledger-checked
 * `EffectContext`. This is the signature an author's handler must satisfy;
 * the host's `invokeAction` resolves an {@link ActionPrimitive.handler} ref
 * to one of these.
 *
 * A deployed handler is a BARE MODULE EXPORT of the module named by the
 * package's `interchange.actions` field, resolved by export name. It
 * receives exactly these three parameters and nothing else, and has no
 * opportunity to close over host configuration, because nothing in the
 * deployment constructs it. `ctx` carries `perform`, and `perform` gives each
 * `run` the one host service: the consumer-scoped `credentials` capability,
 * which resolves the handles the action declares and works only until that
 * `run` settles.
 * Per-deployment configuration must therefore arrive through `input`, which
 * in practice means the author selects it out of the trigger payload via the
 * action's {@link ActionPrimitive.input} selector.
 */
export type ActionHandler = (
  input: unknown,
  ctx: EffectContext,
  signal: AbortSignal,
) => Promise<unknown>;

/**
 * Bounded rework loop. Each iteration is a separate child run of `body`
 * (own run id `<runId>__<loopId>__<index>`, own event log in a shared
 * store). `runLoop` spawns iteration 0, evaluates `while` on its output,
 * threads `carry` to the next iteration's input, caps at `maxIterations`,
 * and routes to `onExhausted` when the cap is hit without `while` going
 * false.
 *
 * `while` and `carry` are string refs to PURE functions resolved via the
 * runtime's loop-fn registry (mirroring how `handler`/`director` are
 * string refs), so the definition stays hashable. Those functions
 * receive only data and never an effect context -- they run on every
 * resume and must be side-effect free. The loop body may park on an
 * `awaitSignal` and resume, may spawn a `childWorkflow` grandchild, and
 * may contain a nested `loop` (bounded depth), but may not contain a
 * `sleep` or `onTrigger` (all enforced at definition time). The
 * grandchild is a further boundary that definition time does not
 * police: an untimed park anywhere beneath it is refused at runtime, so
 * what the body itself may hold, the grandchild may not. See
 * {@link ChildWorkflowPrimitive}.
 *
 * The loop step's own output -- what `steps.<loopId>.output` selects -- is
 * `{ outcome, iterations, carry, final }`:
 *
 * - `outcome` is `"converged"` or `"exhausted"`, the arm the loop routed to.
 * - `iterations` counts every attempt, including a tolerated failure.
 * - `carry` is the last attempt's INPUT. The loop settles the instant
 *   `while` goes false, before `carry` runs on that iteration, so on
 *   convergence this is the state that iteration worked from. A tolerated
 *   failure does not call `carry`, so the input does not advance.
 * - `final` is the last completed attempt's OUTPUT -- the body's per-step
 *   output record, keyed by step id -- or `null` when every attempt was a
 *   tolerated failure. A tolerated failure records no output, so `final`
 *   and `carry` can describe different attempts. The scoped iteration step
 *   ids are not selector paths, so `final` is how a downstream step reaches
 *   inside a completed iteration.
 *
 * `onIterationFailure` is absent or `"end"` unless the author opts in.
 * `"tolerate"` records a genuine iteration failure and continues with the
 * same input, without calling `while` or `carry`. The attempt still counts
 * toward `maxIterations`. A cancelled attempt, or a failure that is an
 * abort teardown, fails the loop either way. The field stays off the
 * primitive when unset, so a default loop's hash is unchanged. See
 * {@link BodyFailurePolicy}.
 *
 * That record is persisted on the loop's `StepCompleted`, and a run that
 * crashes after the loop settles replays the persisted value rather than
 * recomputing it. Keys may therefore be ADDED to it but never renamed or
 * removed: a resumed run whose log predates a rename fails on the missing
 * key.
 *
 * `final` embeds the last iteration's whole per-step output tree, so the
 * loop's own output is no longer a small fixed record and can cross the blob
 * substrate's spill threshold -- it rides inline below it and spills above,
 * where a loop container's output previously never would. A body whose steps
 * return large values pays that cost once per loop, on top of the scoped
 * per-iteration events that already carry the same data.
 */
export interface LoopPrimitive extends PrimitiveBase {
  kind: "loop";
  body: WorkflowDefinition;
  while: string;
  carry: string;
  input?: Selector;
  maxIterations: number;
  onExhausted: string;
  onIterationFailure?: BodyFailurePolicy;
  drainBehavior?: DrainBehavior;
}

/**
 * Section body-failure policy. Absent (or `"end"`) is terminal-is-final: a body
 * run that ends non-`completed` ends the whole section (today's behavior). With
 * `"tolerate"`, a body that ends `failed` re-arms the section for the next
 * trigger instead of terminating; a cancelled body always terminates. The field
 * is only present when an author opts in, so a default section's wire hash is
 * unchanged.
 */
export type BodyFailurePolicy = "end" | "tolerate";

/**
 * Long-lived, event-driven section. The workflow subscribes to `on` and
 * runs `body` -- a full sub-DAG -- once per occurrence of that trigger,
 * each occurrence a separate child run of `body` (own run id, own event
 * log), all WITHIN the one living workflow run. Between occurrences the
 * runtime re-arms the section on a snapshot-less input control-plane park
 * (the same machinery a signal resume uses); each delivered occurrence is
 * the next body run's input, surfaced to the body as its
 * `trigger.payload`.
 *
 * The section never self-completes: the workflow stays running while
 * subscribed and terminates only on a body error or an explicit
 * end-of-workflow, and a terminated run is final -- never relaunched. The
 * first occurrence is the run's own firing trigger (its
 * `RunStarted.trigger.payload`); each later occurrence arrives as an input
 * signal carrying the next payload. `defineWorkflow` collects every `on`
 * into the workflow's `triggers`, so `on` is the first-class binding
 * between a trigger and the section it drives.
 *
 * `drainBehavior` defaults to `"wait"`: a live interactive section is not
 * abandoned mid-conversation at redeploy unless the author opts into
 * `"cancel"`. `onBodyFailure` defaults to `"end"`; see `BodyFailurePolicy`.
 */
export interface OnTriggerPrimitive extends PrimitiveBase {
  kind: "onTrigger";
  on: Trigger;
  body: OnTriggerBody;
  drainBehavior?: DrainBehavior;
  onBodyFailure?: BodyFailurePolicy;
}

/**
 * The section body, in one of its two lifecycle forms. Authored inline
 * (the constructor wraps the author's `WorkflowDefinition` as `{ inline }`);
 * the deploy step materializes that inline body into its own workflow asset
 * and rewrites it to `{ ref }`, so the runtime spawns each event's body as
 * a child run resolved by ref. Exactly one arm is present -- a discriminated
 * union, not two optionals, so neither "both" nor "neither" is
 * representable and the runtime switches exhaustively.
 */
export type OnTriggerBody = { inline: WorkflowDefinition } | { ref: string };

export type Primitive =
  | StepPrimitive
  | MapPrimitive
  | ActionPrimitive
  | LoopPrimitive
  | OnTriggerPrimitive
  | GatePrimitive
  | AwaitSignalPrimitive
  | SleepPrimitive
  | ChildWorkflowPrimitive
  | EscalationPrimitive;

/** The handler a unit routes its failure to, when its kind can carry one. */
export function onFailureOf(primitive: Primitive): string | undefined {
  return primitive.kind === "step" ||
    primitive.kind === "action" ||
    primitive.kind === "childWorkflow"
    ? primitive.onFailure
    : undefined;
}

// =========================================================================
// Constructors
// =========================================================================

export interface StepOpts<EnvReq extends BaseEnv> {
  agent: AgentDefinition<EnvReq>;
  input?: Selector;
  /** See {@link StepPrimitive.inference}. */
  inference?: Selector;
  reads?: readonly Selector[];
  writes?: readonly Selector[];
  retry?: RetryPolicy;
  timeout?: number;
  drainBehavior?: DrainBehavior;
  after?: readonly string[];
  /** See {@link StepPrimitive.triggers}. Absent means `1` (batch). */
  triggers?: number | "unbounded";
  /** See {@link StepPrimitive.onFailure}. */
  onFailure?: string;
  /** See {@link StepPrimitive.replyByMail}. Absent means `false`. */
  replyByMail?: boolean;
}

/**
 * The trigger budget a step services before it completes -- the single point
 * of the absent-means-`1` default. `1` is the ordinary batch step;
 * `"unbounded"` is the long-lived interactive agent that never self-completes.
 *
 * Validates the declared value on every read: `step()` rejects a bad value at
 * authoring time, but this read point re-checks rather than trust that every
 * definition reached it through `step()`, so a `triggers: 0`/`-1`/`1.5` fails
 * loud instead of silently coercing (a non-positive budget would behave as
 * `1`; a fractional one would service an extra trigger).
 */
export function stepTriggerBudget(step: StepPrimitive): number | "unbounded" {
  if (step.triggers === undefined) return 1;
  validateTriggers(step.triggers);
  return step.triggers;
}

/**
 * Validate a `triggers` value: a positive integer, or the literal
 * `"unbounded"`. Fails loud on anything else (a zero/negative/fractional count
 * is a definition bug, not a value to silently coerce).
 */
function validateTriggers(triggers: number | "unbounded"): void {
  if (triggers === "unbounded") return;
  if (!Number.isInteger(triggers) || triggers < 1) {
    throw new Error(
      `step triggers must be a positive integer or "unbounded", got ${String(triggers)}`,
    );
  }
}

/**
 * Validate the retry/budget combination: a step whose resolved trigger
 * budget is not exactly `1` may not carry a `retry` policy with
 * `maxAttempts > 1`. A retried attempt re-invokes the step with its
 * original launch input and starts with no resume, so a mid-run failure
 * would re-service the launch trigger and never re-service the
 * already-consumed one -- a wrong conversation reported as success.
 * `step()` enforces this at authoring time; the runtime re-applies it at
 * `runStep` entry as a defensive re-check, rather than trust that every
 * definition reached it through `step()`.
 */
export function validateRetryTriggerCombination(step: StepPrimitive): void {
  const retry = step.retry;
  if (retry === undefined || retry.maxAttempts <= 1) return;
  if (stepTriggerBudget(step) !== 1) {
    throw new Error(
      `step retry policy with maxAttempts ${String(retry.maxAttempts)} cannot combine with a trigger budget other than 1: a retried attempt re-invokes the step with its launch input and cannot re-service an already-consumed trigger`,
    );
  }
}

export function step<EnvReq extends BaseEnv>(
  opts: StepOpts<EnvReq>,
): StepPrimitive {
  // A step with a trigger budget other than 1 (multi-turn or unbounded)
  // is definitionally long-lived; cancelling it during drain would discard
  // in-flight work the operator likely wants to preserve. The default is
  // "wait" for long-lived steps, "cancel" for batch steps (budget 1 or
  // absent). An explicit `drainBehavior` always wins.
  const defaultDrain: DrainBehavior =
    opts.triggers !== undefined && opts.triggers !== 1 ? "wait" : "cancel";
  const drainBehavior: DrainBehavior = opts.drainBehavior ?? defaultDrain;
  // The narrower `EnvReq` requirements (tool factories that need
  // `transport`, an author-supplied director with extra env keys) live
  // on the agent's tool-factory metadata. The workflow runtime hands
  // the agent off to its `StepInvoker`, which is wired in production
  // through `createAgent` -- `validateEnv` enforces the requirements
  // at instantiation. Erasing the type-level requirement here keeps
  // `Primitive` a flat union the executor can switch on without
  // juggling per-step EnvReq parameters.
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- the agent's env requirements are checked at StepInvoker time by createAgent's validateEnv; the runtime body itself does not read AgentDefinition.toolFactories
  const agent = opts.agent as AgentDefinition<BaseEnv>;
  if (opts.triggers !== undefined) validateTriggers(opts.triggers);
  const primitive: StepPrimitive = {
    kind: "step",
    id: "",
    agent,
    drainBehavior,
    ...(opts.input !== undefined ? { input: opts.input } : {}),
    ...(opts.inference !== undefined ? { inference: opts.inference } : {}),
    ...(opts.reads !== undefined ? { reads: opts.reads } : {}),
    ...(opts.writes !== undefined ? { writes: opts.writes } : {}),
    ...(opts.retry !== undefined ? { retry: opts.retry } : {}),
    ...(opts.timeout !== undefined ? { timeout: opts.timeout } : {}),
    ...(opts.after !== undefined ? { after: opts.after } : {}),
    ...(opts.triggers !== undefined ? { triggers: opts.triggers } : {}),
    ...(opts.onFailure !== undefined ? { onFailure: opts.onFailure } : {}),
    ...(opts.replyByMail !== undefined
      ? { replyByMail: opts.replyByMail }
      : {}),
  };
  validateRetryTriggerCombination(primitive);
  return primitive;
}

export interface MapOpts {
  over: Selector;
  step: StepPrimitive;
  retry?: RetryPolicy;
  after?: readonly string[];
}

export function map(opts: MapOpts): MapPrimitive {
  // The map's retry applies to each fan-out instance of the inner step when
  // the inner declares none (mirroring the runtime's scoped-step injection),
  // so the retry/budget cross-field guard must see that COMPOSED shape --
  // `step()` alone never sees a map-level retry, and without this check the
  // forbidden combination would surface only at the run's first execution.
  validateRetryTriggerCombination({
    ...opts.step,
    ...(opts.step.retry === undefined && opts.retry !== undefined
      ? { retry: opts.retry }
      : {}),
  });
  return {
    kind: "map",
    id: "",
    over: opts.over,
    step: opts.step,
    ...(opts.retry !== undefined ? { retry: opts.retry } : {}),
    ...(opts.after !== undefined ? { after: opts.after } : {}),
  };
}

export interface GateOpts {
  when: Selector;
  then: string;
  else: string;
  after?: readonly string[];
}

export function gate(opts: GateOpts): GatePrimitive {
  return {
    kind: "gate",
    id: "",
    when: opts.when,
    then: opts.then,
    else: opts.else,
    ...(opts.after !== undefined ? { after: opts.after } : {}),
  };
}

export interface AwaitSignalOpts {
  name: string;
  timeout?: number;
  onTimeout?: string;
  drainBehavior?: DrainBehavior;
  after?: readonly string[];
}

export function awaitSignal(opts: AwaitSignalOpts): AwaitSignalPrimitive {
  const drainBehavior: DrainBehavior = opts.drainBehavior ?? "wait";
  return {
    kind: "awaitSignal",
    id: "",
    name: opts.name,
    drainBehavior,
    ...(opts.timeout !== undefined ? { timeout: opts.timeout } : {}),
    ...(opts.onTimeout !== undefined ? { onTimeout: opts.onTimeout } : {}),
    ...(opts.after !== undefined ? { after: opts.after } : {}),
  };
}

export interface SleepOpts {
  duration?: number;
  until?: string;
  drainBehavior?: DrainBehavior;
  after?: readonly string[];
}

export function sleep(opts: SleepOpts): SleepPrimitive {
  if (opts.duration === undefined && opts.until === undefined) {
    throw new Error("sleep requires either `duration` or `until`");
  }
  if (opts.duration !== undefined && opts.until !== undefined) {
    throw new Error("sleep accepts at most one of `duration` or `until`");
  }
  const drainBehavior: DrainBehavior = opts.drainBehavior ?? "cancel";
  return {
    kind: "sleep",
    id: "",
    drainBehavior,
    ...(opts.duration !== undefined ? { duration: opts.duration } : {}),
    ...(opts.until !== undefined ? { until: opts.until } : {}),
    ...(opts.after !== undefined ? { after: opts.after } : {}),
  };
}

export interface ChildWorkflowOpts {
  definition: WorkflowDefinition;
  input?: Selector;
  drainBehavior?: DrainBehavior;
  after?: readonly string[];
  /** See {@link StepPrimitive.onFailure}. */
  onFailure?: string;
}

export function childWorkflow(opts: ChildWorkflowOpts): ChildWorkflowPrimitive {
  // Stored on the primitive, so the value is part of the definition hash.
  // Omitting the option selects `"wait"`.
  const drainBehavior: DrainBehavior = opts.drainBehavior ?? "wait";
  return {
    kind: "childWorkflow",
    id: "",
    // Authored inline; the deploy step rewrites this to `{ ref }`.
    definition: { inline: opts.definition },
    drainBehavior,
    ...(opts.input !== undefined ? { input: opts.input } : {}),
    ...(opts.after !== undefined ? { after: opts.after } : {}),
    ...(opts.onFailure !== undefined ? { onFailure: opts.onFailure } : {}),
  };
}

export interface EscalationOpts {
  to: string;
  data?: Selector;
  after?: readonly string[];
}

export function escalation(opts: EscalationOpts): EscalationPrimitive {
  return {
    kind: "escalation",
    id: "",
    to: opts.to,
    ...(opts.data !== undefined ? { data: opts.data } : {}),
    ...(opts.after !== undefined ? { after: opts.after } : {}),
  };
}

export interface ActionOpts {
  handler: string;
  input?: Selector;
  effect?: EffectSpec;
  timeout?: number;
  drainBehavior?: DrainBehavior;
  after?: readonly string[];
  /** See {@link StepPrimitive.onFailure}. */
  onFailure?: string;
  /** See {@link ActionPrimitive.credentials}. */
  credentials?: readonly string[];
}

export function action(opts: ActionOpts): ActionPrimitive {
  const drainBehavior: DrainBehavior = opts.drainBehavior ?? "cancel";
  const credentials = opts.credentials ?? [];
  const seen = new Set<string>();
  for (const handle of credentials) {
    if (!ToolCredentialHandle.allows(handle)) {
      throw new Error(
        `action ${JSON.stringify(opts.handler)} declares credential handle ${JSON.stringify(handle)}, which does not match ${ToolCredentialHandle.expression}`,
      );
    }
    if (seen.has(handle)) {
      throw new Error(
        `action ${JSON.stringify(opts.handler)} declares credential handle ${JSON.stringify(handle)} more than once`,
      );
    }
    seen.add(handle);
  }
  // Credentials resolve only inside `perform`'s `run`, and `perform` accepts
  // only a capability the action requires. Without one, the declared handles
  // could never be used.
  if (credentials.length > 0 && (opts.effect?.requires.length ?? 0) === 0) {
    throw new Error(
      `action ${JSON.stringify(opts.handler)} declares credential handles but no effect.requires; its credentials resolve only inside perform, which needs a declared capability`,
    );
  }
  return {
    kind: "action",
    id: "",
    handler: opts.handler,
    drainBehavior,
    ...(opts.input !== undefined ? { input: opts.input } : {}),
    ...(opts.effect !== undefined ? { effect: opts.effect } : {}),
    ...(opts.timeout !== undefined ? { timeout: opts.timeout } : {}),
    ...(opts.after !== undefined ? { after: opts.after } : {}),
    ...(opts.onFailure !== undefined ? { onFailure: opts.onFailure } : {}),
    ...(credentials.length > 0 ? { credentials } : {}),
  };
}

export interface LoopOpts {
  body: WorkflowDefinition;
  while: string;
  carry: string;
  input?: Selector;
  maxIterations: number;
  onExhausted: string;
  onIterationFailure?: BodyFailurePolicy;
  drainBehavior?: DrainBehavior;
  after?: readonly string[];
}

export function loop(opts: LoopOpts): LoopPrimitive {
  if (!Number.isInteger(opts.maxIterations) || opts.maxIterations <= 0) {
    throw new Error("loop requires a positive integer maxIterations");
  }
  const drainBehavior: DrainBehavior = opts.drainBehavior ?? "cancel";
  return {
    kind: "loop",
    id: "",
    body: opts.body,
    while: opts.while,
    carry: opts.carry,
    maxIterations: opts.maxIterations,
    onExhausted: opts.onExhausted,
    drainBehavior,
    ...(opts.input !== undefined ? { input: opts.input } : {}),
    // Conditional passthrough (NOT resolved to a default like drainBehavior):
    // an absent policy must leave the field off so a default loop's inert
    // projection -- and therefore its approval hash -- is unchanged. An
    // explicit "end" stays on the object; only absence is omitted.
    ...(opts.onIterationFailure !== undefined
      ? { onIterationFailure: opts.onIterationFailure }
      : {}),
    ...(opts.after !== undefined ? { after: opts.after } : {}),
  };
}

export interface OnTriggerOpts {
  on: Trigger;
  body: WorkflowDefinition;
  drainBehavior?: DrainBehavior;
  onBodyFailure?: BodyFailurePolicy;
  after?: readonly string[];
}

export function onTrigger(opts: OnTriggerOpts): OnTriggerPrimitive {
  const drainBehavior: DrainBehavior = opts.drainBehavior ?? "wait";
  return {
    kind: "onTrigger",
    id: "",
    on: opts.on,
    // Authored inline; the deploy step rewrites this to `{ ref }`.
    body: { inline: opts.body },
    drainBehavior,
    // Conditional passthrough (NOT resolved to a default like drainBehavior):
    // an absent policy must leave the field off so a default section's inert
    // projection -- and therefore its approval hash -- is unchanged.
    ...(opts.onBodyFailure !== undefined
      ? { onBodyFailure: opts.onBodyFailure }
      : {}),
    ...(opts.after !== undefined ? { after: opts.after } : {}),
  };
}

// arktype's `Type` is referenced from this module to keep the
// definition-surface arrow types in one place; `state.schema` consumers
// import it from here.
export type StateSchema = Type;
