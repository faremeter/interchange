// Production `WorkflowRuntimeEnv.StepInvoker` adapter.
//
// The runtime body sees the runtime-env shape: a callable that takes a
// `StepInvokeRequest` and resolves to a `StepInvokeResult`. This
// adapter translates each call into:
//
//   1. Build a `BaseEnv` for the per-step agent. The caller supplies a
//      `buildEnv` callback that yields every required `BaseEnv` field
//      except `authorize`; the adapter constructs the agent's
//      `authorize` closure on top of the workflow-typed
//      `WorkflowAuthorizeFn`, embedding the per-call `AuthorizeContext`
//      so every authz call originating from the step carries the
//      `{ stepId, attempt, runId }` triple the workflow runtime owns.
//   2. Instantiate the agent via `createAgent(def, env)`. The agent
//      factory is wired through `opts.agentFactory` so tests can inject
//      a stub agent that does not require a real inference source.
//   3. Synthesize an inbound message carrying the step's resolved
//      `input` and deliver it through the agent's in-process send path
//      (`agent.send`). `agent.send` is the in-process API for driving
//      an agent without a transport; the call returns the assistant's
//      reply once the reactor's `connector.reply` lands.
//   4. Capture the reply as the step's `output`. The output shape is
//      `{ reply, turn }` so downstream consumers can either read the
//      plain-text reply or walk the full assistant turn (tool calls,
//      thinking blocks, etc.) without the step output dropping
//      structure. When the step sets `replyByMail` and the turn answers
//      mail, send the reply by mail through the step's conversation
//      before the turn returns.
//   5. Tear down the agent (close + lock release) on every exit path,
//      whether the step completed cleanly, the abort signal fired, or
//      the underlying `agent.send` rejected. After a turn that settled,
//      settle the step's conversation, when `buildEnv` returned one, and
//      hand its state change back with the result, so the runtime commits
//      the step's state with the event that records the turn. `invokeStep`
//      states which turns hand back a change and when a step fails without
//      a retry.
//
// Abort handling: when `signal.aborted` fires mid-step, the adapter
// closes the agent (which drains the send queue with
// `AgentClosedError` and releases the workdir lock) and rejects the
// step with a `DOMException("aborted", "AbortError")`. A pre-aborted
// signal short-circuits without constructing an agent.

import {
  createAgent,
  type Agent,
  type AgentDefinition,
  type AuthorizeFn,
  type BaseEnv,
  type SendOptions,
  type SendResult,
  TurnFailedError,
} from "@intx/agent";
import {
  NoActiveConnectorThreadError,
  sendConnectorReply,
  type ReplySettlement,
} from "@intx/harness";
import { getLogger } from "@intx/log";
import { createInboundMessage, extractAddrSpec, isMessageId } from "@intx/mime";
import type { InferenceEvent } from "@intx/types/inference-events";
import type {
  InboundMessage,
  Mail,
  MailPartReader,
  MessageAttachment,
} from "@intx/types/mail-transport";
import { isMail } from "@intx/types/mail-transport";
import {
  StepOutcomeCommitError,
  type AuthorizeContext,
  type StepInvokeRequest,
  type StepInvokeResult,
  type StepInvoker,
  type StepStateDelta,
  type WorkflowAuthorizeFn,
} from "@intx/workflow";

import { runBodyThenCleanup } from "../run-body-then-cleanup";
import type { StepConversation } from "./step-conversation";

const logger = getLogger(["workflow-host", "step-invoker"]);

/**
 * Per-step env contributions the caller of the adapter owns.
 *
 * The adapter constructs the agent's `authorize` closure from
 * `WorkflowAuthorizeFn` + the per-call `AuthorizeContext`; everything
 * else on `BaseEnv` is supplied here. `buildEnv` is invoked once per
 * step and may be async so callers that allocate per-step resources
 * (the per-run workdir, a store restored from the step's state) can do so
 * without a synchronous-only contract.
 */
export type StepEnvBase = Omit<BaseEnv, "authorize">;

/**
 * What `buildEnv` returns for one step invocation: the step's env, and the
 * connector conversation over the durable store the env's `storage` is
 * built over. The adapter settles `conversation` after the turn, when the
 * turn settled. It is `undefined` when the step has no durable conversation
 * state.
 */
export type StepBuild = {
  env: StepEnvBase;
  conversation: StepConversation | undefined;
};

export interface WorkflowStepInvokerOpts {
  /**
   * Workflow-level authorize callback. The adapter constructs a
   * per-step `AuthorizeFn` closure that delegates here with the
   * per-call `AuthorizeContext` already embedded, satisfying the
   * agent harness's `AuthorizeFn<unknown>` slot.
   */
  workflowAuthorize: WorkflowAuthorizeFn;
  /**
   * Build the per-step env minus `authorize`. Invoked once per step
   * invocation; the returned env's `storage`, `workdir`, and other
   * agent-runtime fields belong to that one step and are torn down
   * with the agent.
   *
   * The callback receives the `StepInvokeRequest` so it can derive
   * per-step paths (workdir under the run id, per-attempt storage
   * roots) from the workflow runtime's vocabulary.
   *
   * The adapter drives the turn through the returned conversation: the turn
   * start, the mail seed, the approval park, and the reply of a step that sets
   * `replyByMail`. After a turn that settled, it awaits the conversation's
   * `settle` and returns the state change it yields with the step's result.
   * `invokeStep` states which turns hand back a change and how a failed
   * settle fails the step.
   */
  buildEnv: (req: StepInvokeRequest) => Promise<StepBuild>;
  /**
   * Optional agent factory override. Defaults to `@intx/agent`'s
   * `createAgent`. Tests inject a stub that returns a deterministic
   * `Agent` without exercising the full reactor assembly.
   */
  agentFactory?: <EnvReq extends BaseEnv>(
    def: AgentDefinition<EnvReq>,
    env: EnvReq,
  ) => Promise<Agent>;
  /**
   * Optional observability sink for the per-step agent's event stream.
   * When supplied, the adapter subscribes the agent's `stream()` before
   * `agent.send` so the inbound `inference.start` and the per-turn /
   * tool-call events are captured, and forwards every `InferenceEvent`
   * here. The subscription is torn down with the agent on every exit
   * path, so no listener outlives the step.
   *
   * `onEvent` is a generic `(event: InferenceEvent) => void` sink: the
   * adapter neither knows nor cares where the events go (a host wires
   * it to its event-channel sender, the hub timeline, a test recorder).
   * Forwarding is best-effort observability -- a throwing sink is
   * logged and swallowed so a downstream consumer's failure cannot
   * abort the step -- but the subscription's own teardown failures
   * still surface.
   *
   * Omitting `onEvent` preserves the prior behaviour: the agent's
   * `stream()` is never consumed and no events are forwarded.
   */
  onEvent?: (event: InferenceEvent) => void;
  /**
   * Reader for the run's inbound-mail parts. When the step input is a decoded
   * `Mail`, the adapter resolves each part's `ref` to its committed bytes
   * through this reader and delivers a real `InboundMessage` (text and/or
   * attachments) to `agent.send`. When it is absent, a part whose bytes must
   * be read is refused loudly rather than silently flattened to text.
   */
  mailPartReader?: MailPartReader;
}

/**
 * Construct the production `WorkflowRuntimeEnv.StepInvoker` adapter.
 * The returned callable satisfies the runtime-env interface; the
 * workflow-typed authorize, the per-step env builder, and the agent
 * factory live in closure.
 */
export function createWorkflowStepInvoker(
  opts: WorkflowStepInvokerOpts,
): StepInvoker {
  const agentFactory = opts.agentFactory ?? createAgent;
  return async (req) => invokeStep(opts, agentFactory, req);
}

async function invokeStep(
  opts: WorkflowStepInvokerOpts,
  agentFactory: NonNullable<WorkflowStepInvokerOpts["agentFactory"]>,
  req: StepInvokeRequest,
): Promise<StepInvokeResult> {
  if (req.signal.aborted) {
    // Short-circuit the pre-aborted case before the env builder runs.
    // Building the env may allocate (workdir mkdir, a restore of the
    // step's state); skipping that work when the caller already
    // cancelled keeps the adapter from churning resources whose
    // disposer we are about to invoke anyway.
    throw abortError(req.signal);
  }

  // The agent is built, sent one message, and torn down on every exit
  // path; the result returns only once the step's conversation, when
  // `buildEnv` returned one, has settled, and carries its state change.
  const { agent, conversation } = await buildStepAgent(opts, agentFactory, req);

  // Subscribe the agent's event stream BEFORE `agent.send` so the
  // inbound `inference.start` and the per-turn / tool-call events are
  // captured -- a subscription attached after send would miss the
  // events emitted while the reactor processes the synthesized inbound
  // message. The forwarder runs only when the caller supplied an
  // `onEvent` sink; absent a sink the agent's `stream()` is never
  // consumed (stub agents whose `stream()` throws stay untouched).
  //
  // `message.received` is the single intentional exclusion: it is an
  // assembly-internal dequeue signal, and the hub-facing audit chain
  // expresses per-turn work through the `reactor.turn.started` /
  // `reactor.turn.ended` events instead. The filter is an
  // allowlist-of-everything-except, so new `InferenceEvent` members
  // flow through by default.
  const eventForward = subscribeAgentEvents(agent, opts.onEvent);

  // `agent.close()` is the wrapAgentClose-wrapped close: it runs the
  // agent's own close (idempotent -- releases the workdir lock and tears
  // down stream consumers) and then the plugin/tool-bundle disposers,
  // which now reject the close if a disposer (e.g. the LSP subprocess
  // kill) fails. Route the close through runBodyThenCleanup so a disposer
  // failure surfaces on a clean step but never masks a step error already
  // unwinding from `sendWithAbort`. `eventForward` is drained on every
  // path -- `agent.close()` ends the forwarder's for-await loop, and it
  // never rejects (subscribeAgentEvents swallows), so awaiting it in the
  // cleanup cannot mask either error.
  //
  // The turn sends its reply, when it has one to send, in the body, before
  // the close and the settle. A crash after the send and before the runtime
  // commits the turn leaves the turn uncommitted, and the step fails without
  // running again, so a step's reply is sent at most once. The next
  // invocation of the step's place does not see the turn or its reply.
  //
  // Only a turn that settled, with output or on a park, has a state change.
  // The settle runs once `agent.close()` has returned, whether or not the close
  // succeeded: the inference loop's own close waits for its in-flight commits
  // before the tool disposers that can fail it run. The settle writes nothing.
  // It returns the change that records the turn, and the runtime commits it in
  // the same durable commit as the event that records the turn's outcome, so a
  // replacement host resumes the step where that turn left it. A turn that
  // throws, also on an abort, hands back nothing, so the next invocation of the
  // step, a retry or the next run of its place, continues from the last
  // committed turn and not from the failed turn's partial work. A turn whose
  // reply by mail was sent settles like any settled turn, and its record of the
  // send on the connector thread is in its change. The step is not retried
  // after the send, because a retry would send a second, different reply. If
  // the commit fails, the step fails without a retry, and the next invocation
  // does not see the turn: not its inbound mail and not its reply. The thread
  // continues when the recipient answers, because their References name the
  // thread. When the connector thread refuses the send (see
  // `replyFailureError`), the reply still went out, so the turn settles without
  // the thread advance and the step fails without a retry.
  //
  // A settle failure rejects the step with a `StepOutcomeCommitError`, which
  // the runtime neither retries nor routes, because the turn's work already
  // happened. A close that fails after a turn that did not fail, and a reply
  // the connector thread refused, reject the step the same way, and the
  // error carries the settled turn's change, so the runtime commits it with
  // the step's failure.
  let turnSettled = false;
  // The refused reply's failure, which the cleanup throws once the settle
  // has produced the change the failure carries.
  let replyRefused: StepOutcomeCommitError | undefined;
  let stepState: StepStateDelta | undefined;
  const result = await runBodyThenCleanup(
    async () => {
      try {
        const turnResult = await runConversationTurn(agent, req, {
          conversation,
          mailPartReader: opts.mailPartReader,
        });
        turnSettled = true;
        return turnResult;
      } catch (err) {
        // A commit of the inference loop can fail after the tools of the
        // turn ran, so a retry would run them again.
        if (err instanceof TurnFailedError && err.kind === "commit_failed") {
          throw new StepOutcomeCommitError(err, "commit");
        }
        // In a turn, only a reply that was sent and that the connector
        // thread then refused throws this error (see `replyFailureError`).
        if (!(err instanceof StepOutcomeCommitError)) throw err;
        turnSettled = true;
        replyRefused = err;
        return undefined;
      }
    },
    async () => {
      let closeFailure: { cause: unknown } | undefined;
      try {
        await agent.close();
      } catch (cause) {
        closeFailure = { cause };
      } finally {
        await eventForward;
      }
      if (closeFailure !== undefined && replyRefused !== undefined) {
        logger.error`step invoker: ${describeStep(req)}: closing the step's inference loop failed after the connector thread refused its sent reply: ${describeCause(closeFailure.cause)}`;
      }
      if (conversation !== undefined && turnSettled) {
        try {
          stepState = (await conversation.settle()) ?? undefined;
        } catch (cause) {
          // The refusal is the turn's own failure, so it surfaces, without
          // a state change.
          if (replyRefused !== undefined) {
            logger.error`step invoker: ${describeStep(req)}: settling the step's turn failed after the connector thread refused its sent reply; surfacing the refusal, settle failure: ${describeCause(cause)}`;
            throw replyRefused;
          }
          if (closeFailure !== undefined) {
            logger.error`step invoker: ${describeStep(req)}: closing the step's inference loop failed before its settle failed: ${describeCause(closeFailure.cause)}`;
          }
          throw new StepOutcomeCommitError(cause, "commit");
        }
      }
      if (replyRefused !== undefined) {
        throw new StepOutcomeCommitError(
          replyRefused.cause,
          "commit",
          stepState,
        );
      }
      // The turn's work already happened, so a retry would repeat it.
      if (closeFailure !== undefined) {
        throw new StepOutcomeCommitError(
          closeFailure.cause,
          "close",
          stepState,
        );
      }
    },
    (cause) =>
      logger.error`step invoker: ${describeStep(req)}: closing the step's inference loop or settling its turn failed while unwinding a step error; surfacing the step error, cleanup failure: ${cause instanceof Error ? cause.message : String(cause)}`,
  );
  // The cleanup throws whenever the body kept a refused reply instead of a
  // result.
  if (result === undefined) {
    throw new Error(
      `step invoker: ${describeStep(req)}: the turn returned no result`,
    );
  }
  return stepState === undefined ? result : { ...result, stepState };
}

function describeCause(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
}

function describeStep(req: StepInvokeRequest): string {
  const { runId, stepId, attempt } = req.authzContext;
  return `step ${String(stepId)} (run ${String(runId)}, attempt ${String(attempt)})`;
}

/**
 * The error a failed reply settlement fails the turn with. A reply that
 * failed before or during its send did not go out, so the turn fails with a
 * plain `Error` that the runtime can retry. A reply whose send acked but whose
 * connector thread advance failed already went out, and a retry would send it
 * again, so the turn fails with a `StepOutcomeCommitError`, which the runtime
 * neither retries nor routes. The advance fails only when the connector
 * router refuses it, which only a broken connector state causes.
 */
function replyFailureError(
  settlement: Extract<ReplySettlement, { ok: false }>,
): Error {
  const { phase, cause } = settlement;
  switch (phase) {
    case "compose":
      return new Error(
        `workflow step invoker: ${describeComposeFailure(cause)}; failing the turn`,
        { cause },
      );
    case "send":
      return new Error(
        "workflow step invoker: the step's reply by mail failed to send; failing the turn",
        { cause },
      );
    case "persist":
      return new StepOutcomeCommitError(
        new Error(
          "the step's reply by mail was sent, but advancing the connector " +
            `thread with it failed: ${cause instanceof Error ? cause.message : String(cause)}`,
          { cause },
        ),
        "commit",
      );
  }
}

function describeComposeFailure(cause: unknown): string {
  if (cause instanceof NoActiveConnectorThreadError) {
    return (
      "the step has no active connector thread, so its reply by mail " +
      "names nobody to reply to and was never sent"
    );
  }
  return "the step's reply by mail was never sent";
}

/**
 * Drive one turn of a step's agent through its connector conversation, when
 * the step has one, and return the step result.
 *
 * The turn begins a connector turn (taking the parked turn mode on an
 * `"approval"` resume), seeds a mail-derived inbound message onto the
 * connector thread, sends, and on a `"suspended"` send files the turn mode
 * under the gate. A reply turn of a step that sets `replyByMail`, on a turn
 * that answers mail, sends its reply through the conversation and returns
 * only once the send settles. Any other reply is only step output. A failed
 * settlement rejects the turn with the error `replyFailureError` picks for
 * its phase.
 */
async function runConversationTurn(
  agent: Agent,
  req: StepInvokeRequest,
  turn: {
    conversation: StepConversation | undefined;
    mailPartReader: MailPartReader | undefined;
  },
): Promise<StepInvokeResult> {
  const { conversation } = turn;
  if (conversation !== undefined) {
    await conversation.beginTurn(
      req.resume !== undefined ? { resume: req.resume.correlationId } : {},
    );
  }
  const sendResult = await sendWithAbort(agent, req, {
    mailPartReader: turn.mailPartReader,
    seedInbound:
      conversation !== undefined
        ? (message) => conversation.seedInbound(message)
        : undefined,
  });
  const stepResult = stepResultFromSend(sendResult);
  if (conversation !== undefined && sendResult.type === "suspended") {
    await conversation.parkTurn(sendResult.correlationId);
  }
  // Send this turn's reply before the step returns, so the run parks -- and
  // the supervisor consumes the inbound mail -- only after the reply reaches
  // the transport. A suspended turn has no reply to send. The send does not
  // take the abort signal: once `agent.send` resolved with a reply, the
  // reactor committed the reply turn. Fail the turn rather than return a
  // step result that claims a reply that did not settle; `replyFailureError`
  // decides whether a retry is safe.
  if (sendResult.type === "reply" && req.replyByMail) {
    if (conversation === undefined) {
      logger.warn`step invoker: ${describeStep(req)}: the step sets replyByMail, but its host gives it no conversation, so it can never reply by mail`;
    } else if (conversation.turnAnswersMail()) {
      const settlement = await sendConnectorReply(
        conversation,
        sendResult.reply,
      );
      if (!settlement.ok) throw replyFailureError(settlement);
    } else {
      logger.debug`step invoker: ${describeStep(req)}: the step sets replyByMail, but the turn answers no mail, so no reply goes out by mail`;
    }
  }
  return stepResult;
}

/**
 * Build the per-step agent: assemble the `BaseEnv`, wrap the
 * workflow-typed authorize into the agent harness's `AuthorizeFn`, and
 * instantiate the agent through the factory. Returns the agent with the
 * conversation `buildEnv` returned, which the caller settles.
 */
async function buildStepAgent(
  opts: WorkflowStepInvokerOpts,
  agentFactory: NonNullable<WorkflowStepInvokerOpts["agentFactory"]>,
  req: StepInvokeRequest,
): Promise<{ agent: Agent; conversation: StepConversation | undefined }> {
  const { env: envBase, conversation } = await opts.buildEnv(req);
  const authorize = wrapAuthorize(opts.workflowAuthorize, req.authzContext);
  const env: BaseEnv = { ...envBase, authorize };
  return { agent: await agentFactory(req.agent, env), conversation };
}

/**
 * Drive one `agent.send`, racing it against the step's abort signal.
 *
 * The message sent depends on `req.resume`. A first invocation sends the
 * synthesized `req.input` content. An approval resume sends the full
 * correlated `InboundMessage` built from `req.resume`, whose
 * `headers.interchangeCorrelationId` is correlated by the reactor with the
 * rehydrated gate and resumes the parked cycle -- no second inference cycle.
 * Because every path goes through `agent.send`, the returned `SendResult`
 * carries the reactor's full settle arm set: a cycle that parks on a gate
 * settles as `"suspended"` regardless of how the turn was delivered.
 *
 * On an abort, the in-flight send is left to settle via `agent.close()` in
 * the caller's cleanup, which aborts the reactor and drains the send queue
 * with `AgentClosedError`. The signal does not go into `agent.send`; the
 * abort attribution is the `DOMException` rejected here, and close tears the
 * agent down. A pre-send abort (the signal already aborted when the
 * executor runs) and a mid-send abort reject with the abort error so the
 * step's abort attribution wins regardless of which side settles first. A
 * reply that resolves after the abort won is dropped with a warning that
 * names its turn: it is not the step's result, and no mail sends it.
 */
async function sendWithAbort(
  agent: Agent,
  req: StepInvokeRequest,
  cfg: {
    mailPartReader: MailPartReader | undefined;
    seedInbound: ((message: InboundMessage) => Promise<void>) | undefined;
  },
): Promise<SendResult> {
  // Re-check the abort signal before building the message. `buildEnv` and
  // `agentFactory` yield to the microtask queue, and the caller can fire
  // `signal.abort()` in between. Building the message can itself yield
  // (attachment resolution), so guard here too.
  if (req.signal.aborted) throw abortError(req.signal);
  // Resolve the step input into the value `agent.send` receives. A build
  // failure (a bad resume shape, an unresolvable attachment) rejects the step.
  const { message, mailInbound } = await buildSendMessage(
    req,
    cfg.mailPartReader,
  );
  // Seed the step's connector thread from a mail-derived inbound before the
  // send, so the reply path has thread state (design §3c). Only the
  // mail branch surfaces `mailInbound`; an approval-resume inbound and a
  // synthesized string do not advance the thread. The seed is awaited so its
  // durable flush completes (or surfaces) before the reply is produced; a
  // seed failure rejects the step rather than composing an unthreaded reply.
  if (mailInbound !== null && cfg.seedInbound !== undefined) {
    await cfg.seedInbound(mailInbound);
  }
  let abortListener: (() => void) | null = null;
  // Set when the abort rejects the send while the send is in flight.
  let abortedFirst = false;
  try {
    return await new Promise<SendResult>((resolve, reject) => {
      // Re-check after the (async) message build: a mid-build abort must not
      // attach the listener to an already-aborted signal that never fires the
      // event again, or the send would hang to the runtime's step timeout.
      if (req.signal.aborted) {
        reject(abortError(req.signal));
        return;
      }
      const onAbort = (): void => {
        // The abort signal racing the send. The caller's cleanup close
        // aborts the reactor and the in-flight `agent.send` rejects
        // shortly after; reject here so the abort attribution wins
        // regardless of which side settles first.
        abortedFirst = true;
        reject(abortError(req.signal));
      };
      abortListener = onAbort;
      req.signal.addEventListener("abort", onAbort, { once: true });
      const sendOpts: SendOptions = {
        ...(req.inference !== undefined ? { inference: req.inference } : {}),
      };
      agent.send(message, sendOpts).then(
        (result) => {
          // A reply that resolves here means the reactor committed the reply
          // turn, but the step already rejected: the reply is not the step's
          // result, and a step that replies by mail does not send it. The
          // warning is the only trace of that turn's answer.
          if (abortedFirst && result.type === "reply") {
            logger.warn`step invoker: ${describeStep(req)}: dropping the reply of turn ${result.turnId}: the step was aborted before its reply settled`;
          }
          resolve(result);
        },
        (cause: unknown) => {
          reject(cause instanceof Error ? cause : new Error(String(cause)));
        },
      );
    });
  } finally {
    if (abortListener !== null) {
      req.signal.removeEventListener("abort", abortListener);
    }
  }
}

/**
 * Subscribe the per-step agent's event stream and forward every
 * `InferenceEvent` to `onEvent`. Returns a promise that settles when
 * the forwarder's loop ends -- which happens when `agent.close()`
 * terminates the stream iterator. When `onEvent` is absent the agent's
 * `stream()` is never consumed and the returned promise resolves
 * immediately, so a caller that does not want observability never
 * touches the stream (stub agents whose `stream()` throws stay
 * untouched).
 *
 * Forwarding is best-effort observability: a sink that throws is
 * logged and swallowed so a downstream consumer's failure cannot abort
 * the step. A failure of the stream iterator itself (the agent's
 * teardown surfacing through the iterator) is logged at warn.
 */
function subscribeAgentEvents(
  agent: Agent,
  onEvent: ((event: InferenceEvent) => void) | undefined,
): Promise<void> {
  if (onEvent === undefined) {
    return Promise.resolve();
  }
  const events = agent.stream();
  return (async () => {
    try {
      for await (const event of events) {
        if (event.type === "message.received") continue;
        try {
          onEvent(event);
        } catch (cause) {
          logger.error`step-invoker event sink threw forwarding ${event.type}: ${cause instanceof Error ? cause.message : String(cause)}`;
        }
      }
    } catch (cause) {
      logger.warn`step-invoker event forwarder terminated: ${cause instanceof Error ? cause.message : String(cause)}`;
    }
  })();
}

/**
 * Construct the agent harness's `AuthorizeFn` from the workflow-typed
 * callback. The returned closure ignores its third positional argument
 * (the agent layer's generic context slot, typed `unknown`) and
 * delegates to the workflow-typed authorize with the per-step
 * `AuthorizeContext` captured at closure-build time. This is the same
 * shape the in-memory `runlocal` step invoker uses; surfacing the
 * conversion here keeps the agent layer workflow-unaware.
 */
function wrapAuthorize(
  workflowAuthorize: WorkflowAuthorizeFn,
  authzContext: AuthorizeContext,
): AuthorizeFn {
  return async (resource, action) =>
    workflowAuthorize(resource, action, authzContext);
}

/**
 * Translate a settled `SendResult` into the step's `StepInvokeResult`.
 *
 * A `"reply"` outcome carries the assistant's reply and full-fidelity
 * turn, which become the step output so downstream consumers can read
 * either shape.
 *
 * A `"suspended"` outcome hands the workflow runtime the parked reactor's
 * `correlationId`: the reactor parked on a gate awaiting an external
 * decision. The runtime parks the step on the reserved signal channel for
 * that correlation and, when the decision is delivered, re-invokes with
 * `resume` so `sendWithAbort` sends the correlated inbound and drives the
 * resumed reactor to a real reply -- or, when the resumed cycle re-parks
 * on a second gate, to another `"suspended"` outcome that flows back
 * through here unchanged.
 */
function stepResultFromSend(result: SendResult): StepInvokeResult {
  if (result.type === "suspended") {
    // The reactor parks only on a tool/authz gate -- an APPROVAL -- so a
    // suspended `SendResult` MUST carry a snapshot.
    // A snapshot-less suspend (e.g. a director `caps.suspend` wired with no
    // tool definitions) is not a supported approval; classify the failure here
    // at the producer rather than emitting an ambiguous suspend that the
    // runtime would have to reject three hops downstream.
    if (result.approvalSnapshot === undefined) {
      throw new Error(
        `reactor suspended on correlation ${result.correlationId} with no ` +
          `approval snapshot; a snapshot-less suspend is not a supported ` +
          `approval park`,
      );
    }
    return {
      suspend: {
        correlationId: result.correlationId,
        kind: "approval",
        approvalSnapshot: result.approvalSnapshot,
      },
    };
  }
  return { output: { reply: result.reply, turn: result.turn } };
}

/**
 * Resolve the step input into the value `agent.send` receives. The delivery
 * depends on the resume and the input shape:
 *
 * - An approval resume: the reactor is parked mid-turn on a tool/authz gate.
 *   Build the full `InboundMessage` stamped with `resume.correlationId` so the
 *   header reaches the reactor, which correlates it with the rehydrated
 *   gate. The object form is load-bearing -- a plain string would drop the
 *   correlation id and the resumed cycle would never match. An approval
 *   decision is never a mail-derived `Mail`, so it stays on this branch.
 * - A mail-derived `Mail` on a first invocation: project its parts into a
 *   real `InboundMessage` (text and/or attachments), resolving each non-text
 *   part's bytes through the reader.
 * - Anything else (a first invocation carrying an arbitrary step value):
 *   synthesize plain text; `agent.send` stamps its own synthetic addressing.
 */
async function buildSendMessage(
  req: StepInvokeRequest,
  mailPartReader: MailPartReader | undefined,
): Promise<{
  message: string | InboundMessage;
  mailInbound: InboundMessage | null;
}> {
  if (req.resume !== undefined) {
    return {
      message: createInboundMessage({
        from: "signal@local",
        to: "agent@local",
        content: synthesizeInputContent(req.resume.decision),
        interchangeType: "conversation.message",
        correlationId: req.resume.correlationId,
      }),
      mailInbound: null,
    };
  }
  // A step whose input is a decoded `Mail` is projected into the agent's
  // inbound message; the strict `isMail` guard keeps an arbitrary step value
  // from matching. This is the one branch that carries real threading headers,
  // so `mailInbound` surfaces the message for the connector seed.
  if (isMail(req.input)) {
    const message = await buildInboundMessageFromMail(
      req.input,
      mailPartReader,
    );
    return { message, mailInbound: message };
  }
  return { message: synthesizeInputContent(req.input), mailInbound: null };
}

function usableAddr(raw: string | undefined): string | undefined {
  if (raw === undefined) return undefined;
  try {
    return extractAddrSpec(raw);
  } catch {
    return undefined;
  }
}

/**
 * The hub routes on an out-of-band agent address, never on `To`, so an entry
 * this projection cannot resolve is dropped rather than treated as a fault.
 */
function usableAddrs(raw: string[]): string[] {
  const resolved: string[] = [];
  for (const entry of raw) {
    const addr = usableAddr(entry);
    if (addr !== undefined) resolved.push(addr);
  }
  return resolved;
}

/**
 * Project a decoded `Mail` into the agent's `InboundMessage`. Text parts become
 * the conversation body; every other part becomes an attachment the reactor
 * turns into a media / document content block. Part bytes are resolved through
 * the reader; a text part small enough to have inlined `text` skips the read.
 * The real sender / recipient headers are carried through so the agent frames
 * the turn with the actual `From:` rather than a synthetic address, and the
 * mail's authenticated sender rides along for the connector router. The decoded
 * `Message-ID` and, when present, `In-Reply-To` / `References` ride through too,
 * so the delivered message keeps its place in the conversation thread rather
 * than being stamped with a fresh synthesized id. Content is omitted when empty
 * -- `createInboundMessage` rejects an empty string, and an attachments-only
 * message is valid.
 *
 * The reader is required only when a part's bytes must actually be read (a
 * non-text part, or a text part too large to have inlined its `text`). A
 * text-only mail whose parts all inlined still delivers without one; a part
 * that needs bytes with no reader is refused loudly rather than silently
 * dropped.
 */
async function buildInboundMessageFromMail(
  mail: Mail,
  mailPartReader: MailPartReader | undefined,
): Promise<InboundMessage> {
  const noReader = (): Error =>
    new Error(
      "workflow step invoker: a mail part's bytes must be read but the step has no mail-part reader wired; inbound parts are not supported for this step",
    );
  const textPieces: string[] = [];
  const attachments: MessageAttachment[] = [];
  for (const part of mail.parts) {
    // A part is conversation body only when it is inline plain text. An
    // attachment-disposition part (even a text/* one, e.g. an attached .txt),
    // and any non-plain-text part (a text/html alternative, an image, an
    // application/* payload), is delivered as an attachment so its bytes and
    // filename survive rather than being folded into the turn.
    const isBody =
      part.disposition !== "attachment" && part.contentType === "text/plain";
    if (isBody) {
      if (part.text !== undefined) {
        textPieces.push(part.text);
        continue;
      }
      if (mailPartReader === undefined) throw noReader();
      textPieces.push(
        new TextDecoder("utf-8", { fatal: false }).decode(
          await mailPartReader.read(part.ref),
        ),
      );
      continue;
    }
    if (mailPartReader === undefined) throw noReader();
    attachments.push({
      name: part.filename ?? part.contentType,
      contentType: part.contentType,
      data: await mailPartReader.read(part.ref),
    });
  }
  const content = textPieces.join("\n").trim();
  // Forward the mail's Message-ID / In-Reply-To / References for threading, but
  // only the well-formed RFC 2822 identifiers. Inbound mail can carry a
  // headerless-derived (sha256) or malformed Message-Id -- a valid claim-check
  // key but not a valid identifier -- and passing it to createInboundMessage
  // would throw and fail the step. When the messageId is omitted here,
  // createInboundMessage synthesizes a valid one; such mail cannot thread.
  const validReferences = mail.headers.references?.filter(isMessageId) ?? [];
  const from = usableAddr(mail.headers.from);
  const cc = usableAddrs(mail.headers.cc ?? []);
  // No `correlationId` option: a sender's `Interchange-Correlation-ID` is
  // deliberately not forwarded, because resolving one clears a parked gate.
  const message = createInboundMessage({
    ...(from !== undefined ? { from } : {}),
    to: usableAddrs(mail.headers.to),
    ...(cc.length > 0 ? { cc } : {}),
    ...(mail.headers.subject !== undefined
      ? { subject: mail.headers.subject }
      : {}),
    ...(mail.headers.messageId !== undefined &&
    isMessageId(mail.headers.messageId)
      ? { messageId: mail.headers.messageId }
      : {}),
    ...(mail.headers.inReplyTo !== undefined &&
    isMessageId(mail.headers.inReplyTo)
      ? { inReplyTo: mail.headers.inReplyTo }
      : {}),
    ...(validReferences.length > 0 ? { references: validReferences } : {}),
    ...(content.length > 0 ? { content } : {}),
    ...(attachments.length > 0 ? { attachments } : {}),
    interchangeType: "conversation.message",
  });
  return mail.authenticatedSender !== undefined
    ? { ...message, authenticatedSender: mail.authenticatedSender }
    : message;
}

/**
 * Encode the step's resolved `input` as the synthetic inbound message
 * content. The workflow runtime resolves `input` from the step's input
 * selector and hands it to the invoker as `unknown`; `agent.send`
 * expects a string or an `InboundMessage`. JSON-stringify covers the
 * common case (objects, arrays, primitives) and round-trips through
 * the agent's synthetic mail boundary verbatim.
 *
 * Inputs that JSON.stringify cannot serialize (functions, symbols, raw
 * `undefined`) are surfaced as a thrown error rather than a silent
 * `"undefined"` string -- step outputs that depend on the input shape
 * deserve a loud failure if the workflow-defined selector produced a
 * non-serializable value.
 */
function synthesizeInputContent(input: unknown): string {
  if (typeof input === "string") return input;
  const encoded = JSON.stringify(input);
  if (encoded === undefined) {
    throw new Error(
      `workflow step invoker: input of typeof ${typeof input} is not JSON-serializable; the step's input selector must resolve to a serializable value`,
    );
  }
  return encoded;
}

/**
 * Construct the rejection used when `signal.aborted` short-circuits or
 * fires mid-step. Mirrors the DOMException-shaped abort errors the
 * inference harness emits so consumers can `instanceof DOMException` /
 * `name === "AbortError"` against a stable shape across the runtime.
 */
function abortError(signal: AbortSignal): Error {
  const reason = signal.reason;
  if (reason instanceof Error) return reason;
  return new DOMException("aborted", "AbortError");
}
