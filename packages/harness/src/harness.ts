// @intx/harness composition layer.
//
// The harness imports `@intx/agent` and composes a mail-transport
// surface on top of `createAgent(def, env)`. The reactor is wrapped
// exactly once -- inside the agent harness in `@intx/agent`. This
// module owns transport subscription, the connector router and its
// state persistence, the INBOX watch loop, and the outbound side of
// `connector.reply` events.
//
// What this module does *not* own: reactor wrapping, audit accumulation
// or flushing, source-registry hot-swap. Those live in `@intx/agent`
// and are reached via `agent.deliver`, `agent.setSource`, and
// `agent.stream()` respectively.

import {
  createAgent,
  defineTool,
  type Agent,
  type AgentDefinition,
  type AnnotatedToolFactory,
  type BaseEnv,
  type ToolBundle,
  type ToolDeclaration,
} from "@intx/agent";
import { getLogger } from "@intx/log";
import type { BlobReader } from "@intx/types/blob-reader";
import type {
  ConnectorThreadState,
  ContextStore,
  TurnReplyTargets,
  TurnReplyTargetStore,
} from "@intx/types/context-store";
import type {
  InboundMessage,
  MessageRef,
  MessageTransport,
} from "@intx/types/mail-transport";
import type { InferenceSource } from "@intx/types/inference-config";
import type { PersistedPendingOperation } from "@intx/types/reactor";

import {
  createConnectorRouter,
  type ConnectorRouter,
  type RouteDecision,
} from "./connector-router";
import { driveConnectorReplies, type ReplySendFailure } from "./reply-drain";

const logger = getLogger(["interchange", "harness"]);

/**
 * Interchange keyword flag the INBOX watch puts on a message whose
 * `transport.fetchFull` threw. The message stays in the INBOX rather than being
 * consumed, because part of what makes a fetch throw is an envelope the sender
 * chose and the rest is local (a uid a concurrent expunge removed, a faulting
 * read), so deleting on it would put a peer in charge of whether its own mail
 * survives.
 *
 * The keyword is what keeps the watch from attempting the same uid again in the
 * run that flagged it, on the premise that a transport delivers a second
 * arrival event for a uid already resident in the mailbox -- which no transport
 * here does. Nothing in this package re-attempts a flagged message either, so
 * the flag preserves the mail and surfaces it to a search for
 * `hasFlags: [MAIL_FETCH_FAILED_FLAG]`, but gives it no path back to delivery.
 */
export const MAIL_FETCH_FAILED_FLAG = "$FetchFailed";

const SEEN_FLAG = "\\Seen";

/**
 * Env extension the composition layer requires beyond `BaseEnv`. Tools
 * shipped by this package declare the matching `requires` so
 * `validateEnv` can blame either at the env entry point.
 *
 * The harness delivers each INBOX message under a turn id of its own and
 * binds that turn's reply target in the connector router when it routes
 * the message: the thread reply for start or continue mail, the sender's
 * own reply for passthrough mail. Each `connector.reply` goes to the target
 * of its turn, so mail that arrives later does not redirect it. A reply
 * whose turn has no target -- a message the router rejected -- is dropped
 * and logged as a warning. Nothing failed, so `onReplySendFailed` does not
 * hear of it. `storage` keeps the targets with the connector state, so a
 * turn parked on an approval gate answers its own message when it resumes
 * after a restart. A thread restored from disk is answered only by a turn
 * that thread mail starts, or by such a parked turn.
 *
 * `onReplySendFailed` is invoked when the reply drain catches a failure
 * from `connectorRouter.composeTurnReply`, `transport.send`, or
 * `connectorRouter.onTurnReplySent` for an outbound `connector.reply`. It
 * gets the failed phase and its cause. A `compose` or `send` failure
 * drops the reply, so a retry of that reply is safe. A `persist` failure
 * comes after the send acked: the reply already went out, and a retry
 * sends it a second time. The callback is the only programmatic surface
 * a caller has to observe such a failure.
 *
 * The callback may be synchronous or async; the reply drain awaits its
 * resolution so an async callback's rejection is observed (and logged)
 * rather than surfacing as an unhandled promise rejection.
 *
 * `onReplyDrainTerminated` is invoked when the reply drain's `for await`
 * loop exits abnormally -- the only documented case is a
 * `StreamBackpressureError` thrown by the agent's event stream when the
 * drain's per-consumer buffer overruns `streamBufferMax`. After this
 * fires the harness is no longer forwarding `connector.reply` events to
 * the transport: in-process `agent.send()` callers still resolve, but
 * outbound replies are silently dropped, and no reply target is released,
 * until `close()`. Production
 * deployments that need to alert on this failure mode subscribe via
 * this callback; the harness only emits a `logger.warn` otherwise. The
 * callback may be synchronous or async and is awaited the same way
 * `onReplySendFailed` is, so an async rejection is observed (and
 * logged) rather than escaping as an unhandled rejection.
 */
export interface MailEnv extends BaseEnv {
  storage: ContextStore & TurnReplyTargetStore;
  transport: MessageTransport;
  address: string;
  onConnectorStateChanged?: (state: ConnectorThreadState | null) => void;
  onReplySendFailed?: (failure: ReplySendFailure) => void | Promise<void>;
  onReplyDrainTerminated?: (cause: unknown) => void | Promise<void>;
}

/**
 * Narrowed public surface returned by `createHarness`. `close` is the
 * only direct surface; everything else is a pass-through to the
 * underlying agent. Mail reaches the agent only through the INBOX, so the
 * surface has no way to deliver a message. `stream` is exposed so
 * observability consumers can subscribe to the reactor's event stream
 * without having to grab the agent reference.
 */
export interface Harness {
  close(): Promise<void>;
  setSource(source: InferenceSource): void;
  stream: Agent["stream"];
  readonly blobReader: BlobReader;
}

/**
 * Bind `message`'s reply target to `turnId` in the connector router, then
 * deliver the message to the agent under that turn. A delivery that throws
 * releases the target, so no record outlives a turn that never started, and
 * the throw reaches the caller. The thread state the bind applied stays:
 * the delivery throws only once the agent has closed, and a closed harness
 * routes no more mail.
 *
 * Exported for the regression test in this package; no external consumer
 * should call it.
 */
export function bindAndDeliver(
  router: Pick<ConnectorRouter, "bindTurn" | "releaseTurn">,
  agent: Pick<Agent, "deliver">,
  message: InboundMessage,
  decision: RouteDecision,
  turnId: string,
): void {
  router.bindTurn(turnId, decision);
  try {
    agent.deliver(message, { turnId });
  } catch (cause) {
    router.releaseTurn(turnId);
    throw cause;
  }
}

/**
 * Mail-tool factory shape. The `createMailTools` constructor in
 * `@intx/tools-mail` builds a runner from a transport-bearing
 * capability set; the harness wraps that into a single `defineTool`
 * bundle whose `requires` names the env keys the wrapper touches.
 *
 * Callers (e.g. the sidecar) supply the wrapper as a tool factory on
 * their `AgentDefinition`. `createHarness` does not synthesize it
 * internally -- the caller is the layer that knows which mail-tool
 * implementation to use.
 */
export type MailToolWrapper = (
  transport: MessageTransport,
) => Omit<ToolBundle, "dispose">;

/**
 * Build the `load` / `writeMetadata` overrides the harness layers onto
 * `env.storage`. Extracted from `createHarness` so the dirty-bit gating
 * on `load()` is directly testable -- the production path constructs
 * the overrides inline with the same arguments.
 *
 * The `isInMemoryStateAuthoritative` callback is read on every `load`
 * invocation. The harness sets the bit from the router's
 * `onStateChanged` callback so the gate flips on the same tick the router
 * produces its first state change; subsequent loads (whether driven by
 * reactor recovery, mid-cycle, or anywhere else) leave the router's
 * in-memory snapshot intact rather than blanking it with a stale disk
 * value.
 *
 * The first `load` also restores the turn reply targets, after the
 * connector state, and keeps only the targets of turns that the restart
 * resumes. A later `load` restores no targets: the router's targets are
 * then live. `writeMetadata` buffers the router's targets with its
 * snapshot.
 *
 * `onLoadSettled` is called when each `load` settles, after its restore and
 * also when the delegate's load rejects. The harness routes no INBOX mail
 * before the first call: the reactor loads asynchronously at startup, and a
 * message bound before that load would set the bit, which suppresses the
 * restore. The router throws when it restores targets while a turn has
 * one, so a message bound before the first load fails that load.
 *
 * Exported for the regression test in this package; no external
 * consumer should call it. The helper is tightly coupled to the
 * dirty-bit gating semantics that live in this module, and a separate
 * testing entry-point would buy bundler ceremony for a boundary
 * TypeScript cannot enforce. The docstring "internal" marker is the
 * contract.
 */
export function createWrappedStorageOverrides(
  baseStorage: ContextStore & TurnReplyTargetStore,
  connectorRouter: ReturnType<typeof createConnectorRouter>,
  isInMemoryStateAuthoritative: () => boolean,
  onLoadSettled: () => void,
): Pick<ContextStore, "load" | "writeMetadata"> {
  let targetsRestored = false;
  return {
    async load(signal) {
      try {
        const restoreTargets = !targetsRestored;
        targetsRestored = true;
        const loaded = await baseStorage.load(signal);
        const targets = restoreTargets
          ? await baseStorage.loadTurnReplyTargets(signal)
          : undefined;
        if (!isInMemoryStateAuthoritative()) {
          connectorRouter.restore(loaded.connectorState);
        }
        if (targets !== undefined) {
          connectorRouter.restoreTurnReplyTargets(
            resumedTurnTargets(targets, loaded.pendingOperations),
          );
        }
        return loaded;
      } finally {
        onLoadSettled();
      }
    },
    async writeMetadata(metadata, signal) {
      baseStorage.setConnectorState(connectorRouter.snapshot());
      baseStorage.setTurnReplyTargets(connectorRouter.turnReplyTargets());
      return baseStorage.writeMetadata(metadata, signal);
    },
  };
}

// The targets of the turns that a restart resumes. The reactor resumes a
// turn only through a gated pending operation, and counts an operation
// persisted without `gated` as gated. An operation persisted without a turn
// id resumes under a legacy turn id that the harness never binds, so it
// keeps no target. Any other target belongs to a turn that can no longer
// reply.
function resumedTurnTargets(
  targets: TurnReplyTargets,
  pendingOperations: readonly PersistedPendingOperation[],
): TurnReplyTargets {
  const resumed: TurnReplyTargets = {};
  for (const op of pendingOperations) {
    if (op.turnId === undefined || op.gated === false) continue;
    // The targets come from a file, so a turn id such as `toString` must
    // not find an inherited property.
    if (!Object.hasOwn(targets, op.turnId)) continue;
    const target = targets[op.turnId];
    if (target !== undefined) resumed[op.turnId] = target;
  }
  return resumed;
}

/**
 * Construct an `AnnotatedToolFactory` for a mail-tool bundle. The
 * factory binds `transport` from env at construction time and produces
 * a bundle whose lifetime is tied to the agent. Disposal of the
 * underlying mail tools is the caller's responsibility (the env is the
 * agent's dependency contract; the caller owns what it puts in env);
 * the agent itself does not call bundle disposers (see the
 * `ToolBundle` contract in `@intx/agent`). Callers that need to
 * dispose mail tools on shutdown retain a reference to the underlying
 * `MailToolWrapper`'s output and invoke its `dispose` directly --
 * routing disposal through the bundle the agent receives would still
 * not fire since the agent never holds it.
 *
 * The `requires: ["transport", "address"]` declaration captures the
 * env-key surface of the entire mail composition path -- the factory
 * body reads `transport`, and `createHarness` (which the caller pairs
 * this factory with) reads `env.address` to label rejected-message
 * log records identifying which agent's router refused the message.
 * No routing decision keys off `env.address` -- the connector router
 * routes on per-message thread state, not on the agent's own
 * address -- so the field is observability-only. It still belongs in
 * `requires` because the harness's log record assumes the field is
 * populated; declaring it here lets the agent's `validateEnv` blame a
 * missing `address` at construction time rather than letting the
 * watch loop discover it under operational load. Callers that hand-
 * build a `defineTool` factory for a different mail-tool runner must
 * remember to surface `address` on their own `requires` if their
 * `createHarness` consumes it -- the agent has no way to deduce
 * composition-layer env requirements from a factory body that does
 * not itself read the field.
 *
 * The `requires` set is fixed at the two keys above by design; this
 * helper is not the extension point for mail-tool runners that need
 * additional env keys. A mail tool that wants to read (say) a tenant
 * identifier from env should drop down to `defineTool` directly,
 * declare its own `requires` with the full surface, and call the
 * underlying mail-tool constructor inside that factory. Folding an
 * additional `requires` parameter into `defineMailTools` would push
 * the "what does the harness need vs. what does the tool runner
 * need" partition onto the caller, which is exactly the partition
 * this helper exists to hide.
 *
 * `definitions` is the static declaration `defineTool` requires: the
 * tool names this factory contributes, enumerable without invoking the
 * wrapper. The caller supplies it because the wrapper binds `transport`
 * from env and cannot run at declaration time; the caller already holds
 * the mail-tool runner whose `definitions` name the same tools.
 */
export function defineMailTools(
  wrapper: MailToolWrapper,
  definitions: readonly ToolDeclaration[],
): AnnotatedToolFactory<MailEnv> {
  return defineTool<MailEnv>({
    id: "@intx/harness/mail",
    requires: ["transport", "address"],
    definitions,
    factory: (env) => {
      const bundle = wrapper(env.transport);
      return {
        definitions: bundle.definitions,
        run: (call, signal) => bundle.run(call, signal),
      };
    },
  });
}

/**
 * Construct a composition-layer agent: the underlying agent wrapped
 * with connector-state-aware storage, transport subscription, INBOX
 * watch, and connector-reply forwarding.
 *
 * The reactor is wrapped exactly once -- inside `createAgent`.
 * `createHarness` augments env.storage with connector-state and turn
 * reply-target load/save
 * and subscribes to the agent's event stream to intercept
 * `connector.reply` events for outbound transport sends.
 */
export async function createHarness<EnvReq extends MailEnv>(
  def: AgentDefinition<EnvReq>,
  env: EnvReq,
): Promise<Harness> {
  const transport = env.transport;

  // The wrappedStorage's load() needs to know whether the router's
  // in-memory state is "fresher" than disk. The dirty bit flips on the
  // first state change emitted by the router (the first load's restore of
  // a thread from disk, bindTurn() of start or continue mail in the watch
  // loop, or onTurnReplySent() when a turn's sent reply moves the thread
  // parent) and never flips back. Once dirty,
  // the wrappedStorage refuses to restore from disk -- the router's
  // in-memory state is authoritative.
  //
  // The wrappedStorage subscribes to the router's onStateChanged so the
  // dirty bit is set the same tick bindTurn() runs, even if a
  // contextStore.load() races behind it.
  let inMemoryStateAuthoritative = false;
  const userOnStateChanged = env.onConnectorStateChanged;
  const connectorRouter = createConnectorRouter({
    ownAddress: env.address,
    onStateChanged: (state) => {
      inMemoryStateAuthoritative = true;
      if (userOnStateChanged !== undefined) userOnStateChanged(state);
    },
  });

  // Wrap env.storage. The first load() restores connector state from
  // disk only if no router state change has happened yet -- once one
  // makes the router's state authoritative, subsequent loads return
  // the store's payload unchanged and leave the in-memory state
  // intact.
  //
  // The router's in-memory state diverges from disk between bindTurn()
  // (in the watch callback) and the next writeMetadata (at the
  // reactor's per-cycle checkpoint). A load() landing in that window
  // must not clobber the in-memory state with the stale disk value --
  // doing so would put the thread back to its pre-delivery state, so the
  // next message would route against the wrong thread.
  //
  // The wrapper is implemented as a Proxy over env.storage so adding a
  // new method to ContextStore does not require touching the harness:
  // any method not named in `overrides` forwards to env.storage with
  // its `this` bound to env.storage. The two overrides intercept
  // load (cold-boot restore) and writeMetadata (flush router snapshot
  // before delegate). The INBOX watch routes no mail until the first
  // load settles: the reactor loads asynchronously at startup, and a
  // message bound before that load would set the dirty bit and suppress
  // the restore. `setConnectorState` is left to the default
  // Proxy fall-through path since the harness adds no behaviour beyond
  // delegation there.
  const firstLoad = Promise.withResolvers<undefined>();
  const overrides = createWrappedStorageOverrides(
    env.storage,
    connectorRouter,
    () => inMemoryStateAuthoritative,
    () => {
      firstLoad.resolve(undefined);
    },
  );

  const wrappedStorage: ContextStore = new Proxy(env.storage, {
    get(target, prop, _receiver) {
      if (prop === "load") return overrides.load;
      if (prop === "writeMetadata") return overrides.writeMetadata;
      const value = Reflect.get(target, prop, target);
      // Bind methods to the underlying store so isogit-style
      // closure-captured state and prototype-bound this both resolve
      // against the real store, not the proxy.
      return typeof value === "function" ? value.bind(target) : value;
    },
  });

  const agentEnv = { ...env, storage: wrappedStorage };

  const agent = await createAgent(def, agentEnv);

  // From here through the final `return`, the agent is constructed
  // and the workdir lock is held. Anything that throws -- the
  // `driveConnectorReplies` setup, `transport.watch()` rejecting,
  // a throw from the watch callback's registration -- has
  // to release the lock by closing the agent before re-raising; the
  // caller never sees the agent and cannot do it themselves.
  // `createAgent` covers its own internal failure paths via its
  // `succeeded`/`finally` shape; this is the matching coverage for
  // the harness's own construction tail.
  let harnessSucceeded = false;
  try {
    // Background drain of the agent's event stream. Intercepts
    // `connector.reply` to send the reply via transport; everything
    // else flows past unobserved. Other consumers can subscribe to the
    // exposed `stream()` method to see the same events.
    //
    // The `driveConnectorReplies` helper owns the loop: reply
    // serialization (a second reply waits for the first's receipt to
    // advance the router before composing its own), per-reply failure
    // surfacing to `onReplySendFailed`, and abnormal-termination
    // surfacing to `onReplyDrainTerminated`.
    const replyDrain = driveConnectorReplies({
      stream: agent.stream(),
      turns: connectorRouter,
      send: (message) => transport.send(message),
      ...(env.onReplySendFailed !== undefined
        ? { onSendFailed: env.onReplySendFailed }
        : {}),
      ...(env.onReplyDrainTerminated !== undefined
        ? { onTerminated: env.onReplyDrainTerminated }
        : {}),
    });

    // A failure here is logged and swallowed: the router has already bound
    // the message's turn and `agent.deliver` has accepted the message, so
    // re-raising would unwind a half-applied delivery. A redelivery shows the
    // director a duplicate `message.received`.
    async function consumeFromInbox(ref: MessageRef): Promise<void> {
      try {
        await transport.setFlags(ref, ["\\Deleted"]);
        await transport.expunge("INBOX");
      } catch (cause) {
        logger.warn`Failed to consume message uid=${ref.uid} from INBOX: ${cause}`;
      }
    }

    // Mail the harness delivers and leaves in the INBOX is marked `\Seen`,
    // as an IMAP reader marks what it has read, so a later arrival event
    // for the same uid does not deliver it, and answer it, a second time. The
    // watch reads the mark from the fetched message's flags. A
    // failure is logged and swallowed for the reason `consumeFromInbox`
    // gives.
    async function markSeen(ref: MessageRef): Promise<void> {
      try {
        await transport.setFlags(ref, [SEEN_FLAG]);
      } catch (cause) {
        logger.warn`Failed to mark message uid=${ref.uid} ${SEEN_FLAG} in INBOX: ${cause}`;
      }
    }

    // Whether an earlier attempt on this uid already failed its fetch and
    // said so on the message. The transport is asked rather than an
    // in-process uid set because that is where the record lives: on the
    // message, which outlives the process that wrote it. That record is
    // what a search on `MAIL_FETCH_FAILED_FLAG` surfaces to an operator.
    async function fetchAlreadyFailed(ref: MessageRef): Promise<boolean> {
      const flagged = await transport.search("INBOX", {
        hasFlags: [MAIL_FETCH_FAILED_FLAG],
      });
      return flagged.some((candidate) => candidate.uid === ref.uid);
    }

    // A flag write that fails leaves the message unflagged, so a later
    // arrival event for the same uid attempts the fetch again. That is the
    // safe direction to fail in: the message is still in the INBOX, and the
    // attempt that comes after a transient fault may well deliver it.
    async function markFetchFailed(ref: MessageRef): Promise<void> {
      try {
        await transport.setFlags(ref, [MAIL_FETCH_FAILED_FLAG]);
      } catch (cause) {
        logger.warn`Failed to flag unfetchable message uid=${ref.uid} in INBOX: ${cause}`;
      }
    }

    // INBOX watch loop. The transport registers the callback before its
    // promise resolves, so a message that arrives during acceptance is
    // not missed. A refusal rejects inside this try, and the finally
    // closes the agent.
    let stopped = false;
    // The uids an arrival event is handling now. The `\Seen` mark stops an
    // arrival event that comes after a message was delivered; this set stops
    // one that overlaps the event still handling the same uid, before that
    // event has delivered and marked the message.
    const handling = new Set<number>();
    const unsubscribe = await transport.watch("INBOX", (event) => {
      if (stopped) return;
      if (event.type !== "exists") return;
      if (handling.has(event.uid)) {
        logger.debug`Skipping arrival event for uid=${event.uid}: another arrival event is handling it`;
        return;
      }
      handling.add(event.uid);

      const ref = { uid: event.uid, mailbox: "INBOX" };

      void (async () => {
        try {
          if (await fetchAlreadyFailed(ref)) {
            // An earlier attempt on this uid failed and said so on the
            // message. Part of what makes a fetch fail is permanent, and the
            // watch cannot tell that part from the rest, so it leaves the
            // message flagged in the INBOX and delivers nothing.
            logger.debug`Skipping message uid=${event.uid}: an earlier fetch failed and flagged it ${MAIL_FETCH_FAILED_FLAG}`;
            return;
          }
          if (stopped) return;

          let message: InboundMessage;
          try {
            message = await transport.fetchFull(ref);
          } catch (cause) {
            // What reaches here is not only a message the transport could not
            // assemble. The same throw covers a uid a concurrent expunge
            // already removed, where there is nothing left to consume, and a
            // faulting read of sound bytes, where a later attempt could still
            // succeed. Only the assembly case is input a peer chooses, and
            // consuming on it would let a peer delete its own mail out of the
            // INBOX by malforming one header -- so the message is flagged and
            // left where it is. Inventing the flags and signature status the
            // transport never read would vouch for a message it did not, so
            // the message is not delivered either.
            logger.error`Failed to fetch message uid=${event.uid}; flagging it ${MAIL_FETCH_FAILED_FLAG} and leaving it in the INBOX: ${cause}`;
            if (stopped) return;
            await markFetchFailed(ref);
            return;
          }
          if (message.flags.includes(SEEN_FLAG)) {
            logger.debug`Skipping message uid=${event.uid}: it is already marked ${SEEN_FLAG} (read)`;
            return;
          }

          await firstLoad.promise;
          if (stopped) return;

          // One turn answers this message. Its id binds the message's reply
          // target in the router, and the reply drain composes the turn's
          // replies from that target.
          const turnId = crypto.randomUUID();
          let decision: RouteDecision;
          try {
            decision = connectorRouter.route(message);
          } catch (cause) {
            // A router-rejected message (malformed headers, parse error
            // inside the router, etc.) is still surfaced to the agent
            // as an inbound `message.received`. The agent's director
            // decides what the message means and how to respond;
            // dropping it on the floor here would hide messages the
            // operator may want to see. The router's state is *not*
            // advanced and no reply target is bound, so the reply drain
            // drops a reply of this turn and logs it under the same id.
            logger.warn`Connector router rejected message uid=${message.ref.uid} for agent ${env.address}; turn ${turnId} has no reply target: ${cause instanceof Error ? cause.message : String(cause)}`;
            agent.deliver(message, { turnId });
            await markSeen(message.ref);
            return;
          }

          // `route` and `bindTurn` run with no await between them, so the
          // decision applies to the state it was made against.
          bindAndDeliver(connectorRouter, agent, message, decision, turnId);

          // A passthrough message does not join the thread, so it stays in
          // the INBOX, marked as read.
          if (decision.kind === "passthrough") {
            await markSeen(message.ref);
            return;
          }
          await consumeFromInbox(message.ref);
        } catch (cause) {
          // `agent.deliver` throws `AgentClosedError` synchronously when
          // called after the agent has closed. The `if (stopped) return`
          // guards above narrow the race window but cannot close it: a
          // `close()` call landing between the guard and the synchronous
          // throw still surfaces the rejection here. The fetched message
          // is dropped; close() is in progress and the harness is
          // tearing down, so the loss is expected. Without this catch
          // the rejection would escape the void-IIFE as an unhandled
          // promise rejection on the event loop.
          if (cause instanceof Error && cause.name === "AgentClosedError") {
            logger.warn`INBOX watch dropped uid=${event.uid} because the agent closed mid-delivery`;
            return;
          }
          logger.error`INBOX watch failed for uid=${event.uid}: ${cause}`;
        } finally {
          handling.delete(event.uid);
        }
      })();
    });

    async function close(): Promise<void> {
      if (stopped) return;
      stopped = true;
      unsubscribe();
      replyDrain.stop();
      await agent.close();
      // The reply-drain loop exits once the underlying stream closes
      // (close() above terminates streamConsumers). Awaiting here makes
      // close idempotent and lets callers rely on a settled state.
      await replyDrain.done;
    }

    const harness: Harness = {
      close,
      setSource: (source) => agent.setSource(source),
      stream: () => agent.stream(),
      blobReader: agent.blobReader,
    };
    harnessSucceeded = true;
    return harness;
  } finally {
    if (!harnessSucceeded) {
      // Close the agent without waiting on its shutdown timeout so a
      // throw after `createAgent` does not stall the
      // caller's failure path. The `.catch` swallows any rejection
      // from the close: the caller is already receiving the original
      // throw, and a noisier-than-original close failure here would
      // mask it.
      void agent.close().catch(() => {
        // Swallow per the comment above.
      });
    }
  }
}
