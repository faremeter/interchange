// Boots the workflow child from its parsed spawn env and channels, on any
// host. `runWorkflowChildFromProcessEnv` is the Node process host's wrapper;
// a host without a process parses its env the same way and passes its own
// channels and closure opener.

import { generateKeyPair } from "@intx/crypto";
import { hexEncode } from "@intx/types/hex";
import type { MailSigner } from "@intx/types/mail-signer";
import type { WorkflowDefinition } from "@intx/workflow";

import type { SpawnTimeEnv } from "./env-bootstrap";
import {
  runWorkflowChildUnclaimed,
  stopHostScheduler,
  withRealmChildClaim,
  type RunWorkflowChildBindings,
  type RunWorkflowChildResult,
} from "./run-child";
import {
  createChildSubstrateWriteBridge,
  type ChildSubstrateWriteBridge,
} from "./substrate-write-bridge";
import {
  createChildOutboundMailBridge,
  type ChildOutboundMailBridge,
} from "./outbound-mail-bridge";
import {
  createChildMailboxMutationBridge,
  type ChildMailboxMutationBridge,
} from "./mailbox-mutation-bridge";
import {
  createChildMailboxCallBridge,
  type ChildMailboxCallBridge,
} from "./mailbox-call-bridge";
import { createChildMailComposeBridge } from "./mail-compose-bridge";
import { createParkReleases, type ParkReleases } from "./park-releases";
import {
  createControlChannelSender,
  holdControlChannelSender,
  type NdjsonReader,
  type NdjsonWriter,
} from "../ipc/control-sender";
import type { ControlPayload } from "../ipc/control-payloads";
import type { FrameWriter } from "../ipc/event-sender";
import {
  loadVerifiedWorkflowDefinitionFromClosure,
  type VerifiedWorkflowDefinition,
} from "./verified-definition-loader";
import type {
  WorkflowClosure,
  WorkflowClosureOpener,
} from "../workflow-closure";

/**
 * Substrate-config env keys the host promises to its factory. The
 * supervisor's spawn-time env always carries the IPC trust anchors
 * plus the deployment identifiers (parsed via `parseSpawnTimeEnv`).
 * `substrateConfig` carries every key the host placed in
 * `WorkflowSupervisorBindings.substrateEnv` -- the host's own narrow
 * struct (data-dir, signing-key paths, definition-repo identifiers)
 * lives there, and the factory narrows it again on the way in.
 *
 * The factory does NOT receive `NodeJS.ProcessEnv` directly. The
 * surface is intentionally narrow so a future env-shaped surface
 * (a CLI launcher that prepends keys, a test harness that injects
 * extra knobs) crosses this contract explicitly rather than via
 * an opaque process-shaped slot.
 */
export interface SubstrateFactoryEnv {
  /** Parsed spawn-time env (IPC trust anchors + deployment ids). */
  readonly spawn: SpawnTimeEnv;
  /**
   * The deployment's live workflow definition, evaluated from `closure` and
   * verified against `spawn.definitionHash`.
   */
  readonly definition: WorkflowDefinition;
  /** The workflow's code closure, opened from `spawn.closureRef`. */
  readonly closure: WorkflowClosure;
  /**
   * Substrate-config keys the host placed in
   * `WorkflowSupervisorBindings.substrateEnv`. The factory narrows
   * its own required-key shape against this record at the boundary.
   */
  readonly substrateConfig: Readonly<Record<string, string>>;
  /**
   * Child-side IPC bridge over the upstream control channel for the
   * workflow-run substrate-write surface. The substrate factory uses
   * this to construct its proxy `RepoStore`, whose
   * `writeTreePreservingPrefix` and `writeTreeDelta` forward over IPC
   * into the supervisor's substrate. The bridge's `submit` sends a
   * `substrate.write.request` (and `submitDelta` a
   * `substrate.write-delta.request`) upstream control frame; the
   * supervisor runs the same write on its own substrate (which fires
   * the boot-edge pack-push wrap on success) and replies with a
   * matching `substrate.write.response` the bridge resolves the
   * awaiter against. The supervisor's merge or delta callback runs as a
   * request / response pair so the child's per-write closure stays in
   * the child's address space.
   */
  readonly substrateWriteBridge: ChildSubstrateWriteBridge;
  /**
   * Child-side IPC bridge over the upstream control channel for the
   * OUTBOUND half of mailbox ownership (§3a). The substrate factory uses
   * this to construct the supervisor-backed `MessageTransport` it
   * supplies as the step agent's `env.transport`: the transport's
   * `send` calls `bridge.submit`, which emits an `outbound.message`
   * upstream frame and resolves once the supervisor's matching
   * `outbound.result` lands. The supervisor performs the actual signed
   * send through the host transport, so outbound mail carries the
   * agent's signature without the child ever holding the agent's key.
   */
  readonly outboundMailBridge: ChildOutboundMailBridge;
  /**
   * Composes mail signed with the deployment key over the
   * `mail.compose.request` IPC. Action handlers get it on their
   * `perform` scope and tools get it as the `mail.signer` capability.
   */
  readonly mailSigner: MailSigner;
  /**
   * Child-side IPC bridge over the upstream control channel for the
   * INBOUND half of mailbox ownership (§3b). The substrate factory uses
   * this to construct the supervisor-backed `MessageTransport`'s write
   * surface: `setFlags` / `clearFlags` / `expunge` call `bridge.submit`,
   * which emits a `mailbox.mutate.request` upstream frame and resolves
   * once the supervisor's matching `mailbox.mutate.response` lands. The
   * supervisor -- the sole mailbox writer -- applies the mutation to its
   * owned store, so the child never flushes the run ref itself.
   */
  readonly mailboxMutationBridge: ChildMailboxMutationBridge;
  /**
   * Child-side IPC bridge for every mailbox method that is not `send` and
   * not a flag or expunge mutation. The factory attaches it to every step
   * agent's transport, and the spawned-child mail part reader reads parts
   * through it.
   */
  readonly mailboxCallBridge: ChildMailboxCallBridge;
  /**
   * The child's park releases, shared with `runWorkflowChild`. The factory
   * wraps the store its scheduler flushes the deployment's own runs through,
   * so a retire or run end it flushes sends `park.release` first. Its stores
   * for child and body runs stay bare: those runs register no approval.
   */
  readonly parkReleases: ParkReleases;
}

/**
 * Substrate-factory callback the host supplies to `bootWorkflowChild`. The
 * factory constructs the
 * `RunWorkflowChildBindings` the runtime body consumes:
 * substrate-shaped `RepoStore`, principal, per-deployment repo ids,
 * scheduler, step invoker, child spawner, grant evaluator. The
 * factory owns every concrete dependency the runtime body needs to
 * see; the wrapper itself depends on nothing host-specific.
 *
 * A factory that rejects returns no bindings, so the boot cannot stop
 * what it started: it must stop that itself. A factory that starts its
 * scheduler last, once nothing after it can throw, leaves none running.
 */
export type SubstrateFactory = (
  env: SubstrateFactoryEnv,
) => Promise<RunWorkflowChildBindings>;

/** What `bootWorkflowChild` runs the child from. */
export interface BootWorkflowChildOpts {
  /** The spawn env, parsed with `parseSpawnTimeEnv`. */
  readonly spawn: SpawnTimeEnv;
  /**
   * The substrate-config keys for the factory, read with
   * `readSubstrateConfig`.
   */
  readonly substrateConfig: Readonly<Record<string, string>>;
  /** Reader for the supervisor-to-child control channel. */
  readonly controlReader: NdjsonReader;
  /** Writer for the child-to-supervisor control channel. */
  readonly controlWriter: NdjsonWriter;
  /** Writer for the child-to-supervisor event channel. */
  readonly eventWriter: FrameWriter;
  /** Opens the closure `spawn.closureRef` names. */
  readonly openClosure: WorkflowClosureOpener;
  /**
   * The id the supervisor's spawner reported for this child, sent back in
   * the child's `definition` frame. A process host passes its pid.
   */
  readonly childPid: number;
}

/**
 * Boot the workflow child: open and verify its closure, report the result
 * to the supervisor in a `definition` frame, hand the typed env to the
 * host's substrate factory to mint the runtime body's bindings, and invoke
 * `runWorkflowChild`.
 *
 * Failures surface loudly:
 *   - a closure that fails to open or evaluate, or whose definition does
 *     not project to the approved hash, is reported to the supervisor in
 *     the `definition` frame and throws before the factory runs;
 *   - factory rejection propagates;
 *   - `runWorkflowChild` rejection propagates.
 * Before either propagates, the boot fails the upstream sender's held
 * frames and ends pending bridge calls, since a host other than a process
 * keeps running after the child fails, and stops the host scheduler of the
 * bindings the factory returned, when it returned any. No run has started
 * when the factory rejects. When `runWorkflowChild` rejects, its own
 * teardown has already aborted the child's host stop, so its parked runs
 * have detached and its active invocations were aborted, and the failed
 * sender rejects any frame they still send.
 *
 * A host boots one child per JavaScript realm. The workflow runtime counts
 * the work and the input deliveries in flight in module state, so a second
 * child in the same realm is refused here while the first is running or any
 * of its runs or deliveries remain unsettled. When the child stops, parked
 * runs detach cleanly and active step/action invocations receive a host-stop
 * abort without writing `StepFailed` or `RunFailed` (an unfinished invocation
 * settles under crash-mid-invocation on resume), so a host can await
 * `whenRealmSettled()` and reuse or drop the realm once teardown, the storage
 * cleanup of settled child runs included, settles.
 */
export async function bootWorkflowChild(
  factory: SubstrateFactory,
  opts: BootWorkflowChildOpts,
): Promise<RunWorkflowChildResult> {
  return withRealmChildClaim("bootWorkflowChild", () =>
    bootWorkflowChildImpl(factory, opts),
  );
}

async function bootWorkflowChildImpl(
  factory: SubstrateFactory,
  opts: BootWorkflowChildOpts,
): Promise<RunWorkflowChildResult> {
  const { spawn, substrateConfig, controlReader, controlWriter, eventWriter } =
    opts;
  // Mint the child's upstream-signing keypair here so the boot can
  // construct the upstream sender before invoking the substrate
  // factory: the bridges the factory receives send through it, and the
  // same sender carries the `definition` frame below and the `ready`
  // frame `runWorkflowChild` emits.
  const childKeyPair = await generateKeyPair();
  // Held until `runWorkflowChild` sends its startup frames: the factory
  // starts the timer scheduler, and a due timer writes through the bridges
  // below before the child is ready.
  const upstreamSender = holdControlChannelSender(
    createControlChannelSender({
      privateKeySeed: childKeyPair.privateKey,
      channelId: spawn.channelId,
      writer: controlWriter,
    }),
  );
  // The one evaluation of the workflow code in this child. The factory
  // and the runtime body both run this verified definition. The supervisor
  // derives the deployment's step ids from the reported projection, and
  // learns from the report why a closure that does not load failed.
  const reportDefinition = (result: DefinitionResult) =>
    upstreamSender.sendNow({
      type: "definition",
      data: {
        childPid: opts.childPid,
        childPublicKey: hexEncode(childKeyPair.publicKey),
        result,
      },
    });
  let closure: WorkflowClosure;
  let verified: VerifiedWorkflowDefinition;
  try {
    closure = await opts.openClosure(spawn.closureRef);
    verified = await loadVerifiedWorkflowDefinitionFromClosure({
      closure,
      approvedHash: spawn.definitionHash,
    });
  } catch (cause) {
    // The load failure is the error that matters; a report that cannot be
    // sent leaves the supervisor seeing the channel end instead.
    await reportDefinition({
      ok: false,
      error: describeLoadFailure(cause),
    }).catch(() => undefined);
    throw cause;
  }
  await reportDefinition({ ok: true, projection: verified.projection });
  const definition = verified.definition;
  const substrateWriteBridge = createChildSubstrateWriteBridge({
    upstreamSender,
  });
  const outboundMailBridge = createChildOutboundMailBridge({
    upstreamSender,
  });
  const mailboxMutationBridge = createChildMailboxMutationBridge({
    upstreamSender,
  });
  const mailboxCallBridge = createChildMailboxCallBridge({
    upstreamSender,
  });
  const mailComposeBridge = createChildMailComposeBridge({
    upstreamSender,
  });
  const parkReleases = createParkReleases(upstreamSender);
  let bindings: RunWorkflowChildBindings | undefined;
  try {
    bindings = await factory({
      spawn,
      definition,
      closure,
      substrateConfig,
      substrateWriteBridge,
      outboundMailBridge,
      mailSigner: mailComposeBridge,
      mailboxMutationBridge,
      mailboxCallBridge,
      parkReleases,
    });
    return await runWorkflowChildUnclaimed({
      env: spawn,
      definition,
      closure,
      controlReader,
      controlWriter,
      eventWriter,
      bindings,
      upstreamSender,
      parkReleases,
      substrateWriteBridge,
      outboundMailBridge,
      mailboxMutationBridge,
      mailboxCallBridge,
      mailComposeBridge,
    });
  } catch (cause) {
    // Start stopping the scheduler before failing the sender and cancelling
    // bridges so it treats cancelled commits as a stop, then await it after.
    const schedulerStopped =
      bindings !== undefined ? stopHostScheduler(bindings) : undefined;
    upstreamSender.fail(cause);
    const reason = "the workflow child stopped";
    substrateWriteBridge.cancelAll(reason);
    outboundMailBridge.cancelAll(reason);
    mailboxMutationBridge.cancelAll(reason);
    mailboxCallBridge.cancelAll(reason);
    mailComposeBridge.cancelAll(reason);
    if (schedulerStopped !== undefined) await schedulerStopped;
    throw cause;
  }
}

type DefinitionResult = Extract<
  ControlPayload,
  { type: "definition" }
>["data"]["result"];

const MAX_LOAD_FAILURE_CAUSES = 16;

// The supervisor relays this to the Hub as the deploy's error, so it keeps
// the cause chain: the loader names the entry, its causes say what failed.
// The causes are author values, so the walk stops on a cycle, a `cause`
// getter that mints a fresh error on every read, or a value that throws when
// read or converted to a string.
function describeLoadFailure(cause: unknown): string {
  const messages: string[] = [];
  const seen = new Set<unknown>();
  let current: unknown = cause;
  while (current !== undefined && !seen.has(current)) {
    if (messages.length === MAX_LOAD_FAILURE_CAUSES) {
      messages.push("(further causes omitted)");
      break;
    }
    seen.add(current);
    try {
      if (!(current instanceof Error)) {
        messages.push(String(current));
        break;
      }
      messages.push(String(current.message));
      current = current.cause;
    } catch {
      messages.push("(unprintable error)");
      break;
    }
  }
  return messages.join(": ");
}
