// KindHandler for the `workflow-run` repo kind.
//
// A workflow-run repo holds per-deployment runtime state for one or
// more in-flight workflow runs. `RepoId.id` is the owning deployment
// id. The repo's top-level layout is:
//
//   - `runs/<runId>/events/<seq>.json` — per-run event log entries.
//     Each entry is a JSON object whose body carries a `type`
//     discriminator (the on-disk event vocabulary used by the
//     workflow-run repo) and a `seq` field that matches the integer
//     in the filename. Filenames are decimal integers ranging from
//     `0` upward; the on-disk seq numbering owns the ordering and
//     the per-blob `seq` field is the redundant cross-check.
//   - `runs/<runId>/blobs/<sha256-hex>` — content-addressed step
//     outputs the production `BlobSubstrate` adapter spills here when
//     a value's JSON-stringified form exceeds the inline-encoding
//     threshold. The filename is a lowercase 64-character sha256 hex
//     string; the blob value is opaque bytes. Blobs are append-only
//     and immutable: any blob present in the prior tree must carry
//     byte-identical contents in the prospective tree.
//   - `runs/<runId>/steps/<urlEncoded(key)>/state/` — an agent step's
//     durable state (turns, pending operations, token usage, reply-thread
//     state) as a checkpoint plus write-ahead log in the step-state format.
//     `runId` is the deployment's top-level run, whichever run the step
//     runs in, and `key` names the step's place (`stepPlaceKey`).
//     Mutable, unlike the rest of the run directory; validated for shape
//     and envelope only (see `WORKFLOW_RUN_STEPS_DIR`).
//   - `runs/<runId>/steps/<urlEncoded(key)>/seed.json` — a snapshot the
//     Hub wrote for the step to start from until it has state of its own.
//     Immutable once written (see `WORKFLOW_RUN_STEP_SEED_FILE`).
//   - Every claim-check entry is filed under an identity (see
//     `claimCheckIdentity`). A sender-scoped entry carries the
//     hub-authenticated sender and the delivery key derived from it and the
//     Message-ID, and its identity is that key. A legacy entry carries
//     neither and its identity is its bare Message-ID. The validator accepts
//     both forms for as long as a tree can hold a legacy entry, which is
//     indefinitely: an address that gets no more mail never prunes its
//     legacy `consumed/` entries.
//   - `addresses/<urlEncoded(address)>/inbox/<receivedAt>-<identity>.json`
//     — pending inbound mail for the address, FIFO-ordered by the
//     filename's parsed numeric `receivedAt` prefix (with a
//     lexicographic identity tiebreak). The filename keeps the
//     decimal `<receivedAt>` form unpadded; the substrate sorts by
//     parsed integer rather than string so the FIFO invariant holds
//     for non-uniform digit widths (e.g. `99-…` precedes `100-…`).
//   - `addresses/<urlEncoded(address)>/processing/<receivedAt>-<identity>.json`
//     — messages currently being handled. Same filename shape and
//     JSON envelope as the inbox entry; a `dequeueToProcessing`
//     commit atomically removes the inbox entry and adds the
//     processing entry preserving the filename key.
//   - `addresses/<urlEncoded(address)>/consumed/<identity>.json` —
//     dedup index keyed by identity. A `markConsumed` commit
//     atomically removes the matching processing entry and writes
//     this dedup entry. The dedup index is bounded by a per-address
//     retention watermark (see `watermark.json`): a `markConsumed`
//     commit prunes consumed entries whose `receivedAt` falls below
//     the watermark so the index reaches a bounded steady state
//     instead of growing one entry per message forever.
//   - `addresses/<urlEncoded(address)>/watermark.json` — the
//     per-address retention watermark. Carries a single
//     `receivedAt`-horizon value: the oldest `receivedAt` a consumed
//     entry may still retain. The watermark only ever advances
//     (monotonic non-decreasing). `enqueueInbox` rejects any inbound
//     whose `receivedAt` is strictly below the watermark as
//     definitively-stale (its dedup entry may have been pruned, so a
//     duplicate cannot be ruled out -- refuse loudly rather than risk
//     reprocessing). Above the watermark the `consumed/` index is
//     authoritative; below it, refuse. The watermark advances only as
//     the prune advances, both under the single writer, so the two
//     never diverge. The stale-reject applies ONLY to fresh inbound at
//     `enqueueInbox`; `replayProcessingToInbox` is intentionally exempt
//     (a recovered in-flight `processing/` entry is already past dedup
//     -- see that function's note).
//   - `.gitignore` — supplied by the asset routes' genesis init body.
//
// The control-plane subtree (`control/...`) is not part of this
// commit's surface and has no v1 use case.
//
// Event-log invariants enforced at push:
//   - Each event body's `seq` matches the integer in its filename.
//   - Per-run event filenames are unique decimal integers (guaranteed
//     by the tree shape) and validatePush verifies the body's `seq`
//     field carries the same number, so the on-disk seq sequence and
//     the per-blob seq cannot diverge.
//   - Terminal-phase lock: once a run's events include a `RunCompleted`,
//     `RunFailed`, or `RunCancelled` entry, no event with a strictly
//     greater seq may appear for the same run.
//   - Append-only via prior-tree blob OID comparison: every event blob
//     that exists at the same path in the parent commit's tree must
//     carry the same blob OID as the prospective blob, which proves
//     the bytes equal. Newly-added event paths (those absent from the
//     prior tree) are accepted. The substrate exposes both trees'
//     listings via `listDirOids` / `priorListDirOids` on the
//     validatePush args so the constraint is owned by this handler
//     rather than relying on caller-layer discipline.
//   - A `CancelRequested` event must carry an `origin` in the known
//     set (`self`, `supervisor-drain`, `supervisor-operator`,
//     `hub-admin`) and a non-empty `reason`.
//   - Principal-vs-origin enforcement for `CancelRequested`: a
//     `hub-admin` origin requires the signing principal to be `hub`;
//     the other three
//     origins (`self`, `supervisor-drain`, `supervisor-operator`)
//     require the signing principal to be `supervisor` — the
//     supervisor signs on the child's behalf for `self`, and signs
//     for itself on the drain / operator cases. A principal that does
//     not match the declared origin produces a rejection naming both
//     sides so a misconfigured writer surfaces at the boundary
//     rather than as a downstream mystery.
//
// Claim-check subtree invariants enforced at push:
//   - The `<urlEncoded>` segment under `addresses/` must round-trip
//     cleanly through `decodeURIComponent` followed by
//     `encodeURIComponent`. A segment that does not round-trip is
//     rejected so consumers can rely on a single canonical encoding.
//   - The only entries permitted under an `addresses/<urlEncoded>/`
//     subtree are the directories `inbox`, `processing`, and
//     `consumed`, plus the single `watermark.json` file. Other names
//     under an address fail the push.
//   - Inbox and processing filenames must match
//     `<receivedAt>-<identity>.json` where `receivedAt` is a decimal
//     epoch-ms integer. The body's `receivedAt` matches the filename
//     `receivedAt` and the body's identity matches the filename
//     identity. The body's `address` field must decode to the
//     URL-encoded segment.
//   - Consumed filenames must match `<identity>.json`. The body's
//     identity matches the filename identity. The body carries the
//     `runId` that consumed the message and the `receivedAt` of the
//     original enqueue for audit.
//   - A body carries both `authenticatedSender` and `deliveryKey` or
//     neither, and a `deliveryKey` must be the key derived from the
//     body's sender and `messageId`, which binds the filename to both.
//   - Atomicity: a given identity appears in at most one filename
//     across `inbox`, `processing`, and `consumed` combined, per
//     address per prospective commit. Two inbox entries with the same
//     identity but different `<receivedAt>` are rejected as a
//     same-state collision; the cross-state check fires when the same
//     identity appears in inbox+processing, inbox+consumed, or
//     processing+consumed.
//   - `consumed/<identity>.json` bytes are immutable: a prospective
//     commit that mutates the bytes of a consumed entry RETAINED from
//     the prior tree is rejected by the same blob OID comparison with
//     the prior tree used for run events. A retained consumed entry
//     may be DELETED only as a watermark-consistent retention prune
//     (see the watermark invariants below); any other deletion is
//     rejected.
//   - Retention prune (the bounded-`consumed/` contract): the consumed
//     dedup index may shrink only by a watermark-passed prune. A
//     consumed entry present in the prior tree may be absent from the
//     prospective tree only when (a) its `receivedAt` is strictly
//     below the prospective `watermark.json` value (you may prune only
//     what the watermark passed) and (b) the watermark did not regress
//     (`prospective watermark >= prior watermark`). A RETAINED entry is
//     NOT required to sit at or above the watermark: a message consumed
//     long after receipt (or one replayed back in-flight after a crash)
//     may legitimately carry a below-watermark `receivedAt` and survive
//     until a later commit prunes it. Retaining it gives only EXTRA
//     dedup -- a re-submission at or above the watermark still hits the
//     entry, one below it is stale-rejected at enqueue -- so it never
//     weakens exactly-once.
//   - Inbox→processing transition: a processing entry that is newly
//     added (not present in the prior tree) must be backed by a
//     matching inbox entry in the prior tree at the same
//     `<receivedAt>-<identity>.json` key whose body names the same
//     message (`messageId`, `authenticatedSender` and `deliveryKey`).
//     If the prior tree does not show that inbox entry the transition
//     is rejected so a direct write into `processing/` cannot bypass
//     the inbox.
//   - Processing→consumed transition: a consumed entry that is
//     newly added (not present in the prior tree) must be backed by
//     a processing entry in the prior tree at the same address with
//     the same identity. The receivedAt, `messageId`,
//     `authenticatedSender` and `deliveryKey` carried in the prior
//     processing envelope must equal the values carried in the new
//     consumed envelope so the audit trail is unambiguous.
//
// Authz:
//   - `hub` principal: full access.
//   - `workflow-process` principal: read/write its own deployment's
//     event log. The principal carries `{ anchorRunId, runId? }`;
//     this handler verifies `repoId.id === anchorRunId`.
//   - `supervisor` principal: read/write its own deployment's event
//     log. The principal carries `{ anchorRunId }`; this handler
//     verifies `repoId.id === anchorRunId`.
//   - `sidecar` principal: read-only (createPack, resolveRef) for
//     resume.
//   - `user` principal: gated by bearer-token claims and the route
//     layer's pre-resolved authz verdict, mirroring the convention
//     used by the other kinds.

import fs from "node:fs";
import { type } from "arktype";
import { getLogger } from "@intx/log";
import { RefNotDurableError } from "@intx/storage-isogit";
import { deriveDeliveryKey } from "@intx/types/message-id";
import { ControlParkKind } from "@intx/types/runtime-core";
import { correlationIdFromSignalName } from "@intx/types/signals";
import { StepStateSnapshot } from "@intx/types/step-state-snapshot";
import { controlParkKindOf } from "@intx/workflow/state-machine";
import { deriveWorkflowRunRepoId } from "@intx/workflow-deploy/addresses";
import { parseMailboxIndex, type MailboxIndex } from "./mailbox-index";
import {
  acceptedDispatchOf,
  dispatchEvidenceOfPack,
  type AcceptedWorkflowDispatch,
  type CommitDispatchEvidence,
  type ConsumedWorkflowDispatch,
  type PrunedWorkflowDispatch,
} from "./workflow-dispatch-evidence";
import {
  authorizeUserPrincipal,
  NoBlobAtPathError,
  type ApprovalWaitChange,
  type AuthorizeFn,
  type CommittedReads,
  type CommittedTreeEntry,
  type KindHandler,
  type NewlyTerminalRun,
  type PriorDeltaReads,
  type Principal,
  type RepoId,
  type RepoStore,
  type ValidatePushResult,
  type WriteTreeDeltaArgs,
} from "./repo-store";
import {
  WORKFLOW_RUN_EVENTS_FILE,
  splitCombinedEventLog,
  encodeCombinedEventLog,
} from "./workflow-run-event-log";
import {
  STEP_STATE_CHECKPOINT_FILE,
  STEP_STATE_CHECKPOINT_META_FILE,
  STEP_STATE_WAL_DIR,
  StepStateCheckpoint,
  StepStateCheckpointMeta,
  StepStateWalEntry,
  stepStateWalBucket,
} from "./step-state";

const logger = getLogger(["hub-sessions", "workflow-run-kind"]);

// Workflow-run events commit on the substrate's default branch; the
// supervisor wires the workflow-process child against this ref.
export const WORKFLOW_RUN_REF = "refs/heads/main";

// The claim-check subtree commits on its own ref, so subscribers see one
// coherent claim-check commit stream apart from the run event log.
export const WORKFLOW_RUN_CLAIM_CHECK_REF = "refs/heads/events";

export function workflowRunRepoIdForAddress(agentAddress: string) {
  return {
    kind: "workflow-run",
    id: deriveWorkflowRunRepoId(agentAddress),
  } as const satisfies RepoId;
}

export type WorkflowRunHubPrincipal = { readonly kind: "hub" };

export type WorkflowRunSidecarPrincipal = {
  readonly kind: "sidecar";
  readonly agentId: string;
};

export type WorkflowRunWorkflowProcessPrincipal = {
  readonly kind: "workflow-process";
  readonly anchorRunId: string;
  readonly runId?: string;
};

export type WorkflowRunSupervisorPrincipal = {
  readonly kind: "supervisor";
  readonly anchorRunId: string;
};

export type WorkflowRunPrincipal =
  | WorkflowRunHubPrincipal
  | WorkflowRunSidecarPrincipal
  | WorkflowRunWorkflowProcessPrincipal
  | WorkflowRunSupervisorPrincipal;

export const WORKFLOW_RUN_GITIGNORE_PATH = ".gitignore";
export const WORKFLOW_RUN_RUNS_PREFIX = "runs";
export const WORKFLOW_RUN_EVENTS_DIR = "events";
export const WORKFLOW_RUN_BLOBS_DIR = "blobs";
export const WORKFLOW_RUN_GRANTS_FILE = "grants.json";
export const WORKFLOW_RUN_ADDRESSES_PREFIX = "addresses";
export const WORKFLOW_RUN_CONTROL_PREFIX = "control";
export const WORKFLOW_RUN_INBOX_DIR = "inbox";
export const WORKFLOW_RUN_PROCESSING_DIR = "processing";
export const WORKFLOW_RUN_CONSUMED_DIR = "consumed";

/**
 * Per-run inbound mail-part subtree. Non-text inbound mail content
 * (image/audio/video/document mail parts) is committed here as real
 * files rather than inlined into the JSON event log, whose serialization
 * boundary would corrupt binary bytes. The layout is
 * `runs/<runId>/parts/<urlEncoded(identity)>/<index>-<name>`, where the
 * identity is the inbound message's claim-check identity (see
 * `claimCheckIdentity`): one directory per inbound message (so a
 * long-lived run's successive turns never collide), and one file per
 * mail part carrying its verbatim bytes. The workflow-host ingest writes
 * the bytes and records a lightweight `{ name, contentType, ref }`
 * reference into the run's trigger / signal payload; the step invoker
 * reads the bytes back at `agent.send` time. Files are immutable once
 * written, like `blobs/`.
 */
export const WORKFLOW_RUN_PARTS_DIR = "parts";

/**
 * Per-run step subtree. Each agent step of a deployment keeps its durable
 * state (conversation turns, pending operations, token usage, reply-thread
 * state) under the deployment's top-level run, at
 * `runs/<runId>/steps/<urlEncoded(key)>/state/` in the step-state format
 * (`step-state.ts`), whichever run the step runs in. The key names the
 * step's place: its path of step ids joined with `.`, plus `[i]` for a map
 * item (`stepPlaceKey`), so a top-level step's key is its step id. The Hub's
 * copy of the repo therefore carries everything a replacement host needs to
 * continue the step. Unlike the rest of the run directory the state is
 * MUTABLE: each mirror boundary appends a WAL entry, and compaction rewrites
 * the checkpoint and truncates the WAL. It is therefore exempt from the
 * append-only and immutability walks; its push-time constraints are shape
 * and envelope checks (`validateRunStepsSubtree`).
 */
export const WORKFLOW_RUN_STEPS_DIR = "steps";
export const WORKFLOW_RUN_STEP_STATE_DIR = "state";

/**
 * A step's seed: a `StepStateSnapshot` the Hub commits beside the step's
 * `state/` for the step to start from. The step starts from it while it has
 * no committed state, which covers its first turn. It sits outside
 * `state/` so a checkpoint rewrite never clears it. Only a `hub` principal
 * adds one, and it is immutable once written: a push may neither change nor
 * remove it.
 */
export const WORKFLOW_RUN_STEP_SEED_FILE = "seed.json";

/**
 * The repo-relative state directory of one step, with a trailing slash.
 * `runId` is the deployment's top-level run and `stepId` is the key of the
 * step's place (`stepPlaceKey`); a top-level step's key is its step id. The
 * key is URL-encoded so a `map` item's key (`<path>[<index>]`) stays a
 * single path segment.
 */
export function workflowRunStepStatePrefix(
  runId: string,
  stepId: string,
): string {
  return `${WORKFLOW_RUN_RUNS_PREFIX}/${runId}/${WORKFLOW_RUN_STEPS_DIR}/${encodeURIComponent(stepId)}/${WORKFLOW_RUN_STEP_STATE_DIR}/`;
}

/** The repo-relative path of one step's seed (`WORKFLOW_RUN_STEP_SEED_FILE`). */
export function workflowRunStepSeedPath(runId: string, stepId: string): string {
  return `${WORKFLOW_RUN_RUNS_PREFIX}/${runId}/${WORKFLOW_RUN_STEPS_DIR}/${encodeURIComponent(stepId)}/${WORKFLOW_RUN_STEP_SEED_FILE}`;
}

/**
 * Filename of the per-address retention watermark blob, a direct child
 * of `addresses/<urlEncoded>/` (a file, not a directory). Carries the
 * monotonic `receivedAt`-horizon below which consumed entries may be
 * pruned and at-or-below which inbound enqueues are refused as stale.
 */
export const WORKFLOW_RUN_WATERMARK_FILE = "watermark.json";

/**
 * Default retention horizon for the consumed dedup index, in
 * milliseconds. The boot edge resolves the operator's
 * `CONSUMED_RETENTION_MS` config to a concrete value and threads it
 * into `markConsumed`; this default applies only when no operator
 * value is supplied. 24 hours is the conservative default: long enough
 * that a duplicate from a retrying upstream within a day is still
 * deduped by a retained consumed entry, short enough that `consumed/`
 * reaches a bounded steady state of one day's message volume.
 *
 * INVARIANT (operator-owned): the horizon must be >= the longest window in
 * which the same `messageId` could legitimately be re-submitted and still must
 * be caught as a duplicate. The hub now redelivers un-acked inbound mail
 * (connected-window retry and reconnect-redelivery), so an at-least-once
 * internal source DOES exist -- but the dedup guarantee against it does not
 * rest on window arithmetic. It rests on a STRUCTURAL fact: `enqueueInbox` is
 * only ever called with a freshly stamped `receivedAt` (a redelivery
 * re-enters `onMailMessage` and re-stamps `Date.now()`, never carrying the
 * original), and the watermark only ever advances to at most
 * `consumedAt - retentionHorizonMs`, which is <= now, so a fresh `receivedAt`
 * always sits a full horizon above the watermark and can never be stale-
 * refused. A redelivery instead hits the `consumed/`/`processing/`/`inbox/`
 * dedup index and is deduped there. The sole path that carries an original
 * (old) `receivedAt` back into the queue is `replayProcessingToInbox`, which
 * writes straight to `inbox/` and bypasses the stale gate entirely. So
 * `claim_check_stale_enqueue` is unreachable via redelivery today. If any
 * redelivery source is ever changed to carry the ORIGINAL `receivedAt` into
 * `enqueueInbox`, stale becomes reachable, the horizon must then be >= that
 * source's maximum redelivery window, and `StaleInboxEnqueueError`'s
 * withhold-not-ack handling becomes load-bearing; a breach surfaces LOUDLY (an
 * old-`receivedAt` re-submission is refused at enqueue) rather than as silent
 * double-processing.
 */
export const DEFAULT_CONSUMED_RETENTION_MS = 24 * 60 * 60 * 1000;

/**
 * Conversational-mailbox subtree for a deployment's step agents. The
 * substrate mailbox backing commits the agent's durable inbox under
 * `mailbox/INBOX/` so the full message history replicates to the hub
 * alongside the run state. The layout is:
 *
 *   - `mailbox/INBOX/index.json` — the mailbox index. MUTABLE: the
 *     backing rewrites it on every flush, so it is exempt from the
 *     retained-blob OID comparison the `<uid>.eml` blobs are subject
 *     to. It must nonetheless PERSIST once it existed: dropping it drops
 *     the whole mailbox and resets uidValidity/uidNext on the next open.
 *   - `mailbox/INBOX/<uid>.eml` — one message per file, carrying the
 *     raw signed message bytes. `<uid>` is a decimal integer >= 1. A
 *     RETAINED `<uid>.eml` (present in both prior and prospective) is
 *     opaque and IMMUTABLE: it must reappear byte-identically, exactly
 *     like `runs/<runId>/blobs/`. A prior `<uid>.eml` may be ABSENT from
 *     the prospective tree — that is a step agent expunging a message.
 *     The raw bytes are not lost: they stay reachable through the parent
 *     commit, and a `workflow-run` repo's objects are never GC'd, so an
 *     expunged message survives in history for the life of the run repo. The
 *     audit trail rests on "these objects are never pruned", not on the live
 *     tree being monotonic.
 *
 * The only entries permitted under `mailbox/` are the `INBOX/`
 * directory; the only entries permitted under `mailbox/INBOX/` are
 * `index.json` and `<uid>.eml` message files. Anything else fails the
 * push.
 */
export const WORKFLOW_RUN_MAILBOX_PREFIX = "mailbox";
export const WORKFLOW_RUN_MAILBOX_INBOX_DIR = "INBOX";
export const WORKFLOW_RUN_MAILBOX_INDEX_FILE = "index.json";

/**
 * Allowed top-level entries in the prospective tree. Anything else
 * fails the push. `control/` has no v1 use and stays absent.
 */
const ALLOWED_TOP_LEVEL = new Set<string>([
  WORKFLOW_RUN_RUNS_PREFIX,
  WORKFLOW_RUN_ADDRESSES_PREFIX,
  WORKFLOW_RUN_MAILBOX_PREFIX,
  WORKFLOW_RUN_GITIGNORE_PATH,
]);

/**
 * Per-message filename shape for the `mailbox/INBOX/` subtree:
 * `<uid>.eml`, where `<uid>` is a decimal integer >= 1 (no leading zero,
 * never `0`). Pins the shape so a malformed message name fails the push
 * at the boundary rather than landing silently.
 */
const MAILBOX_EML_FILENAME_RE = /^[1-9][0-9]*\.eml$/;

const CLAIM_CHECK_SUBDIRS = new Set<string>([
  WORKFLOW_RUN_INBOX_DIR,
  WORKFLOW_RUN_PROCESSING_DIR,
  WORKFLOW_RUN_CONSUMED_DIR,
]);

/** Per-event filename shape: a decimal integer followed by `.json`. */
const EVENT_FILENAME_RE = /^(0|[1-9][0-9]*)\.json$/;

/**
 * Parse the seq from a per-event log filename `<seq>.json` under
 * `runs/<runId>/events/`. Returns the non-negative integer seq, or
 * `null` when the name is not a legal per-event filename. This is the
 * one place the filename shape is defined; every reader of the event log
 * narrows names through it rather than re-encoding the regex. Callers
 * decide what an illegal name means -- a foreign entry to skip, or a
 * substrate-invariant violation to surface -- since `validatePush` is
 * the authority that keeps illegal names from landing in the first place.
 */
export function parseEventSeq(filename: string): number | null {
  const match = EVENT_FILENAME_RE.exec(filename);
  if (match === null) return null;
  const seqStr = match[1];
  if (seqStr === undefined) return null;
  return Number.parseInt(seqStr, 10);
}

/**
 * Narrow a per-event filename to its seq, throwing when it is illegal.
 * A reader that enumerates the committed event log to act on its entries
 * uses this rather than `parseEventSeq`: `validatePush` is the authority
 * that keeps an illegal name from ever landing under
 * `runs/<runId>/events/`, so a name that reaches a reader is corruption,
 * and silently skipping it would drop an event from processing. `context`
 * is the repo-root-relative blob path, surfaced in the error so the
 * offending entry is identifiable.
 */
export function requireEventSeq(filename: string, context: string): number {
  const seq = parseEventSeq(filename);
  if (seq === null) {
    throw new Error(`event_filename_invalid: ${context}`);
  }
  return seq;
}

/**
 * Per-blob filename shape for the `runs/<runId>/blobs/` subtree: a
 * lowercase 64-character sha256 hex string. Pins the regex to the key
 * the production `BlobSubstrate` adapter computes via `sha256Hex` so a
 * non-canonical key (uppercase hex, truncated digest, alternate
 * encoding) fails the push at the boundary rather than landing
 * silently.
 */
const BLOB_FILENAME_RE = /^[0-9a-f]{64}$/;

/**
 * Per-mail-part filename shape for the
 * `runs/<runId>/parts/<urlEncoded(identity)>/` subtree:
 * `<index>-<name>`, where `index` is the decimal position of the
 * mail part within its inbound message and `name` is a non-empty
 * (possibly sanitized) filename. The workflow-host ingest owns the exact
 * encoding and sanitizes untrusted names to satisfy this shape; this regex
 * pins the shape so a malformed name fails the push rather than landing
 * silently. The bytes themselves are opaque and immutable, exactly like
 * `blobs/`.
 */
const PART_FILENAME_RE = /^(0|[1-9][0-9]*)-(.+)$/;

/**
 * Maximum byte length of a single mail part path component (the
 * URL-encoded message segment, and each `<index>-<name>` filename).
 * A legacy identity (a bare Message-ID) and mail part names arrive from
 * untrusted inbound mail; an over-long RFC 5322 message-id URL-encodes
 * past the filesystem's 255-byte component limit and would otherwise fail
 * at disk-write time, downstream of validation. Reject it at the boundary
 * instead.
 */
export const MAX_MAIL_PART_PATH_COMPONENT_BYTES = 255;

function mailPartComponentByteLength(component: string): number {
  return new TextEncoder().encode(component).length;
}

/**
 * Entries the kind handler accepts under `runs/<runId>/`. The `events/`
 * subtree carries the append-only event log; the `blobs/` subtree carries
 * opaque, content-addressed step outputs the `BlobSubstrate` adapter spills
 * there when a value exceeds the inline-encoding threshold; `grants.json`
 * carries the run's authorization grants, delivered by the hub's
 * `run.grants` frame ahead of the trigger and read back by the sidecar's
 * `onRunStart` barrier. The grants file is a run-dir sibling of `events/`,
 * not part of the event log, so the event-shape and blob-immutability walks
 * treat it as inert.
 */
const RUN_DIR_ALLOWED_CHILDREN = new Set<string>([
  WORKFLOW_RUN_EVENTS_DIR,
  WORKFLOW_RUN_BLOBS_DIR,
  // A terminated run's event log, sealed from the per-event `events/`
  // files into one combined file by a compaction commit.
  WORKFLOW_RUN_EVENTS_FILE,
  WORKFLOW_RUN_GRANTS_FILE,
  // Inbound-mail mail part bytes committed as real files. See
  // WORKFLOW_RUN_PARTS_DIR; validated by enumerateRunParts and
  // held immutable by the same blob OID comparison with the prior tree
  // as blobs.
  WORKFLOW_RUN_PARTS_DIR,
  // Mutable per-step durable state. See WORKFLOW_RUN_STEPS_DIR; validated
  // by validateRunStepsSubtree.
  WORKFLOW_RUN_STEPS_DIR,
]);

/**
 * Filename shape for inbox and processing entries:
 * `<receivedAt>-<identity>.json`. `receivedAt` is a decimal integer
 * (epoch ms); the identity is captured as the rest of the basename and
 * is validated separately against the body (see `claimCheckIdentity`).
 * The first group holds only digits, so the first `-` ends it and the
 * parse is unambiguous whatever the identity holds.
 */
const QUEUE_FILENAME_RE = /^(0|[1-9][0-9]*)-(.+)\.json$/;

/** Filename shape for consumed entries: `<identity>.json`. */
const CONSUMED_FILENAME_RE = /^(.+)\.json$/;

/**
 * JSON envelope carried by inbox and processing entries. Keys:
 *   - `messageId`: the inbound message's Message-ID.
 *   - `authenticatedSender` / `deliveryKey`: the hub-authenticated sender
 *     and the delivery key derived from it and the Message-ID. Both are
 *     present on a sender-scoped entry and both are absent on a legacy
 *     entry; see `claimCheckIdentity`.
 *   - `receivedAt`: epoch-ms timestamp the reactor accepted the
 *     message; sortable FIFO key prefix.
 *   - `address`: decoded canonical address (not URL-encoded).
 *   - `rawMessage`: base64 of the inbound mail's raw MIME bytes,
 *     inlined so the workflow-process child can read its step input at
 *     `trigger.fired` time. The supervisor is the sole
 *     mail owner under the unified-execution host (§3a); it has no
 *     separate durable byte store the child can read, so the bytes ride
 *     the claim-check envelope itself. Present whenever the supervisor
 *     enqueued the entry. The bytes survive the inbox→processing transition verbatim
 *     (the dequeue copies the entry bytes), so a `trigger.fired` for a
 *     processing entry can always recover the input.
 */
const ClaimCheckEnvelope = type({
  messageId: "string > 0",
  "authenticatedSender?": "string > 0",
  "deliveryKey?": "string > 0",
  receivedAt: "number >= 0",
  address: "string > 0",
  "rawMessage?": "string > 0",
  "+": "ignore",
});

/**
 * JSON envelope carried by consumed entries. The consumed entry is the
 * canonical dedup index keyed by identity (see `claimCheckIdentity`); the
 * envelope carries the processing entry's `messageId`,
 * `authenticatedSender` and `deliveryKey`, preserves the originating
 * receivedAt for audit, and carries the runId that consumed the message.
 */
const ConsumedEnvelope = type({
  messageId: "string > 0",
  "authenticatedSender?": "string > 0",
  "deliveryKey?": "string > 0",
  receivedAt: "number >= 0",
  address: "string > 0",
  runId: "string > 0",
  consumedAt: "number >= 0",
  "rejection?": {
    code: "string > 0",
    message: "string > 0",
  },
  "+": "ignore",
});

/**
 * JSON envelope carried by the per-address `watermark.json` blob. The
 * `watermark` is a `receivedAt` horizon (epoch ms): the oldest
 * `receivedAt` a consumed entry may still retain. It only ever
 * advances. A retention prune drops consumed entries strictly below
 * it; `enqueueInbox` refuses any inbound strictly below it.
 */
const WatermarkEnvelope = type({
  watermark: "number >= 0",
  "+": "ignore",
});

export type ClaimCheckEnvelope = typeof ClaimCheckEnvelope.infer;
export type ConsumedEnvelope = typeof ConsumedEnvelope.infer;
export type WatermarkEnvelope = typeof WatermarkEnvelope.infer;

type MessageIdentityFields = {
  messageId: string;
  authenticatedSender?: string;
  deliveryKey?: string;
};

/**
 * The identity a claim-check entry is filed and de-duplicated under: its
 * delivery key when it carries one, else its bare Message-ID. The envelope
 * states which form it is; the identity string's shape never decides it,
 * because a Message-ID can look like a delivery key.
 */
export function claimCheckIdentity(envelope: MessageIdentityFields): string {
  return envelope.deliveryKey ?? envelope.messageId;
}

/**
 * Check that an envelope's identity fields agree: a sender-scoped entry
 * carries both `authenticatedSender` and `deliveryKey`, and the key is the
 * one derived from the sender and the Message-ID, which binds the filename
 * to both. A legacy entry carries neither. Returns a rejection reason, or
 * `null` when the fields agree.
 */
async function checkEnvelopeIdentity(
  envelope: MessageIdentityFields,
): Promise<string | null> {
  const { authenticatedSender, deliveryKey, messageId } = envelope;
  if (authenticatedSender === undefined && deliveryKey === undefined) {
    return null;
  }
  if (authenticatedSender === undefined || deliveryKey === undefined) {
    return "carries only one of authenticatedSender and deliveryKey";
  }
  if (authenticatedSender.includes("\0")) {
    return "authenticatedSender contains NUL";
  }
  if (
    deliveryKey !== (await deriveDeliveryKey(authenticatedSender, messageId))
  ) {
    return `deliveryKey ${JSON.stringify(deliveryKey)} is not the key of its authenticatedSender and messageId`;
  }
  return null;
}

/**
 * Whether two envelopes name the same message: equal Message-ID, sender and
 * delivery key, each by presence and by value. Equal identities alone are not
 * enough, because a legacy identity and a delivery key can be one string.
 */
function sameMessage(
  a: MessageIdentityFields,
  b: MessageIdentityFields,
): boolean {
  return (
    a.messageId === b.messageId &&
    a.authenticatedSender === b.authenticatedSender &&
    a.deliveryKey === b.deliveryKey
  );
}

/**
 * Parse an inbox or processing filename into its receivedAt and identity,
 * or `null` when the name does not have the queue shape.
 */
export function parseQueueFilename(
  name: string,
): { receivedAt: number; identity: string } | null {
  const match = QUEUE_FILENAME_RE.exec(name);
  if (match?.[1] === undefined || match[2] === undefined) return null;
  return { receivedAt: Number.parseInt(match[1], 10), identity: match[2] };
}

/**
 * The queue entry filed under exactly `identity`. A suffix match would also
 * take `<receivedAt>-x-<identity>.json`, whose identity is `x-<identity>`.
 */
function findQueueEntry<T extends { name: string }>(
  entries: readonly T[],
  identity: string,
): T | undefined {
  return entries.find((e) => parseQueueFilename(e.name)?.identity === identity);
}

/**
 * Terminal event discriminators mapped to the `workflow_run.status` value
 * each settles the run into. A run whose log contains an entry with one of
 * these `type` values must not receive any event with a strictly greater
 * seq.
 *
 * This map is a hand-rolled copy of the runtime's terminal-run vocabulary
 * (`isTerminalRunPhase` in `@intx/workflow` state-machine `state.ts`,
 * re-exported from the state-machine index and consumed by `transition.ts`),
 * duplicated here because `@intx/hub-sessions` must not depend on
 * `@intx/workflow`. It is the sole authority for that vocabulary and MUST
 * stay in sync with the canonical runtime definition:
 * if the runtime adds or removes a terminal run phase, update this map too.
 * Drift silently reopens the restore-time double-driver collision that
 * `scanRunsForBoot` (below) exists to prevent.
 */
type TerminalRunStatus = "completed" | "failed" | "cancelled";

const TERMINAL_EVENT_STATUS: ReadonlyMap<string, TerminalRunStatus> = new Map([
  ["RunCompleted", "completed"],
  ["RunFailed", "failed"],
  ["RunCancelled", "cancelled"],
]);

/**
 * Membership set of terminal event types, derived from
 * `TERMINAL_EVENT_STATUS` so it always covers exactly the mapped types and
 * the two cannot drift apart.
 */
const TERMINAL_EVENT_TYPES = new Set<string>(TERMINAL_EVENT_STATUS.keys());

/**
 * Classify a workflow-run event type against the terminal-status vocabulary.
 * `TERMINAL_EVENT_STATUS` is the sole authority (see above), so a type absent
 * from it is by definition not terminal: no separate membership set is
 * consulted and no "unmapped terminal type" case can arise.
 */
export function classifyTerminalEvent(
  eventType: string,
): { terminal: true; status: TerminalRunStatus } | { terminal: false } {
  const status = TERMINAL_EVENT_STATUS.get(eventType);
  return status === undefined
    ? { terminal: false }
    : { terminal: true, status };
}

/**
 * True when a blob is absent from the prior tree -- i.e. this commit is the
 * one that authored it. Consumers act only on a newly-added blob; a blob
 * already present in the prior tree was carried forward unchanged by a
 * compaction commit and must not be re-acted upon.
 */
async function blobIsNewlyAdded(
  blobPath: string,
  prior: TreeListing,
): Promise<boolean> {
  return (await blobOidAt(prior, blobPath)) === null;
}

/**
 * Recognised CancelRequested origins. Mirrors the workflow package's
 * `CANCEL_ORIGINS` vocabulary; inlined here so the substrate does
 * not depend on `@intx/workflow`.
 */
const CANCEL_REQUESTED_ORIGINS = new Set<string>([
  "self",
  "supervisor-drain",
  "supervisor-operator",
  "hub-admin",
]);

/**
 * Per-origin signing-principal kind. `hub-admin` is the only origin
 * a `hub` principal may mint; the other three originate inside the
 * supervisor's trust boundary (the supervisor signs `self` on behalf
 * of the workflow-process since the child has no asymmetric keypair,
 * and signs the `supervisor-drain` / `supervisor-operator` audit-
 * distinction
 * cases for itself). Lookup misses fail the push.
 */
const CANCEL_ORIGIN_TO_PRINCIPAL_KIND: ReadonlyMap<string, string> = new Map([
  ["self", "supervisor"],
  ["supervisor-drain", "supervisor"],
  ["supervisor-operator", "supervisor"],
  ["hub-admin", "hub"],
]);

/**
 * Cross-event shape carried by every blob committed under
 * `runs/<runId>/events/`. The discriminator field on disk is `type`,
 * matching the convention used by the substrate's `subscribeKind`
 * helper and the workflow-host scheduler.
 */
const EventEnvelope = type({
  type: "string",
  seq: "number >= 0",
  "+": "ignore",
});

/**
 * Structural validator for the `CancelRequested` payload's
 * cancellation-specific fields. The kind handler verifies the origin
 * is a known CancelOrigin and the reason is a non-empty string; the
 * principal-vs-origin map collapses because every origin is
 * supervisor-signed in this design.
 */
const CancelRequestedFields = type({
  origin: "string",
  reason: "string > 0",
  "+": "ignore",
});

const SidecarPrincipal = type({
  kind: "'sidecar'",
  agentId: "string",
});

const WorkflowProcessPrincipal = type({
  kind: "'workflow-process'",
  anchorRunId: "string",
  "runId?": "string",
});

const SupervisorPrincipal = type({
  kind: "'supervisor'",
  anchorRunId: "string",
});

type RunEventBlob = {
  runId: string;
  filename: string;
  filenameSeq: number;
  blobPath: string;
};

/**
 * Resolve the substrate's `changedPathPrefixes` into the set of run ids
 * the commit could have touched, or `undefined` to validate every run.
 *
 * Returns `undefined` (validate-all) when the substrate could not bound
 * the change set, or when a change prefix reaches into `runs/` without
 * naming a specific run (`runs` or `runs/` alone). A change prefix that
 * never touches `runs/` -- e.g. a claim-check write under `addresses/`
 * -- contributes no run ids; an empty result set means the commit
 * touched no run, so the per-run walks legitimately validate nothing.
 * A prefix inside a run's `steps/` subtree contributes no run id either:
 * it cannot reach the run's events, blobs, or mail parts, which the steps
 * walk leaves to these per-run walks.
 */
function runScopeFromChangedPrefixes(
  changedPathPrefixes: ReadonlySet<string> | undefined,
): Set<string> | undefined {
  if (changedPathPrefixes === undefined) return undefined;
  const runIds = new Set<string>();
  for (const prefix of changedPathPrefixes) {
    const parsed = parseRunChangePrefix(prefix);
    if (parsed === "unbounded") return undefined;
    if (parsed === null || parsed.withinSteps) continue;
    runIds.add(parsed.runId);
  }
  return runIds;
}

/**
 * The steps a commit could have touched, per run: a run id maps to the set
 * of URL-encoded step segments changed under its `steps/` subtree, or to
 * `"all"` when the change covers the run's whole `steps/` subtree. Returns
 * `undefined` (validate every run's steps) under the same conditions as
 * `runScopeFromChangedPrefixes`.
 */
function stepScopeFromChangedPrefixes(
  changedPathPrefixes: ReadonlySet<string> | undefined,
): Map<string, Set<string> | "all"> | undefined {
  if (changedPathPrefixes === undefined) return undefined;
  const scope = new Map<string, Set<string> | "all">();
  for (const prefix of changedPathPrefixes) {
    const parsed = parseRunChangePrefix(prefix);
    if (parsed === "unbounded") return undefined;
    if (parsed === null) continue;
    const current = scope.get(parsed.runId);
    if (current === "all") continue;
    if (!parsed.withinSteps || parsed.stepSegment === null) {
      scope.set(parsed.runId, "all");
      continue;
    }
    const segments = current ?? new Set<string>();
    segments.add(parsed.stepSegment);
    scope.set(parsed.runId, segments);
  }
  return scope;
}

/**
 * Classify one changed-path prefix against the `runs/` layout: `null` when
 * it lies outside `runs/`, `"unbounded"` when it reaches into `runs/`
 * without naming a run, and otherwise the run it names plus whether it lies
 * within that run's `steps/` subtree (and which step segment, when it names
 * one). A component only counts as named once the prefix carries its
 * trailing slash: `runs/abc` is also a string prefix of `runs/abcd/`, so it
 * names no single run.
 */
function parseRunChangePrefix(prefix: string):
  | null
  | "unbounded"
  | {
      runId: string;
      withinSteps: boolean;
      stepSegment: string | null;
    } {
  const runsPrefix = `${WORKFLOW_RUN_RUNS_PREFIX}/`;
  if (prefix === WORKFLOW_RUN_RUNS_PREFIX || prefix === runsPrefix) {
    return "unbounded";
  }
  if (!prefix.startsWith(runsPrefix)) return null;
  const rest = prefix.slice(runsPrefix.length);
  const runSlash = rest.indexOf("/");
  if (runSlash <= 0) return "unbounded";
  const runId = rest.slice(0, runSlash);
  const inRun = rest.slice(runSlash + 1);
  const stepsDir = `${WORKFLOW_RUN_STEPS_DIR}/`;
  if (!inRun.startsWith(stepsDir)) {
    return { runId, withinSteps: false, stepSegment: null };
  }
  const inSteps = inRun.slice(stepsDir.length);
  const stepSlash = inSteps.indexOf("/");
  return {
    runId,
    withinSteps: true,
    stepSegment: stepSlash <= 0 ? null : inSteps.slice(0, stepSlash),
  };
}

/**
 * Build the (runId → events[]) map by walking the prospective tree.
 * The substrate's listDir yields names directly under the given
 * directory, so the walk is `runs/` → run-id subdirs → `events/` →
 * event filenames. Filenames outside the `<seq>.json` shape fail the
 * push. When `scopeRunIds` is supplied, only those runs are walked --
 * see the substrate's `changedPathPrefixes` contract.
 */
async function enumerateEventBlobs(
  listDir: (path: string) => Promise<string[]>,
  scopeRunIds?: ReadonlySet<string>,
): Promise<
  | { ok: true; runs: Map<string, RunEventBlob[]> }
  | { ok: false; reason: string }
> {
  const runs = new Map<string, RunEventBlob[]>();
  // When the substrate bounds the commit's change set to a specific set
  // of runs, walk only those `runs/<runId>/` directories instead of
  // listing every run. An untouched run is carried forward
  // byte-identical by the substrate's prefix-preserving commit, so its
  // per-run invariants -- already validated when it was written --
  // cannot change. `scopeRunIds` may name a run absent from the tree
  // (e.g. a prior-tree walk for a run the prospective tree dropped);
  // `listDir` on a missing directory returns `[]`, which the
  // empty-children guards below handle.
  const runIds =
    scopeRunIds === undefined
      ? await listDir(WORKFLOW_RUN_RUNS_PREFIX)
      : Array.from(scopeRunIds);
  for (const runId of runIds) {
    const runDirPath = `${WORKFLOW_RUN_RUNS_PREFIX}/${runId}`;
    const runChildren = await listDir(runDirPath);
    // A scoped run id can name a run that is absent from the tree being
    // walked -- the substrate's change set is the union of prospective
    // and prior touched runs, so the prospective walk may receive a run
    // that exists only in the prior tree (and vice versa). An absent run
    // directory lists as empty; skip it here so only runs actually
    // present in this tree are validated. The unscoped walk never
    // reaches this branch because its run ids come from listing the
    // present `runs/` directory.
    if (scopeRunIds !== undefined && runChildren.length === 0) continue;
    const offender = runChildren.find((c) => !RUN_DIR_ALLOWED_CHILDREN.has(c));
    if (offender !== undefined) {
      return {
        ok: false,
        reason: `run directory ${runDirPath} contains unexpected entry ${JSON.stringify(offender)}; only "${WORKFLOW_RUN_EVENTS_DIR}", "${WORKFLOW_RUN_BLOBS_DIR}", "${WORKFLOW_RUN_EVENTS_FILE}", "${WORKFLOW_RUN_GRANTS_FILE}", "${WORKFLOW_RUN_PARTS_DIR}", and "${WORKFLOW_RUN_STEPS_DIR}" are allowed`,
      };
    }
    const hasCombined = runChildren.includes(WORKFLOW_RUN_EVENTS_FILE);
    const hasPerEvent = runChildren.includes(WORKFLOW_RUN_EVENTS_DIR);
    if (hasCombined && hasPerEvent) {
      return {
        ok: false,
        reason: `run directory ${runDirPath} carries both a combined "${WORKFLOW_RUN_EVENTS_FILE}" and a per-event "${WORKFLOW_RUN_EVENTS_DIR}" subtree`,
      };
    }
    // A sealed (combined) run carries no per-event entries; it is validated
    // by the combined-form path, not this per-event enumeration.
    if (hasCombined) continue;
    if (!hasPerEvent) {
      // The pre-first-event window: `grants.json` (the hub's `run.grants`
      // frame writes grants ahead of the trigger), `parts/` (the
      // supervisor commits inbound-mail mail part bytes before firing the
      // trigger), and `steps/` (step state is independent of the event log)
      // may all land before the child emits its first event. Carry such a
      // run forward untouched -- there is no event log to enumerate yet, and
      // the mail parts and steps subtrees are validated by their own walks.
      // Any other events-less shape (e.g. a bare `blobs/` with no events)
      // remains rejected below.
      const nonPreEvent = runChildren.filter(
        (c) =>
          c !== WORKFLOW_RUN_GRANTS_FILE &&
          c !== WORKFLOW_RUN_PARTS_DIR &&
          c !== WORKFLOW_RUN_STEPS_DIR,
      );
      if (nonPreEvent.length === 0) {
        continue;
      }
      return {
        ok: false,
        reason: `run directory ${runDirPath} is missing required "${WORKFLOW_RUN_EVENTS_DIR}" subdirectory`,
      };
    }
    const eventsDirPath = `${runDirPath}/${WORKFLOW_RUN_EVENTS_DIR}`;
    const filenames = await listDir(eventsDirPath);
    const entries: RunEventBlob[] = [];
    for (const filename of filenames) {
      const match = EVENT_FILENAME_RE.exec(filename);
      if (match === null) {
        return {
          ok: false,
          reason: `event filename ${eventsDirPath}/${filename} does not match <seq>.json`,
        };
      }
      const seqStr = match[1];
      if (seqStr === undefined) {
        return {
          ok: false,
          reason: `event filename ${eventsDirPath}/${filename} produced no seq capture`,
        };
      }
      entries.push({
        runId,
        filename,
        filenameSeq: Number.parseInt(seqStr, 10),
        blobPath: `${eventsDirPath}/${filename}`,
      });
    }
    entries.sort((a, b) => a.filenameSeq - b.filenameSeq);
    runs.set(runId, entries);
  }
  return { ok: true, runs };
}

/**
 * Validate the prospective tree's combined-form (sealed) runs and return
 * the set of run ids that legitimately carry a combined `events.jsonl`.
 * The deletion-direction guard uses that set to allow a run's per-event
 * files to disappear when (and only when) they were folded into the
 * combined file under this same validation.
 *
 * Three prior states are accepted:
 *   - prior already combined  -> the sealed file is immutable; prospective
 *     bytes must equal prior bytes.
 *   - prior per-event         -> the compaction transition; the combined
 *     file must be the byte-for-byte fold of the prior per-event blobs in
 *     seq order. This is the audit-integrity boundary: a loose check here
 *     would let compaction silently rewrite history.
 *   - prior absent            -> a freshly-delivered sealed run (e.g. a
 *     pack receive); its own structure is validated.
 */
async function validateCombinedEventRuns(
  listDir: (path: string) => Promise<string[]>,
  readBlob: (path: string) => Promise<Uint8Array>,
  priorListDir: (path: string) => Promise<string[]>,
  priorReadBlob: (path: string) => Promise<Uint8Array | null>,
  prospectiveListing: TreeListing,
  priorListing: TreeListing,
  scopeRunIds: ReadonlySet<string> | undefined,
): Promise<
  | {
      ok: true;
      combinedRunIds: Set<string>;
      accepted: AcceptedWorkflowDispatch[];
    }
  | { ok: false; reason: string }
> {
  const combinedRunIds = new Set<string>();
  // A run that arrives sealed had no event checked one by one, so its
  // dispatches come from its combined log.
  const accepted: AcceptedWorkflowDispatch[] = [];
  const runIds =
    scopeRunIds === undefined
      ? await listDir(WORKFLOW_RUN_RUNS_PREFIX)
      : Array.from(scopeRunIds);
  for (const runId of runIds) {
    const runDirPath = `${WORKFLOW_RUN_RUNS_PREFIX}/${runId}`;
    const children = await listDir(runDirPath);
    if (!children.includes(WORKFLOW_RUN_EVENTS_FILE)) continue;
    const combinedPath = `${runDirPath}/${WORKFLOW_RUN_EVENTS_FILE}`;

    const priorChildren = await priorListDir(runDirPath);
    if (priorChildren.includes(WORKFLOW_RUN_EVENTS_FILE)) {
      // The sealed file is one blob. A tree on either side has no bytes
      // to hold immutable, and the retained-blob check below would pass
      // it as newly added.
      for (const [side, listing] of [
        ["prospective", prospectiveListing],
        ["prior", priorListing],
      ] as const) {
        const entry = await entryAt(listing, combinedPath);
        if (entry?.type !== "blob") {
          return {
            ok: false,
            reason: `combined event log ${combinedPath} for run ${runId} is ${describeEntry(entry)} in the ${side} tree; a sealed event log is one blob`,
          };
        }
      }
      // Sealed once, immutable thereafter.
      const immutable = await checkRetainedBlobUnchanged(
        combinedPath,
        prospectiveListing,
        priorListing,
        "event",
        "event blobs are append-only",
      );
      if (!immutable.ok) return immutable;
    } else if (priorChildren.includes(WORKFLOW_RUN_EVENTS_DIR)) {
      const combinedBytes = await readBlob(combinedPath);
      const content = new TextDecoder().decode(combinedBytes);
      const structure = checkCombinedStructure(runId, combinedPath, content);
      if (!structure.ok) return structure;
      const fold = await checkCompactionFold(
        runId,
        runDirPath,
        combinedBytes,
        priorListDir,
        priorReadBlob,
      );
      if (!fold.ok) return fold;
    } else {
      const content = new TextDecoder().decode(await readBlob(combinedPath));
      const structure = checkCombinedStructure(runId, combinedPath, content);
      if (!structure.ok) return structure;
      for (const [index, line] of splitCombinedEventLog(content).entries()) {
        const linePath = `${combinedPath}:${String(index + 1)}`;
        let dispatch: Omit<AcceptedWorkflowDispatch, "runId"> | null;
        try {
          dispatch = acceptedDispatchOf(JSON.parse(line), linePath);
        } catch (cause) {
          return {
            ok: false,
            reason: cause instanceof Error ? cause.message : String(cause),
          };
        }
        if (dispatch !== null) accepted.push({ runId, ...dispatch });
      }
    }
    combinedRunIds.add(runId);
  }
  return { ok: true, combinedRunIds, accepted };
}

/**
 * The audit-integrity bridge. A compaction commit replaces a run's prior
 * `events/<seq>.json` files with one combined file; this asserts the
 * combined file reproduces those prior blobs' bytes verbatim, in seq
 * order, with nothing added, dropped, reordered, or mutated. It rebuilds
 * the expected combined bytes from the prior tree through the same encoder
 * the writer uses, so the two cannot drift, and compares for exact
 * equality.
 */
async function checkCompactionFold(
  runId: string,
  runDirPath: string,
  combinedBytes: Uint8Array,
  priorListDir: (path: string) => Promise<string[]>,
  priorReadBlob: (path: string) => Promise<Uint8Array | null>,
): Promise<ValidatePushResult> {
  const priorEventsDir = `${runDirPath}/${WORKFLOW_RUN_EVENTS_DIR}`;
  const priorEntries: { seq: number; path: string }[] = [];
  for (const filename of await priorListDir(priorEventsDir)) {
    const match = EVENT_FILENAME_RE.exec(filename);
    if (match === null || match[1] === undefined) {
      return {
        ok: false,
        reason: `prior event filename ${priorEventsDir}/${filename} does not match <seq>.json; cannot validate compaction of run ${runId}`,
      };
    }
    priorEntries.push({
      seq: Number.parseInt(match[1], 10),
      path: `${priorEventsDir}/${filename}`,
    });
  }
  priorEntries.sort((a, b) => a.seq - b.seq);
  const priorBlobs: Uint8Array[] = [];
  for (const entry of priorEntries) {
    const bytes = await priorReadBlob(entry.path);
    if (bytes === null) {
      return {
        ok: false,
        reason: `prior event ${entry.path} is unreadable; cannot validate compaction of run ${runId}`,
      };
    }
    priorBlobs.push(bytes);
  }
  // Byte equality, not decoded-string equality: each event is signed over
  // its own bytes, so the sealed file must be the verbatim concatenation
  // of the prior blobs, not merely decode-equivalent to it.
  const expected = encodeCombinedEventLog(priorBlobs);
  const sameBytes =
    combinedBytes.byteLength === expected.byteLength &&
    combinedBytes.every((b, i) => b === expected[i]);
  if (!sameBytes) {
    return {
      ok: false,
      reason: `run ${runId} compaction does not fold its prior events verbatim: ${runDirPath}/${WORKFLOW_RUN_EVENTS_FILE} must equal the run's prior events/<seq>.json blobs joined in seq order`,
    };
  }
  return { ok: true };
}

/**
 * Validate a combined event log's own structure: every line a valid event
 * envelope, contiguous seqs, exactly one terminal event and it is last
 * (so a sealed run is genuinely terminal). Used for a sealed run with no
 * prior per-event form to bridge against.
 */
function checkCombinedStructure(
  runId: string,
  combinedPath: string,
  content: string,
): ValidatePushResult {
  const lines = splitCombinedEventLog(content);
  if (lines.length === 0) {
    return { ok: false, reason: `combined event log ${combinedPath} is empty` };
  }
  let baseSeq: number | null = null;
  let terminalSeq: number | null = null;
  for (const [i, line] of lines.entries()) {
    let body: unknown;
    try {
      body = JSON.parse(line);
    } catch {
      return {
        ok: false,
        reason: `combined event log ${combinedPath} line ${String(i)} is not valid JSON`,
      };
    }
    const validated = EventEnvelope(body);
    if (validated instanceof type.errors) {
      return {
        ok: false,
        reason: `combined event log ${combinedPath} line ${String(i)} envelope invalid: ${validated.summary}`,
      };
    }
    if (baseSeq === null) {
      baseSeq = validated.seq;
    } else if (validated.seq !== baseSeq + i) {
      return {
        ok: false,
        reason: `combined event log ${combinedPath} has a sequence gap at line ${String(i)} (expected seq ${String(baseSeq + i)}, got ${String(validated.seq)})`,
      };
    }
    if (terminalSeq !== null) {
      return {
        ok: false,
        reason: `combined event log ${combinedPath} has an event at seq ${String(validated.seq)} after terminal at seq ${String(terminalSeq)}`,
      };
    }
    if (TERMINAL_EVENT_TYPES.has(validated.type)) {
      terminalSeq = validated.seq;
    }
  }
  if (terminalSeq === null) {
    return {
      ok: false,
      reason: `combined event log ${combinedPath} for run ${runId} has no terminal event; only a terminated run is sealed`,
    };
  }
  return { ok: true };
}

type RunBlobEntry = {
  runId: string;
  filename: string;
  blobPath: string;
};

/**
 * Walk every `runs/<runId>/blobs/` directory and validate each blob
 * filename matches the sha256-hex shape the production `BlobSubstrate`
 * adapter writes. The `blobs/` subdirectory itself is optional: a run
 * that has not yet spilled an output to a blob never produces a
 * `blobs/` directory, and a run with only inline-encoded outputs never
 * will. Returns the flat list of blob entries so the caller can apply
 * immutability checks against the prior tree.
 */
async function enumerateRunBlobs(
  listDir: (path: string) => Promise<string[]>,
  scopeRunIds?: ReadonlySet<string>,
): Promise<
  { ok: true; blobs: RunBlobEntry[] } | { ok: false; reason: string }
> {
  const out: RunBlobEntry[] = [];
  // See enumerateEventBlobs: a defined `scopeRunIds` walks only the
  // commit's touched runs; an untouched run's blobs are carried forward
  // byte-identical and were validated when written.
  const runIds =
    scopeRunIds === undefined
      ? await listDir(WORKFLOW_RUN_RUNS_PREFIX)
      : Array.from(scopeRunIds);
  for (const runId of runIds) {
    const runDirPath = `${WORKFLOW_RUN_RUNS_PREFIX}/${runId}`;
    const runChildren = await listDir(runDirPath);
    if (!runChildren.includes(WORKFLOW_RUN_BLOBS_DIR)) continue;
    const blobsDirPath = `${runDirPath}/${WORKFLOW_RUN_BLOBS_DIR}`;
    const filenames = await listDir(blobsDirPath);
    for (const filename of filenames) {
      if (!BLOB_FILENAME_RE.test(filename)) {
        return {
          ok: false,
          reason: `blob filename ${blobsDirPath}/${filename} does not match a lowercase 64-character sha256 hex string`,
        };
      }
      out.push({
        runId,
        filename,
        blobPath: `${blobsDirPath}/${filename}`,
      });
    }
  }
  return { ok: true, blobs: out };
}

type RunPartEntry = {
  runId: string;
  messageSegment: string;
  filename: string;
  blobPath: string;
};

/**
 * Walk every `runs/<runId>/parts/<messageSegment>/` directory and
 * validate each entry: the `<messageSegment>` is a URL-encoded claim-check
 * identity (see `claimCheckIdentity`) that must round-trip cleanly (the
 * same canonical-encoding discipline the claim-check `addresses/` subtree
 * enforces) and stay within the path-component byte cap, must be a
 * directory rather than a dangling blob, and
 * each filename matches the `<index>-<name>` shape within the same cap. The
 * `parts/` subdirectory is optional: a run that never received a
 * non-text inbound message never produces one. Returns the flat entry list
 * so the caller can apply immutability checks against the prior tree,
 * exactly as it does for blobs.
 */
async function enumerateRunParts(
  listing: TreeListing,
  scopeRunIds?: ReadonlySet<string>,
): Promise<
  { ok: true; parts: RunPartEntry[] } | { ok: false; reason: string }
> {
  const out: RunPartEntry[] = [];
  // See enumerateRunBlobs: a defined `scopeRunIds` walks only the commit's
  // touched runs; an untouched run's mail parts are carried forward
  // byte-identical and were validated when written.
  const runIds =
    scopeRunIds === undefined
      ? Array.from((await listing(WORKFLOW_RUN_RUNS_PREFIX)).keys())
      : Array.from(scopeRunIds);
  for (const runId of runIds) {
    const runDirPath = `${WORKFLOW_RUN_RUNS_PREFIX}/${runId}`;
    if (!(await listing(runDirPath)).has(WORKFLOW_RUN_PARTS_DIR)) continue;
    const partsDirPath = `${runDirPath}/${WORKFLOW_RUN_PARTS_DIR}`;
    for (const messageSegment of (await listing(partsDirPath)).keys()) {
      const roundTrip = checkUrlSegmentRoundTrip(messageSegment);
      if (!roundTrip.ok) {
        return {
          ok: false,
          reason: `mail part message ${roundTrip.reason} under ${partsDirPath}`,
        };
      }
      if (
        mailPartComponentByteLength(messageSegment) >
        MAX_MAIL_PART_PATH_COMPONENT_BYTES
      ) {
        return {
          ok: false,
          reason: `mail part message segment ${JSON.stringify(messageSegment)} under ${partsDirPath} exceeds the ${String(MAX_MAIL_PART_PATH_COMPONENT_BYTES)}-byte path-component limit`,
        };
      }
      const messageDirPath = `${partsDirPath}/${messageSegment}`;
      const files = await listing(messageDirPath);
      // A message segment must be a directory carrying at least one
      // mail part file. An empty listing means either a dangling blob
      // committed directly at `parts/<segment>` (the substrate lists a
      // blob path as empty) or an empty directory; both are rejected so
      // untrusted inbound content has no silent-accept path.
      if (files.size === 0) {
        return {
          ok: false,
          reason: `mail part message segment ${JSON.stringify(messageSegment)} under ${partsDirPath} is not a directory carrying mail part files`,
        };
      }
      for (const [filename, file] of files) {
        if (!PART_FILENAME_RE.test(filename)) {
          return {
            ok: false,
            reason: `mail part filename ${messageDirPath}/${filename} does not match <index>-<name>`,
          };
        }
        if (
          mailPartComponentByteLength(filename) >
          MAX_MAIL_PART_PATH_COMPONENT_BYTES
        ) {
          return {
            ok: false,
            reason: `mail part filename ${messageDirPath}/${filename} exceeds the ${String(MAX_MAIL_PART_PATH_COMPONENT_BYTES)}-byte path-component limit`,
          };
        }
        // Each mail part entry must be a leaf blob, not a nested directory.
        // The `<index>-<name>` shape is permissive (`.+`), so a directory
        // named e.g. `0-foo` would otherwise pass and admit an arbitrarily
        // nested subtree, breaking the one-file-per-mail-part invariant and
        // driving the immutability resolver to a tree path, which it
        // refuses by a throw.
        const filePath = `${messageDirPath}/${filename}`;
        if (file.type !== "blob") {
          return {
            ok: false,
            reason: `mail part ${filePath} is a directory; each mail part must be a single file`,
          };
        }
        out.push({
          runId,
          messageSegment,
          filename,
          blobPath: filePath,
        });
      }
    }
  }
  return { ok: true, parts: out };
}

/**
 * Validate the per-run `parts/` subtree's immutability against the
 * prior tree, both directions, mirroring the blobs walk. Mail part files
 * are write-once. A path present in the prior tree must carry the same git
 * blob OID in the prospective tree: unlike `blobs/`, a mail part filename
 * is `<index>-<name>` (not a content hash), so the same path can carry
 * different bytes -- the OID compare is the load-bearing immutability guard,
 * and comparing the OID git already computed avoids re-reading tens of MB of
 * mail part bytes on every commit that merely touches the run. A prior path
 * must reappear (no deletion): run reclaim drops the whole `runs/<runId>/`
 * subtree outside `validatePush`, so a partial mail part deletion is always
 * a violation. Structural shape is enforced by `enumerateRunParts`.
 */
async function validateRunPartsSubtree(args: {
  prospectiveListing: TreeListing;
  priorListing: TreeListing;
  scopeRunIds: ReadonlySet<string> | undefined;
}): Promise<ValidatePushResult> {
  const prospective = await enumerateRunParts(
    args.prospectiveListing,
    args.scopeRunIds,
  );
  if (!prospective.ok) return prospective;
  const prior = await enumerateRunParts(args.priorListing, args.scopeRunIds);
  if (!prior.ok) {
    return {
      ok: false,
      reason: `prior tree's mail parts subtree is structurally invalid: ${prior.reason}`,
    };
  }

  const prospectiveOid = makeListingOidResolver(
    "prospective",
    args.prospectiveListing,
  );
  const priorOid = makeListingOidResolver("prior", args.priorListing);

  const prospectivePaths = new Set(prospective.parts.map((e) => e.blobPath));
  const priorPaths = new Set(prior.parts.map((e) => e.blobPath));

  for (const entry of prospective.parts) {
    if (!priorPaths.has(entry.blobPath)) continue; // newly added
    const [next, before] = await Promise.all([
      prospectiveOid(entry.blobPath),
      priorOid(entry.blobPath),
    ]);
    if (next !== before) {
      return {
        ok: false,
        reason: `mail part ${entry.blobPath} bytes diverge from the prior tree (blob OID ${next} vs ${before}); mail part files are immutable once written`,
      };
    }
  }
  for (const entry of prior.parts) {
    if (prospectivePaths.has(entry.blobPath)) continue;
    return {
      ok: false,
      reason: `mail part ${entry.blobPath} present in the prior tree is missing from the prospective tree; mail part files are immutable once written`,
    };
  }
  return { ok: true };
}

/** A WAL bucket directory name: a decimal integer. */
const STEP_STATE_WAL_BUCKET_RE = /^(0|[1-9][0-9]*)$/;

/** A WAL entry filename: `<seq>.json` with a decimal seq. */
const STEP_STATE_WAL_ENTRY_RE = /^(0|[1-9][0-9]*)\.json$/;

type StepsWalkArgs = {
  listDir: (path: string) => Promise<string[]>;
  readBlob: (path: string) => Promise<Uint8Array>;
  priorListDir: (path: string) => Promise<string[]>;
  prospectiveListing: TreeListing;
  priorListing: TreeListing;
};

/**
 * Validate the per-run `steps/` subtree (see `WORKFLOW_RUN_STEPS_DIR`) for
 * the steps `scope` names, or every run's steps when it is `undefined`.
 * Each `steps/<segment>` must round-trip URL-encoding and hold a `state/`
 * directory, a seed (`WORKFLOW_RUN_STEP_SEED_FILE`), or both. The state
 * directory follows the step-state layout: the checkpoint pair, present
 * together or not at all, and `wal/<bucket>/<seq>.json` entries whose
 * bucket matches their seq and whose seqs run contiguously from the
 * checkpoint's. State blobs this commit added or changed must carry the
 * step-state JSON envelope, a WAL entry's `seq` must match its filename,
 * and a changed checkpoint pair must agree on its turn count. The state is
 * mutable, so for it the prior tree only decides which blobs changed. A
 * seed is not: only the Hub adds one (`principal` of kind `hub`, which also
 * carries a replayed history onto a sidecar), it must be a valid
 * `StepStateSnapshot`, and one in the prior tree must survive byte for byte.
 */
async function validateRunStepsSubtree(
  args: StepsWalkArgs & {
    scope: ReadonlyMap<string, ReadonlySet<string> | "all"> | undefined;
    principal: Principal;
  },
): Promise<ValidatePushResult> {
  const changed = createStepStateChangeCheck(args);
  // Unscoped, the prior tree's runs are walked too, so that dropping a whole
  // run directory cannot take a seed with it unchecked.
  const runIds =
    args.scope === undefined
      ? new Set([
          ...(await args.listDir(WORKFLOW_RUN_RUNS_PREFIX)),
          ...(await args.priorListDir(WORKFLOW_RUN_RUNS_PREFIX)),
        ])
      : args.scope.keys();
  for (const runId of runIds) {
    const runDirPath = `${WORKFLOW_RUN_RUNS_PREFIX}/${runId}`;
    const stepsDirPath = `${runDirPath}/${WORKFLOW_RUN_STEPS_DIR}`;
    if (await isStepsSubtreeUnchanged(args, stepsDirPath)) {
      continue;
    }
    const scoped = args.scope?.get(runId);
    const inScope = (segment: string) =>
      scoped === undefined || scoped === "all" || scoped.has(segment);
    const retained = await checkStepSeedsRetained(args, stepsDirPath, inScope);
    if (!retained.ok) return retained;
    if (!(await args.listDir(runDirPath)).includes(WORKFLOW_RUN_STEPS_DIR)) {
      continue;
    }
    const present = await args.listDir(stepsDirPath);
    if (present.length === 0) {
      return {
        ok: false,
        reason: `${stepsDirPath} is not a directory of step state`,
      };
    }
    for (const segment of present.filter(inScope)) {
      const result = await validateStepStateDir(
        args,
        changed,
        stepsDirPath,
        segment,
        args.principal,
      );
      if (!result.ok) return result;
    }
  }
  return { ok: true };
}

/**
 * Whether a run's `steps/` subtree is the same tree object as in the prior
 * tree. Git is content-addressed, so every step directory and seed under it
 * is then exactly what the prior tree held, validated when it was written,
 * and a commit that only appends events need not walk it again. Both sides
 * must also list it as a directory, since an entry whose mode changed keeps
 * its object id.
 */
async function isStepsSubtreeUnchanged(
  args: StepsWalkArgs,
  stepsDirPath: string,
): Promise<boolean> {
  const [next, prior] = await Promise.all([
    entryAt(args.prospectiveListing, stepsDirPath),
    entryAt(args.priorListing, stepsDirPath),
  ]);
  if (next === undefined || next.oid !== prior?.oid) return false;
  const [nextSteps, priorSteps] = await Promise.all([
    args.listDir(stepsDirPath),
    args.priorListDir(stepsDirPath),
  ]);
  return nextSteps.length > 0 && priorSteps.length > 0;
}

/**
 * Reject a push that drops a seed the prior tree carries, whether it removes
 * the seed alone or the step or run directory holding it. That a surviving
 * seed kept its bytes is checked where the step directory is validated.
 */
async function checkStepSeedsRetained(
  args: StepsWalkArgs,
  stepsDirPath: string,
  inScope: (segment: string) => boolean,
): Promise<ValidatePushResult> {
  for (const segment of await args.priorListDir(stepsDirPath)) {
    if (!inScope(segment)) continue;
    const stepPath = `${stepsDirPath}/${segment}`;
    if (
      !(await args.priorListDir(stepPath)).includes(WORKFLOW_RUN_STEP_SEED_FILE)
    ) {
      continue;
    }
    if (!(await args.listDir(stepPath)).includes(WORKFLOW_RUN_STEP_SEED_FILE)) {
      return {
        ok: false,
        reason: `step seed ${stepPath}/${WORKFLOW_RUN_STEP_SEED_FILE} present in the prior tree is missing from the prospective tree; a step's seed is immutable once written`,
      };
    }
  }
  return { ok: true };
}

async function validateStepStateDir(
  args: StepsWalkArgs,
  changed: (blobPath: string) => Promise<boolean>,
  stepsDirPath: string,
  segment: string,
  principal: Principal,
): Promise<ValidatePushResult> {
  const roundTrip = checkUrlSegmentRoundTrip(segment);
  if (!roundTrip.ok) {
    return {
      ok: false,
      reason: `step ${roundTrip.reason} under ${stepsDirPath}`,
    };
  }
  const stepPath = `${stepsDirPath}/${segment}`;
  const stepChildren = await args.listDir(stepPath);
  if (stepChildren.length === 0) {
    return {
      ok: false,
      reason: `${stepPath} is not a directory of step state`,
    };
  }
  const unexpected = stepChildren.find(
    (child) =>
      child !== WORKFLOW_RUN_STEP_STATE_DIR &&
      child !== WORKFLOW_RUN_STEP_SEED_FILE,
  );
  if (unexpected !== undefined) {
    return {
      ok: false,
      reason: `step directory ${stepPath} contains unexpected entry ${JSON.stringify(unexpected)}; only "${WORKFLOW_RUN_STEP_STATE_DIR}" and "${WORKFLOW_RUN_STEP_SEED_FILE}" are allowed`,
    };
  }
  if (stepChildren.includes(WORKFLOW_RUN_STEP_SEED_FILE)) {
    const seedPath = `${stepPath}/${WORKFLOW_RUN_STEP_SEED_FILE}`;
    if (await changed(seedPath)) {
      if (
        (await args.priorListDir(stepPath)).includes(
          WORKFLOW_RUN_STEP_SEED_FILE,
        )
      ) {
        return {
          ok: false,
          reason: `step seed ${seedPath} diverges from the prior tree; a step's seed is immutable once written`,
        };
      }
      if (principal.kind !== "hub") {
        return {
          ok: false,
          reason: `step seed ${seedPath} was added by a ${JSON.stringify(principal.kind)} principal; only the Hub writes a step's seed`,
        };
      }
      const seed = await parseStepStateBlob(args, seedPath, StepStateSnapshot);
      if (!seed.ok) return seed;
    }
  }
  if (!stepChildren.includes(WORKFLOW_RUN_STEP_STATE_DIR)) {
    return { ok: true };
  }
  const statePath = `${stepPath}/${WORKFLOW_RUN_STEP_STATE_DIR}`;
  const stateChildren = await args.listDir(statePath);
  if (stateChildren.length === 0) {
    return {
      ok: false,
      reason: `${statePath} is not a directory of step state`,
    };
  }
  const allowed = [
    STEP_STATE_CHECKPOINT_FILE,
    STEP_STATE_CHECKPOINT_META_FILE,
    STEP_STATE_WAL_DIR,
  ];
  const offender = stateChildren.find((child) => !allowed.includes(child));
  if (offender !== undefined) {
    return {
      ok: false,
      reason: `step state ${statePath} contains unexpected entry ${JSON.stringify(offender)}; only "${STEP_STATE_CHECKPOINT_FILE}", "${STEP_STATE_CHECKPOINT_META_FILE}", and "${STEP_STATE_WAL_DIR}" are allowed`,
    };
  }
  const checkpointPath = `${statePath}/${STEP_STATE_CHECKPOINT_FILE}`;
  const metaPath = `${statePath}/${STEP_STATE_CHECKPOINT_META_FILE}`;
  const hasCheckpoint = stateChildren.includes(STEP_STATE_CHECKPOINT_FILE);
  if (
    hasCheckpoint !== stateChildren.includes(STEP_STATE_CHECKPOINT_META_FILE)
  ) {
    return {
      ok: false,
      reason: `step state ${statePath} carries only one of "${STEP_STATE_CHECKPOINT_FILE}" and "${STEP_STATE_CHECKPOINT_META_FILE}"; the checkpoint pair is written together`,
    };
  }

  const walEntries: { seq: number; path: string }[] = [];
  if (stateChildren.includes(STEP_STATE_WAL_DIR)) {
    const walPath = `${statePath}/${STEP_STATE_WAL_DIR}`;
    const buckets = await args.listDir(walPath);
    if (buckets.length === 0) {
      return { ok: false, reason: `${walPath} is not a directory` };
    }
    for (const bucket of buckets) {
      if (!STEP_STATE_WAL_BUCKET_RE.test(bucket)) {
        return {
          ok: false,
          reason: `step state WAL bucket ${walPath}/${bucket} is not a decimal bucket number`,
        };
      }
      const bucketPath = `${walPath}/${bucket}`;
      const files = await args.listDir(bucketPath);
      if (files.length === 0) {
        return { ok: false, reason: `${bucketPath} is not a directory` };
      }
      for (const file of files) {
        const match = STEP_STATE_WAL_ENTRY_RE.exec(file);
        const seqStr = match?.[1];
        if (seqStr === undefined) {
          return {
            ok: false,
            reason: `step state WAL entry ${bucketPath}/${file} does not match <seq>.json`,
          };
        }
        const seq = Number.parseInt(seqStr, 10);
        if (String(stepStateWalBucket(seq)) !== bucket) {
          return {
            ok: false,
            reason: `step state WAL entry ${bucketPath}/${file} belongs in bucket ${String(stepStateWalBucket(seq))}`,
          };
        }
        walEntries.push({ seq, path: `${bucketPath}/${file}` });
      }
    }
  }

  let checkpointSeq = 0;
  if (hasCheckpoint) {
    const meta = await parseStepStateBlob(
      args,
      metaPath,
      StepStateCheckpointMeta,
    );
    if (!meta.ok) return meta;
    checkpointSeq = meta.value.checkpointSeq;
    if ((await changed(metaPath)) || (await changed(checkpointPath))) {
      const checkpoint = await parseStepStateBlob(
        args,
        checkpointPath,
        StepStateCheckpoint,
      );
      if (!checkpoint.ok) return checkpoint;
      if (checkpoint.value.turns.length !== meta.value.turnCount) {
        return {
          ok: false,
          reason: `step state ${checkpointPath} carries ${String(checkpoint.value.turns.length)} turns but ${metaPath} reports turnCount ${String(meta.value.turnCount)}`,
        };
      }
    }
  }

  walEntries.sort((a, b) => a.seq - b.seq);
  for (const [index, entry] of walEntries.entries()) {
    const expected = checkpointSeq + index;
    if (entry.seq !== expected) {
      return {
        ok: false,
        reason: `step state WAL under ${statePath} is not contiguous from checkpoint seq ${String(checkpointSeq)}: expected seq ${String(expected)}, found ${String(entry.seq)}`,
      };
    }
    if (!(await changed(entry.path))) continue;
    const parsed = await parseStepStateBlob(
      args,
      entry.path,
      StepStateWalEntry,
    );
    if (!parsed.ok) return parsed;
    if (parsed.value.seq !== entry.seq) {
      return {
        ok: false,
        reason: `step state WAL entry ${entry.path} carries seq ${String(parsed.value.seq)}`,
      };
    }
  }
  return { ok: true };
}

/**
 * True when the blob at `blobPath` is new in this commit or its bytes differ
 * from the prior tree's, compared by git blob OID. A blob the commit carried
 * forward unchanged was validated when it was written.
 */
function createStepStateChangeCheck(
  args: StepsWalkArgs,
): (blobPath: string) => Promise<boolean> {
  return async (blobPath) => {
    const before = await blobOidAt(args.priorListing, blobPath);
    if (before === null) return true;
    return (await blobOidAt(args.prospectiveListing, blobPath)) !== before;
  };
}

async function parseStepStateBlob<T>(
  args: StepsWalkArgs,
  blobPath: string,
  schema: (data: unknown) => T | type.errors,
): Promise<{ ok: true; value: T } | { ok: false; reason: string }> {
  if ((await args.listDir(blobPath)).length > 0) {
    return { ok: false, reason: `step state ${blobPath} is a directory` };
  }
  let body: unknown;
  try {
    body = JSON.parse(new TextDecoder().decode(await args.readBlob(blobPath)));
  } catch (cause) {
    return {
      ok: false,
      reason: `step state ${blobPath} is not valid JSON: ${cause instanceof Error ? cause.message : String(cause)}`,
    };
  }
  const validated = schema(body);
  if (validated instanceof type.errors) {
    return {
      ok: false,
      reason: `step state ${blobPath} failed validation: ${validated.summary}`,
    };
  }
  return { ok: true, value: validated };
}

/**
 * Hold a blob retained from the prior tree unchanged. Git trees are
 * content addressed, so the blob OIDs that the two listings carry prove
 * the bytes equal or different without a read of either blob. A path
 * the prior tree does not hold as a blob is newly added and passes: the
 * prior tree has no bytes there for the commit to change, and
 * `priorReadBlob` returns null for it. `subject` and `rule` name the
 * entry kind and its invariant in the rejection.
 */
async function checkRetainedBlobUnchanged(
  blobPath: string,
  prospective: TreeListing,
  prior: TreeListing,
  subject: string,
  rule: string,
): Promise<ValidatePushResult> {
  const before = await blobOidAt(prior, blobPath);
  if (before === null) return { ok: true };
  const entry = await entryAt(prospective, blobPath);
  if (entry?.type === "blob" && entry.oid === before) return { ok: true };
  const next =
    entry?.type === "blob" ? `blob OID ${entry.oid}` : describeEntry(entry);
  return {
    ok: false,
    reason: `${subject} ${blobPath} bytes diverge from the prior tree (${next} vs blob OID ${before}); ${rule}`,
  };
}

/**
 * The fields of a `SignalAwaited` or `SignalAwaitAbandoned` payload that say
 * which wait the event is about.
 */
const SignalWaitFields = type({
  signalName: "string",
  "parkKind?": ControlParkKind,
  "+": "ignore",
});

/** The approval a wait event names, and whether the run now waits on it. */
type ApprovalWait = { correlationId: string; waiting: boolean };

/**
 * The fields of a valid event blob that the per-run checks read. A
 * `CancelRequested` event carries its validated `origin`, and an event that
 * starts or retires a wait on an approval carries `approvalWait`; every other
 * event carries neither.
 */
type EventSummary = {
  type: string;
  origin: string | undefined;
  approvalWait: ApprovalWait | undefined;
  /**
   * The dispatch the event accepts, if any. A malformed one rejects only
   * the push that adds the event, since accepted history can hold one.
   */
  dispatch:
    | { ok: true; accepted: Omit<AcceptedWorkflowDispatch, "runId"> | null }
    | { ok: false; reason: string };
};

/**
 * Read the approval a wait event is about. Only a reserved signal name
 * carries a correlation, and of the parks on that channel only an approval
 * registers one. The runtime's reading of the park kind decides which that
 * is, so the two cannot disagree. A retire records no park kind, so one that
 * retires an input park is reported too; it names a correlation no approval
 * has.
 */
function approvalWaitOf(
  eventType: "SignalAwaited" | "SignalAwaitAbandoned",
  fields: typeof SignalWaitFields.infer,
): ApprovalWait | undefined {
  const correlationId = correlationIdFromSignalName(fields.signalName);
  if (correlationId === undefined) return undefined;
  if (eventType === "SignalAwaitAbandoned") {
    return { correlationId, waiting: false };
  }
  if (controlParkKindOf(fields) !== "approval") return undefined;
  return { correlationId, waiting: true };
}

/**
 * The last word a run's accepted event log has on each approval the run
 * waited on: true while it waits, false once it retired the wait. The same
 * reading the push validator applies to the events one commit adds.
 */
export function latestApprovalWaits(
  events: readonly { type: string; body: unknown }[],
): Map<string, boolean> {
  const waits = new Map<string, boolean>();
  for (const event of events) {
    if (
      event.type !== "SignalAwaited" &&
      event.type !== "SignalAwaitAbandoned"
    ) {
      continue;
    }
    const fields = SignalWaitFields(event.body);
    if (fields instanceof type.errors) {
      throw new Error(
        `accepted ${event.type} event has an invalid payload: ${fields.summary}`,
      );
    }
    const wait = approvalWaitOf(event.type, fields);
    if (wait !== undefined) waits.set(wait.correlationId, wait.waiting);
  }
  return waits;
}

async function parseEventBlob(
  entry: RunEventBlob,
  readBlob: (path: string) => Promise<Uint8Array>,
): Promise<{ ok: true; event: EventSummary } | { ok: false; reason: string }> {
  let raw: Uint8Array;
  try {
    raw = await readBlob(entry.blobPath);
  } catch (cause) {
    if (!(cause instanceof NoBlobAtPathError)) throw cause;
    return {
      ok: false,
      reason: `event ${entry.blobPath} could not be read from the tree: ${
        cause instanceof Error ? cause.message : String(cause)
      }`,
    };
  }
  let body: unknown;
  try {
    body = JSON.parse(new TextDecoder().decode(raw));
  } catch (cause) {
    return {
      ok: false,
      reason: `event ${entry.blobPath} is not valid JSON: ${
        cause instanceof Error ? cause.message : String(cause)
      }`,
    };
  }
  const validated = EventEnvelope(body);
  if (validated instanceof type.errors) {
    return {
      ok: false,
      reason: `event ${entry.blobPath} envelope invalid: ${validated.summary}`,
    };
  }
  if (validated.seq !== entry.filenameSeq) {
    return {
      ok: false,
      reason: `event ${entry.blobPath} body.seq ${String(validated.seq)} does not match filename seq ${String(entry.filenameSeq)}`,
    };
  }
  let dispatch: EventSummary["dispatch"];
  try {
    dispatch = { ok: true, accepted: acceptedDispatchOf(body, entry.blobPath) };
  } catch (cause) {
    dispatch = {
      ok: false,
      reason: cause instanceof Error ? cause.message : String(cause),
    };
  }
  const summary = summarizeEvent(entry, body, validated.type);
  return summary.ok
    ? { ok: true, event: { ...summary.event, dispatch } }
    : summary;
}

function summarizeEvent(
  entry: RunEventBlob,
  body: unknown,
  eventType: string,
):
  | { ok: true; event: Omit<EventSummary, "dispatch"> }
  | { ok: false; reason: string } {
  if (eventType === "CancelRequested") {
    const cancelFields = CancelRequestedFields(body);
    if (cancelFields instanceof type.errors) {
      return {
        ok: false,
        reason: `event ${entry.blobPath} CancelRequested payload invalid: ${cancelFields.summary}`,
      };
    }
    if (!CANCEL_REQUESTED_ORIGINS.has(cancelFields.origin)) {
      return {
        ok: false,
        reason: `event ${entry.blobPath} CancelRequested origin ${JSON.stringify(cancelFields.origin)} is not a recognised CancelOrigin`,
      };
    }
    return {
      ok: true,
      event: {
        type: eventType,
        origin: cancelFields.origin,
        approvalWait: undefined,
      },
    };
  }
  if (eventType === "SignalAwaited" || eventType === "SignalAwaitAbandoned") {
    const waitFields = SignalWaitFields(body);
    if (waitFields instanceof type.errors) {
      return {
        ok: false,
        reason: `event ${entry.blobPath} ${eventType} payload invalid: ${waitFields.summary}`,
      };
    }
    return {
      ok: true,
      event: {
        type: eventType,
        origin: undefined,
        approvalWait: approvalWaitOf(eventType, waitFields),
      },
    };
  }
  return {
    ok: true,
    event: {
      type: eventType,
      origin: undefined,
      approvalWait: undefined,
    },
  };
}

/**
 * Parse an event blob through the scope's cache. The parse depends on
 * the bytes and on the path (the filename carries the seq), so the key
 * is the blob OID and the path. The OID comes from the commit's own
 * listing, so a hit is for the same bytes at the same path. A failed
 * parse is not cached: it rejects the push.
 */
async function parseEventBlobCached(
  entry: RunEventBlob,
  readBlob: (path: string) => Promise<Uint8Array>,
  prospective: TreeListing,
  cache: ParseCache,
): Promise<{ ok: true; event: EventSummary } | { ok: false; reason: string }> {
  const oid = await blobOidAt(prospective, entry.blobPath);
  // An entry that is not a blob has no OID to key on, and its read
  // fails the parse.
  if (oid === null) return parseEventBlob(entry, readBlob);
  const key = parseCacheKey(oid, entry.blobPath);
  const hit = cache.events.get(key);
  if (hit !== undefined) return { ok: true, event: hit };
  const parsed = await parseEventBlob(entry, readBlob);
  if (parsed.ok) cache.events.set(key, parsed.event);
  return parsed;
}

/**
 * Round-trip a URL-encoded path segment through decode then encode. A
 * divergence means the segment is not the canonical encoding of any
 * value, which would leave consumers guessing which encoding to use
 * when reading the subtree. Surface as a concrete rejection at push
 * time. Shared by every subtree that keys a directory by an
 * `encodeURIComponent`-encoded identity (`addresses/` and the per-run
 * `parts/` message segment); callers prepend
 * their own subtree context to the returned reason.
 */
function checkUrlSegmentRoundTrip(segment: string):
  | {
      ok: true;
      decoded: string;
    }
  | {
      ok: false;
      reason: string;
    } {
  let decoded: string;
  try {
    decoded = decodeURIComponent(segment);
  } catch (cause) {
    return {
      ok: false,
      reason: `segment ${JSON.stringify(segment)} is not a valid URL-encoded string: ${
        cause instanceof Error ? cause.message : String(cause)
      }`,
    };
  }
  const reencoded = encodeURIComponent(decoded);
  if (reencoded !== segment) {
    return {
      ok: false,
      reason: `segment ${JSON.stringify(segment)} does not round-trip URL-encoding (re-encoded as ${JSON.stringify(reencoded)})`,
    };
  }
  return { ok: true, decoded };
}

type ClaimCheckBlob = {
  kind: "inbox" | "processing" | "consumed";
  addressSegment: string;
  decodedAddress: string;
  filename: string;
  /**
   * Filename-extracted receivedAt for inbox / processing. Absent on
   * consumed (which is keyed by identity only).
   */
  receivedAtFromFilename: number | null;
  /**
   * Filename-extracted identity (see `claimCheckIdentity`). For inbox /
   * processing this is the post-dash tail of the basename; for consumed
   * it is the bare basename.
   */
  identityFromFilename: string;
  blobPath: string;
  /**
   * Git blob object id of the entry, resolved for `consumed` entries
   * when the enumeration is given an OID resolver. Two entries at the
   * same path whose OIDs match are byte-identical (git trees are
   * content-addressed), so the consumed immutability check compares
   * OIDs instead of re-reading both blobs for retained entries. Left
   * `undefined` on inbox/processing entries, which the resolver does
   * not cover.
   */
  oid?: string;
};

/**
 * FIFO comparator for inbox/processing entries. Sorts by the parsed
 * numeric `receivedAt` (filename prefix); ties break on the
 * identity tail. The numeric compare is the load-bearing piece —
 * lexicographic compare on `<receivedAt>-…` filenames with
 * non-uniform digit widths disagrees with chronological order
 * (e.g. `"100-…"` < `"99-…"` because `'1' < '9'`).
 */
function compareQueueEntries(a: ClaimCheckBlob, b: ClaimCheckBlob): number {
  const aReceivedAt = a.receivedAtFromFilename;
  const bReceivedAt = b.receivedAtFromFilename;
  if (aReceivedAt === null || bReceivedAt === null) {
    throw new Error(
      "compareQueueEntries: queue entries must carry a parsed receivedAt",
    );
  }
  if (aReceivedAt !== bReceivedAt) return aReceivedAt - bReceivedAt;
  const aId = a.identityFromFilename;
  const bId = b.identityFromFilename;
  if (aId < bId) return -1;
  if (aId > bId) return 1;
  return 0;
}

type ClaimCheckAddressBucket = {
  decodedAddress: string;
  inbox: ClaimCheckBlob[];
  processing: ClaimCheckBlob[];
  consumed: ClaimCheckBlob[];
  /**
   * Repo-root-relative path of the address's `watermark.json` when the
   * tree carries one, else `null`. The blob's parsed value is read on
   * demand via `readBlob`/`priorReadBlob` (not eagerly, to keep the
   * enumeration pure of body reads).
   */
  watermarkPath: string | null;
};

async function enumerateClaimCheckBlobs(
  listDir: (path: string) => Promise<string[]>,
  resolveConsumedOid?: (blobPath: string) => Promise<string>,
): Promise<
  | { ok: true; perAddress: Map<string, ClaimCheckAddressBucket> }
  | { ok: false; reason: string }
> {
  const perAddress = new Map<string, ClaimCheckAddressBucket>();
  const segments = await listDir(WORKFLOW_RUN_ADDRESSES_PREFIX);
  for (const segment of segments) {
    const roundTrip = checkUrlSegmentRoundTrip(segment);
    if (!roundTrip.ok) {
      return { ok: false, reason: `address ${roundTrip.reason}` };
    }
    const addrDir = `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${segment}`;
    const children = await listDir(addrDir);
    for (const child of children) {
      if (CLAIM_CHECK_SUBDIRS.has(child)) continue;
      if (child === WORKFLOW_RUN_WATERMARK_FILE) continue;
      return {
        ok: false,
        reason: `address directory ${addrDir} contains unexpected entry ${JSON.stringify(child)}; allowed: "${WORKFLOW_RUN_INBOX_DIR}", "${WORKFLOW_RUN_PROCESSING_DIR}", "${WORKFLOW_RUN_CONSUMED_DIR}", "${WORKFLOW_RUN_WATERMARK_FILE}"`,
      };
    }
    const bucket: ClaimCheckAddressBucket = perAddress.get(segment) ?? {
      decodedAddress: roundTrip.decoded,
      inbox: [],
      processing: [],
      consumed: [],
      watermarkPath: null,
    };
    if (children.includes(WORKFLOW_RUN_WATERMARK_FILE)) {
      bucket.watermarkPath = `${addrDir}/${WORKFLOW_RUN_WATERMARK_FILE}`;
    }
    for (const subdir of CLAIM_CHECK_SUBDIRS) {
      if (!children.includes(subdir)) continue;
      const dirPath = `${addrDir}/${subdir}`;
      const filenames = await listDir(dirPath);
      for (const filename of filenames) {
        if (
          subdir === WORKFLOW_RUN_INBOX_DIR ||
          subdir === WORKFLOW_RUN_PROCESSING_DIR
        ) {
          const parsed = parseQueueFilename(filename);
          if (parsed === null) {
            return {
              ok: false,
              reason: `${subdir} filename ${dirPath}/${filename} does not match <receivedAt>-<identity>.json`,
            };
          }
          const entry: ClaimCheckBlob = {
            kind: subdir === WORKFLOW_RUN_INBOX_DIR ? "inbox" : "processing",
            addressSegment: segment,
            decodedAddress: roundTrip.decoded,
            filename,
            receivedAtFromFilename: parsed.receivedAt,
            identityFromFilename: parsed.identity,
            blobPath: `${dirPath}/${filename}`,
          };
          if (subdir === WORKFLOW_RUN_INBOX_DIR) bucket.inbox.push(entry);
          else bucket.processing.push(entry);
        } else {
          const match = CONSUMED_FILENAME_RE.exec(filename);
          if (match === null) {
            return {
              ok: false,
              reason: `${WORKFLOW_RUN_CONSUMED_DIR} filename ${dirPath}/${filename} does not match <identity>.json`,
            };
          }
          const identity = match[1];
          if (identity === undefined) {
            return {
              ok: false,
              reason: `${WORKFLOW_RUN_CONSUMED_DIR} filename ${dirPath}/${filename} produced no identity capture`,
            };
          }
          const consumedBlobPath = `${dirPath}/${filename}`;
          const consumedEntry: ClaimCheckBlob = {
            kind: "consumed",
            addressSegment: segment,
            decodedAddress: roundTrip.decoded,
            filename,
            receivedAtFromFilename: null,
            identityFromFilename: identity,
            blobPath: consumedBlobPath,
          };
          if (resolveConsumedOid !== undefined) {
            consumedEntry.oid = await resolveConsumedOid(consumedBlobPath);
          }
          bucket.consumed.push(consumedEntry);
        }
      }
    }
    // FIFO ordering: sort by the parsed numeric receivedAt prefix
    // with a lexicographic identity tiebreak. String-sorting the
    // raw filename would put "99-…" after "100-…" because '9' > '1',
    // breaking the FIFO invariant for non-uniform digit widths.
    bucket.inbox.sort(compareQueueEntries);
    bucket.processing.sort(compareQueueEntries);
    bucket.consumed.sort((a, b) =>
      a.filename < b.filename ? -1 : a.filename > b.filename ? 1 : 0,
    );
    perAddress.set(segment, bucket);
  }
  return { ok: true, perAddress };
}

/**
 * Read + validate the per-address `watermark.json` value from a blob
 * reader. `null` means the tree has no watermark blob (treated as
 * watermark 0 -- no entry pruned, nothing refused). The reader may be
 * the prospective `readBlob` or the `priorReadBlob` (the latter
 * returns `null` for an absent path, which is the legitimate
 * never-pruned genesis state).
 */
async function readWatermark(
  watermarkPath: string,
  readBlob: (path: string) => Promise<Uint8Array | null>,
): Promise<{ ok: true; watermark: number } | { ok: false; reason: string }> {
  let raw: Uint8Array | null;
  try {
    raw = await readBlob(watermarkPath);
  } catch (cause) {
    if (!(cause instanceof NoBlobAtPathError)) throw cause;
    return {
      ok: false,
      reason: `watermark ${watermarkPath} could not be read from the tree: ${
        cause instanceof Error ? cause.message : String(cause)
      }`,
    };
  }
  if (raw === null) return { ok: true, watermark: 0 };
  let bodyJson: unknown;
  try {
    bodyJson = JSON.parse(new TextDecoder().decode(raw));
  } catch (cause) {
    return {
      ok: false,
      reason: `watermark ${watermarkPath} is not valid JSON: ${
        cause instanceof Error ? cause.message : String(cause)
      }`,
    };
  }
  const validated = WatermarkEnvelope(bodyJson);
  if (validated instanceof type.errors) {
    return {
      ok: false,
      reason: `watermark ${watermarkPath} envelope invalid: ${validated.summary}`,
    };
  }
  return { ok: true, watermark: validated.watermark };
}

async function parseConsumedBlob(
  entry: ClaimCheckBlob,
  readBlob: (path: string) => Promise<Uint8Array>,
): Promise<
  { ok: true; body: ConsumedEnvelope } | { ok: false; reason: string }
> {
  return parseConsumedBlobFrom(entry, readBlob);
}

/**
 * Read + validate a consumed entry's envelope from a blob reader that
 * may return `null` for an absent path (the `priorReadBlob` shape).
 * `null` is treated as a read failure: the caller only passes a path
 * the prior tree is known to carry, so a `null` is structural damage.
 */
async function parseConsumedBlobFrom(
  entry: ClaimCheckBlob,
  readBlob: (path: string) => Promise<Uint8Array | null>,
): Promise<
  { ok: true; body: ConsumedEnvelope } | { ok: false; reason: string }
> {
  let raw: Uint8Array | null;
  try {
    raw = await readBlob(entry.blobPath);
  } catch (cause) {
    if (!(cause instanceof NoBlobAtPathError)) throw cause;
    return {
      ok: false,
      reason: `consumed ${entry.blobPath} could not be read from the tree: ${
        cause instanceof Error ? cause.message : String(cause)
      }`,
    };
  }
  if (raw === null) {
    return {
      ok: false,
      reason: `consumed ${entry.blobPath} was enumerated in the tree but its bytes could not be read`,
    };
  }
  let bodyJson: unknown;
  try {
    bodyJson = JSON.parse(new TextDecoder().decode(raw));
  } catch (cause) {
    return {
      ok: false,
      reason: `consumed ${entry.blobPath} is not valid JSON: ${
        cause instanceof Error ? cause.message : String(cause)
      }`,
    };
  }
  const validated = ConsumedEnvelope(bodyJson);
  if (validated instanceof type.errors) {
    return {
      ok: false,
      reason: `consumed ${entry.blobPath} envelope invalid: ${validated.summary}`,
    };
  }
  const consumedIdentityProblem = await checkEnvelopeIdentity(validated);
  if (consumedIdentityProblem !== null) {
    return {
      ok: false,
      reason: `consumed ${entry.blobPath} ${consumedIdentityProblem}`,
    };
  }
  if (claimCheckIdentity(validated) !== entry.identityFromFilename) {
    return {
      ok: false,
      reason: `consumed ${entry.blobPath} body identity ${JSON.stringify(claimCheckIdentity(validated))} does not match filename identity ${JSON.stringify(entry.identityFromFilename)}`,
    };
  }
  if (validated.address !== entry.decodedAddress) {
    return {
      ok: false,
      reason: `consumed ${entry.blobPath} body.address ${JSON.stringify(validated.address)} does not match decoded address segment ${JSON.stringify(entry.decodedAddress)}`,
    };
  }
  return { ok: true, body: validated };
}

async function parseQueueBlob(
  entry: ClaimCheckBlob,
  readBlob: (path: string) => Promise<Uint8Array | null>,
): Promise<
  { ok: true; body: ClaimCheckEnvelope } | { ok: false; reason: string }
> {
  let raw: Uint8Array | null;
  try {
    raw = await readBlob(entry.blobPath);
  } catch (cause) {
    if (!(cause instanceof NoBlobAtPathError)) throw cause;
    return {
      ok: false,
      reason: `${entry.kind} ${entry.blobPath} could not be read from the tree: ${
        cause instanceof Error ? cause.message : String(cause)
      }`,
    };
  }
  if (raw === null) {
    return {
      ok: false,
      reason: `${entry.kind} ${entry.blobPath} was enumerated in the tree but its bytes could not be read`,
    };
  }
  let bodyJson: unknown;
  try {
    bodyJson = JSON.parse(new TextDecoder().decode(raw));
  } catch (cause) {
    return {
      ok: false,
      reason: `${entry.kind} ${entry.blobPath} is not valid JSON: ${
        cause instanceof Error ? cause.message : String(cause)
      }`,
    };
  }
  const validated = ClaimCheckEnvelope(bodyJson);
  if (validated instanceof type.errors) {
    return {
      ok: false,
      reason: `${entry.kind} ${entry.blobPath} envelope invalid: ${validated.summary}`,
    };
  }
  const queueIdentityProblem = await checkEnvelopeIdentity(validated);
  if (queueIdentityProblem !== null) {
    return {
      ok: false,
      reason: `${entry.kind} ${entry.blobPath} ${queueIdentityProblem}`,
    };
  }
  if (claimCheckIdentity(validated) !== entry.identityFromFilename) {
    return {
      ok: false,
      reason: `${entry.kind} ${entry.blobPath} body identity ${JSON.stringify(claimCheckIdentity(validated))} does not match filename identity ${JSON.stringify(entry.identityFromFilename)}`,
    };
  }
  if (validated.receivedAt !== entry.receivedAtFromFilename) {
    return {
      ok: false,
      reason: `${entry.kind} ${entry.blobPath} body.receivedAt ${String(validated.receivedAt)} does not match filename receivedAt ${String(entry.receivedAtFromFilename)}`,
    };
  }
  if (validated.address !== entry.decodedAddress) {
    return {
      ok: false,
      reason: `${entry.kind} ${entry.blobPath} body.address ${JSON.stringify(validated.address)} does not match decoded address segment ${JSON.stringify(entry.decodedAddress)}`,
    };
  }
  return { ok: true, body: validated };
}

/**
 * One side's directory listings for one validatePush call: a directory
 * path maps to its entries by name. Each directory is listed once per
 * call, so the checks that resolve many entries of one directory share
 * one listing and each entry costs one lookup.
 */
type TreeListing = (
  dir: string,
) => Promise<ReadonlyMap<string, CommittedTreeEntry>>;

function makeTreeListing(
  listDirOids: (path: string) => Promise<CommittedTreeEntry[]>,
): TreeListing {
  const byDir = new Map<string, Promise<Map<string, CommittedTreeEntry>>>();
  return (dir) => {
    let listing = byDir.get(dir);
    if (listing === undefined) {
      listing = listDirOids(dir).then(
        (entries) => new Map(entries.map((e) => [e.name, e])),
      );
      byDir.set(dir, listing);
    }
    return listing;
  };
}

/** The listing's entry at `entryPath`, or undefined when it has none. */
async function entryAt(
  listing: TreeListing,
  entryPath: string,
): Promise<CommittedTreeEntry | undefined> {
  const slash = entryPath.lastIndexOf("/");
  const dir = slash === -1 ? "" : entryPath.slice(0, slash);
  return (await listing(dir)).get(entryPath.slice(slash + 1));
}

/** Name what a listing holds at a path, for a rejection reason. */
function describeEntry(entry: CommittedTreeEntry | undefined): string {
  return entry === undefined ? "absent" : `a ${entry.type}`;
}

/**
 * The blob OID at `blobPath`, or null when the listing has no entry
 * there or the entry is not a blob. A tree counts as absent because a
 * tree can carry the same OID on both sides.
 */
async function blobOidAt(
  listing: TreeListing,
  blobPath: string,
): Promise<string | null> {
  const entry = await entryAt(listing, blobPath);
  return entry?.type === "blob" ? entry.oid : null;
}

/**
 * Resolve the blob OID of an enumerated entry from one side's listing.
 * Every caller resolves a path that its enumeration found and that must
 * hold a blob, so an absent entry or one of another type throws. If a
 * tree counted, a tree at a blob path with the same OID on both sides
 * would pass as an unchanged blob. `sideLabel` names the side in the
 * error.
 */
function makeListingOidResolver(
  sideLabel: string,
  listing: TreeListing,
): (blobPath: string) => Promise<string> {
  return async (blobPath) => {
    const oid = await blobOidAt(listing, blobPath);
    if (oid === null) {
      throw new Error(
        `delta claim-check: ${sideLabel} tree listing has no OID for enumerated consumed entry ${blobPath}`,
      );
    }
    return oid;
  };
}

/**
 * Parsed results that one validation scope shares across its
 * validatePush calls (see `validationScope` on the KindHandler). A pack
 * receive validates its commits in order, so the event one commit adds
 * is the parent's last event that the next commit parses, and an entry a
 * queue or mailbox carries is checked by every commit. Keys come from
 * `parseCacheKey`.
 *
 * `events` holds the summary of each valid event blob. `queueEntries`
 * holds the inbox and processing entries whose envelope is valid; the
 * checks read nothing from a valid envelope. `mailboxIndexes` holds each
 * valid mailbox index by its blob OID alone, since the index has one
 * path, so a changed index's prior version is not read again.
 */
type ParseCache = {
  events: Map<string, EventSummary>;
  queueEntries: Set<string>;
  mailboxIndexes: Map<string, MailboxIndex>;
};

const parseCaches = new WeakMap<object, ParseCache>();

function parseCacheFor(validationScope: object): ParseCache {
  let cache = parseCaches.get(validationScope);
  if (cache === undefined) {
    cache = {
      events: new Map(),
      queueEntries: new Set(),
      mailboxIndexes: new Map(),
    };
    parseCaches.set(validationScope, cache);
  }
  return cache;
}

// A blob OID is 40 hex characters, so the OID and the path joined with
// no separator name one (bytes, path) pair.
function parseCacheKey(oid: string, blobPath: string): string {
  return `${oid}${blobPath}`;
}

/**
 * Validate the `addresses/<urlEncoded>/{inbox,processing,consumed}`
 * subtree as a whole. The walk enforces filename shape, JSON envelope
 * structure, address round-trip, per-identity atomicity across the
 * three queue states, consumed-blob immutability, and the
 * inbox→processing / processing→consumed transition invariants against
 * the prior tree.
 *
 * The consumed dedup index is validated by its per-commit DELTA against
 * the prior tree rather than by re-walking the whole retained set:
 * retained entries (same filename, same blob OID) are skipped as
 * already-validated-and-immutable, added entries are parsed and
 * validated, and removed entries are checked against the retention
 * watermark. The two listings surface the prior and prospective
 * consumed OIDs straight from their trees, so neither side is re-read
 * blob-by-blob.
 */
async function validateClaimCheckSubtree(
  listDir: (path: string) => Promise<string[]>,
  readBlob: (path: string) => Promise<Uint8Array>,
  priorReadBlob: (path: string) => Promise<Uint8Array | null>,
  priorListDir: (path: string) => Promise<string[]>,
  prospectiveListing: TreeListing,
  priorListing: TreeListing,
  cache: ParseCache,
): Promise<
  | {
      ok: true;
      consumed: readonly ConsumedWorkflowDispatch[];
      pruned: CommitDispatchEvidence["pruned"];
    }
  | { ok: false; reason: string }
> {
  const prospectiveConsumedOid = makeListingOidResolver(
    "prospective",
    prospectiveListing,
  );
  const priorConsumedOid = makeListingOidResolver("prior", priorListing);
  const consumedAdded: ConsumedWorkflowDispatch[] = [];
  const consumedPruned: PrunedWorkflowDispatch[] = [];

  const enumerated = await enumerateClaimCheckBlobs(
    listDir,
    prospectiveConsumedOid,
  );
  if (!enumerated.ok) return enumerated;
  const priorEnumerated = await enumerateClaimCheckBlobs(
    priorListDir,
    priorConsumedOid,
  );
  if (!priorEnumerated.ok) {
    // The prior tree is the committed state — if its claim-check
    // shape is already broken, surface it with a distinct rejection
    // prefix so an operator can tell prior-state damage from a
    // misconfigured push.
    return {
      ok: false,
      reason: `prior tree's claim-check subtree is structurally invalid: ${priorEnumerated.reason}`,
    };
  }

  const emptyBucket = (decodedAddress: string): ClaimCheckAddressBucket => ({
    decodedAddress,
    inbox: [],
    processing: [],
    consumed: [],
    watermarkPath: null,
  });
  // Iterate the UNION of prospective and prior address segments so a
  // prospective tree that wipes an address subtree entirely still
  // runs the prior-retention checks against that segment's
  // prior-tree consumed/processing entries.
  const allSegments = new Set<string>([
    ...enumerated.perAddress.keys(),
    ...priorEnumerated.perAddress.keys(),
  ]);
  for (const segment of allSegments) {
    const priorBucket = priorEnumerated.perAddress.get(segment);
    const prospectiveBucketForSegment = enumerated.perAddress.get(segment);
    const decodedAddress =
      prospectiveBucketForSegment?.decodedAddress ??
      priorBucket?.decodedAddress;
    if (decodedAddress === undefined) {
      throw new Error(
        `validateClaimCheckSubtree: segment ${JSON.stringify(segment)} appeared in the union of prospective and prior segments but neither bucket carries a decoded address`,
      );
    }
    const bucket = prospectiveBucketForSegment ?? emptyBucket(decodedAddress);
    // Per-identity atomicity: each identity may appear at most
    // once across inbox/processing/consumed combined. The check
    // keys on (identity, kind, filename) so two inbox entries with
    // the same identity at different `receivedAt` values surface
    // as a same-state collision (the Set-of-kinds shape would
    // collapse both into a single "inbox" member and miss the
    // case).
    const identityToLocations = new Map<
      string,
      { kind: "inbox" | "processing" | "consumed"; filename: string }[]
    >();
    for (const entry of [...bucket.inbox, ...bucket.processing]) {
      // Every entry is parsed on every commit, so a valid envelope is
      // cached by (OID, path); the parse reads the filename and the
      // address segment from the path. An entry that is not a blob has
      // no OID, and its read fails the parse.
      const oid = await blobOidAt(prospectiveListing, entry.blobPath);
      const key = oid === null ? null : parseCacheKey(oid, entry.blobPath);
      if (key === null || !cache.queueEntries.has(key)) {
        const parsed = await parseQueueBlob(entry, readBlob);
        if (!parsed.ok) return parsed;
        if (key !== null) cache.queueEntries.add(key);
      }
      const list = identityToLocations.get(entry.identityFromFilename) ?? [];
      list.push({ kind: entry.kind, filename: entry.filename });
      identityToLocations.set(entry.identityFromFilename, list);
    }
    for (const entry of bucket.consumed) {
      // Cross-state atomicity needs each consumed identity in the map;
      // the identity is the filename stem, so this needs no blob read.
      // Retained consumed entries are not re-parsed (their envelope was
      // validated when first written and their bytes are proven
      // immutable by the OID compare below); added consumed entries are
      // parsed and validated by the transition check further down.
      const list = identityToLocations.get(entry.identityFromFilename) ?? [];
      list.push({ kind: entry.kind, filename: entry.filename });
      identityToLocations.set(entry.identityFromFilename, list);
    }
    for (const [identity, locations] of identityToLocations) {
      if (locations.length > 1) {
        const sorted = [...locations].sort((a, b) => {
          if (a.kind !== b.kind) return a.kind < b.kind ? -1 : 1;
          if (a.filename !== b.filename)
            return a.filename < b.filename ? -1 : 1;
          return 0;
        });
        const kinds = new Set(sorted.map((l) => l.kind));
        if (kinds.size > 1) {
          return {
            ok: false,
            reason: `address ${JSON.stringify(bucket.decodedAddress)} message ${JSON.stringify(identity)} appears in multiple queue states ${JSON.stringify(Array.from(kinds).sort())}; at most one of inbox/processing/consumed is permitted`,
          };
        }
        const kind = sorted[0]?.kind;
        if (kind === undefined) throw new Error("unreachable");
        return {
          ok: false,
          reason: `address ${JSON.stringify(bucket.decodedAddress)} message ${JSON.stringify(identity)} appears at multiple ${kind} positions ${JSON.stringify(sorted.map((l) => l.filename))}; at most one entry per identity is permitted`,
        };
      }
    }

    // Consumed entries are immutable. Compare the git blob OID the
    // enumeration surfaced: a consumed entry present in the prior tree
    // at the same path must carry the same OID (git trees are
    // content-addressed, so equal OID proves byte-equality without
    // reading either blob). A diverging OID is an immutability
    // violation. Immutability is load-bearing for exactly-once: a
    // mutated `receivedAt` on a retained consumed entry could fake it
    // below the watermark, get it pruned, and let a re-submission miss
    // dedup -- so this compare is not optional.
    const priorConsumedOidByPath = new Map<string, string>();
    for (const e of priorBucket?.consumed ?? []) {
      if (e.oid === undefined) {
        throw new Error(
          `delta claim-check: prior consumed entry ${e.blobPath} was enumerated without an OID`,
        );
      }
      priorConsumedOidByPath.set(e.blobPath, e.oid);
    }
    for (const entry of bucket.consumed) {
      const priorOid = priorConsumedOidByPath.get(entry.blobPath);
      if (priorOid === undefined) continue; // newly added; validated below
      if (entry.oid === undefined) {
        throw new Error(
          `delta claim-check: prospective consumed entry ${entry.blobPath} was enumerated without an OID`,
        );
      }
      if (entry.oid !== priorOid) {
        return {
          ok: false,
          reason: `consumed ${entry.blobPath} bytes diverge from the prior tree (blob OID ${entry.oid} vs ${priorOid}); consumed entries are immutable once written`,
        };
      }
    }

    const prospectiveConsumedPaths = new Set<string>(
      bucket.consumed.map((e) => e.blobPath),
    );
    const prospectiveProcessingPaths = new Set<string>(
      bucket.processing.map((e) => e.blobPath),
    );
    const prospectiveInboxByFilename = new Map<string, ClaimCheckBlob>();
    const prospectiveInboxPaths = new Set<string>();
    for (const e of bucket.inbox) {
      prospectiveInboxByFilename.set(e.filename, e);
      prospectiveInboxPaths.add(e.blobPath);
    }
    const prospectiveProcessingByFilename = new Map<string, ClaimCheckBlob>();
    for (const e of bucket.processing)
      prospectiveProcessingByFilename.set(e.filename, e);
    const prospectiveConsumedByIdentity = new Map<string, ClaimCheckBlob>();
    for (const e of bucket.consumed)
      prospectiveConsumedByIdentity.set(e.identityFromFilename, e);

    // Deletion-direction guards: walk every entry the prior tree
    // carried under `consumed/`, `processing/`, and `inbox/` and reject
    // any prior path that vanishes from the prospective tree except via
    // a permitted transition (or, for consumed, a watermark-passed
    // retention prune). Without this walk a prospective tree that
    // simply omits a prior entry would slip past the prospective-tree
    // by-presence checks above.
    //
    // Retention-watermark contract for the consumed dedup index. The
    // watermark is a monotonic `receivedAt` horizon; a `markConsumed`
    // commit may drop the oldest consumed tail (entries strictly below
    // the watermark) and the watermark may only advance. Resolve both
    // the prospective and prior watermark up front so the consumed
    // deletion check below can bind every drop to the watermark.
    let prospectiveWatermark = 0;
    if (bucket.watermarkPath !== null) {
      const wm = await readWatermark(bucket.watermarkPath, (p) => readBlob(p));
      if (!wm.ok) return wm;
      prospectiveWatermark = wm.watermark;
    }
    let priorWatermark = 0;
    if (priorBucket?.watermarkPath != null) {
      const wm = await readWatermark(priorBucket.watermarkPath, priorReadBlob);
      if (!wm.ok) return wm;
      priorWatermark = wm.watermark;
    }
    if (prospectiveWatermark < priorWatermark) {
      return {
        ok: false,
        reason: `address ${JSON.stringify(decodedAddress)} retention watermark regressed from ${String(priorWatermark)} to ${String(prospectiveWatermark)}; the watermark is monotonically non-decreasing`,
      };
    }

    if (priorBucket !== undefined) {
      // The consumed dedup index may shrink only by a watermark-passed
      // prune: a consumed entry dropped from the prior tree must have a
      // receivedAt strictly below the prospective watermark (you may
      // prune only what the watermark passed). Combined with the
      // already-verified watermark monotonicity, this is the whole of
      // the exactly-once retention contract: pruning is bound to the
      // watermark and the watermark only advances.
      //
      // The suffix relation (dropped entries older than every retained
      // entry) is deliberately NOT enforced. A RETAINED entry is NOT
      // required to sit at or above the watermark: a message consumed
      // long after receipt (or replayed back in-flight) may
      // legitimately carry a below-watermark receivedAt and survive
      // until a later commit prunes it. Holding it gives EXTRA dedup (a
      // re-submission at or above the watermark still hits the retained
      // entry; one below is stale-rejected at enqueue), so a hole left
      // by an out-of-order prune weakens nothing.
      //
      // Only the dropped entries are read. A retained entry (present in
      // both trees) is proven byte-identical by the OID compare above,
      // so its receivedAt is unchanged and need not be read. The
      // receivedAt lives in the body; read it from the prior tree
      // (retained bytes are immutable, so prior and prospective agree).
      for (const e of priorBucket.consumed) {
        if (prospectiveConsumedPaths.has(e.blobPath)) continue;
        const priorParsed = await parseConsumedBlobFrom(e, priorReadBlob);
        if (!priorParsed.ok) return priorParsed;
        const receivedAt = priorParsed.body.receivedAt;
        if (receivedAt >= prospectiveWatermark) {
          return {
            ok: false,
            reason: `consumed ${e.blobPath} present in the prior tree is missing from the prospective tree but its receivedAt ${String(receivedAt)} is not below the retention watermark ${String(prospectiveWatermark)}; consumed entries may be pruned only once the watermark has passed them`,
          };
        }
        consumedPruned.push({
          address: decodedAddress,
          identity: e.identityFromFilename,
        });
      }
      for (const e of priorBucket.processing) {
        if (prospectiveProcessingPaths.has(e.blobPath)) continue;
        // A processing entry may legitimately disappear in two
        // shapes: (1) markConsumed wrote a matching consumed entry
        // keyed by the same identity, or (2) replayProcessingToInbox
        // moved the entry back to inbox preserving the
        // `<receivedAt>-<identity>.json` filename. Anything else is
        // an in-flight loss.
        const consumedMatch = prospectiveConsumedByIdentity.get(
          e.identityFromFilename,
        );
        const inboxMatch = prospectiveInboxByFilename.get(e.filename);
        if (consumedMatch !== undefined || inboxMatch !== undefined) continue;
        return {
          ok: false,
          reason: `processing ${e.blobPath} present in the prior tree is missing from the prospective tree without a matching consumed or inbox transition; in-flight processing entries cannot be silently dropped`,
        };
      }
      for (const e of priorBucket.inbox) {
        if (prospectiveInboxPaths.has(e.blobPath)) continue;
        // A prior inbox entry may legitimately disappear when it
        // transitions to processing (same `<receivedAt>-<identity>`
        // filename) or directly to consumed (matching identity).
        // Anything else is an inbound-mail loss — the FIFO claim-check
        // contract requires the entry to reappear somewhere.
        const processingMatch = prospectiveProcessingByFilename.get(e.filename);
        const consumedMatch = prospectiveConsumedByIdentity.get(
          e.identityFromFilename,
        );
        if (processingMatch !== undefined || consumedMatch !== undefined)
          continue;
        return {
          ok: false,
          reason: `inbox ${e.blobPath} present in the prior tree is missing from the prospective tree without a matching processing or consumed transition; pending inbox entries cannot be silently dropped`,
        };
      }
    }

    const priorInboxByFilename = new Map<string, ClaimCheckBlob>();
    const priorProcessingByIdentity = new Map<string, ClaimCheckBlob>();
    if (priorBucket !== undefined) {
      for (const e of priorBucket.inbox)
        priorInboxByFilename.set(e.filename, e);
      for (const e of priorBucket.processing)
        priorProcessingByIdentity.set(e.identityFromFilename, e);
    }
    const priorProcessingPaths = new Set<string>(
      (priorBucket?.processing ?? []).map((e) => e.blobPath),
    );
    const priorConsumedPaths = new Set<string>(
      (priorBucket?.consumed ?? []).map((e) => e.blobPath),
    );

    // Newly-added processing entries must match an inbox entry that
    // existed in the prior tree at the same `<receivedAt>-<identity>`
    // filename. This makes inbox→processing the only legal way to
    // grow processing/.
    for (const entry of bucket.processing) {
      if (priorProcessingPaths.has(entry.blobPath)) continue;
      const priorInbox = priorInboxByFilename.get(entry.filename);
      if (priorInbox === undefined) {
        return {
          ok: false,
          reason: `processing ${entry.blobPath} is newly added but the prior tree has no matching inbox entry ${JSON.stringify(`${WORKFLOW_RUN_ADDRESSES_PREFIX}/${segment}/${WORKFLOW_RUN_INBOX_DIR}/${entry.filename}`)}; processing entries must originate from a prior-tree inbox entry`,
        };
      }
      // The filenames match, so the identities match; the envelopes must
      // also name the same message, since a legacy identity and a delivery
      // key can be one string.
      const processingParsed = await parseQueueBlob(entry, readBlob);
      if (!processingParsed.ok) return processingParsed;
      const priorInboxParsed = await parseQueueBlob(priorInbox, priorReadBlob);
      if (!priorInboxParsed.ok) return priorInboxParsed;
      if (!sameMessage(processingParsed.body, priorInboxParsed.body)) {
        return {
          ok: false,
          reason: `processing ${entry.blobPath} does not name the same message as the prior inbox entry it moved from; messageId, authenticatedSender and deliveryKey must all carry over`,
        };
      }
    }

    // Newly-added consumed entries must match a processing entry that
    // existed in the prior tree at the same address and identity, must
    // name the same message, and the receivedAt carried in the consumed
    // envelope must equal the receivedAt the processing entry's filename
    // carried.
    for (const entry of bucket.consumed) {
      if (priorConsumedPaths.has(entry.blobPath)) continue;
      const priorProcessing = priorProcessingByIdentity.get(
        entry.identityFromFilename,
      );
      if (priorProcessing === undefined) {
        return {
          ok: false,
          reason: `consumed ${entry.blobPath} is newly added but the prior tree has no matching processing entry for identity ${JSON.stringify(entry.identityFromFilename)}; consumed entries must originate from a prior-tree processing entry`,
        };
      }
      const parsed = await parseConsumedBlob(entry, readBlob);
      if (!parsed.ok) return parsed;
      const consumedBody = parsed.body;
      if (consumedBody.receivedAt !== priorProcessing.receivedAtFromFilename) {
        return {
          ok: false,
          reason: `consumed ${entry.blobPath} body.receivedAt ${String(consumedBody.receivedAt)} does not match the prior processing entry's receivedAt ${String(priorProcessing.receivedAtFromFilename)} for identity ${JSON.stringify(entry.identityFromFilename)}`,
        };
      }
      const priorProcessingParsed = await parseQueueBlob(
        priorProcessing,
        priorReadBlob,
      );
      if (!priorProcessingParsed.ok) return priorProcessingParsed;
      if (!sameMessage(consumedBody, priorProcessingParsed.body)) {
        return {
          ok: false,
          reason: `consumed ${entry.blobPath} does not name the same message as the prior processing entry it consumes; messageId, authenticatedSender and deliveryKey must all carry over`,
        };
      }
      consumedAdded.push({
        messageId: consumedBody.messageId,
        ...(consumedBody.deliveryKey === undefined
          ? {}
          : { deliveryKey: consumedBody.deliveryKey }),
        address: consumedBody.address,
        ...(consumedBody.rejection === undefined
          ? {}
          : { rejection: consumedBody.rejection }),
      });
    }
  }

  return { ok: true, consumed: consumedAdded, pruned: consumedPruned };
}

/**
 * Enforce the Q3 principal-vs-origin map for a parsed
 * `CancelRequested` event. The principal kind is matched against the
 * origin's required-signer kind; a mismatch rejects with both the
 * declared origin and the actual principal kind in the message so a
 * misconfigured writer surfaces concretely at the push boundary.
 */
function checkCancelOriginPrincipal(
  blobPath: string,
  origin: string,
  principal: Principal,
): ValidatePushResult {
  const required = CANCEL_ORIGIN_TO_PRINCIPAL_KIND.get(origin);
  if (required === undefined) {
    return {
      ok: false,
      reason: `event ${blobPath} CancelRequested origin ${JSON.stringify(origin)} has no principal-kind binding`,
    };
  }
  if (principal.kind !== required) {
    return {
      ok: false,
      reason: `event ${blobPath} CancelRequested origin ${JSON.stringify(origin)} requires principal.kind=${JSON.stringify(required)} but the push was signed by principal.kind=${JSON.stringify(principal.kind)}`,
    };
  }
  return { ok: true };
}

/**
 * Path-scoping for the `workflow-process` principal. A workflow-process
 * proxies writes for the workflow-run repo's `runs/<runId>/` subtree
 * only; the supervisor owns the `addresses/...` claim-check subtree.
 * If the principal carries a `runId`, every prospective `runs/<X>/`
 * subtree must use `X === principal.runId`. A workflow-process that
 * touches the `addresses/...` subtree is rejected outright so the
 * single-writer contract on inbox/processing/consumed holds at the
 * substrate boundary.
 *
 * The check only fires for `workflow-process` principals; `hub` and
 * `supervisor` have broader write authority by design.
 */
async function enforceWorkflowProcessPathScope(
  principal: Principal,
  topLevelTreePaths: readonly string[],
  listDir: (path: string) => Promise<string[]>,
): Promise<ValidatePushResult> {
  if (principal.kind !== "workflow-process") return { ok: true };
  const parsed = WorkflowProcessPrincipal(principal);
  if (parsed instanceof type.errors) {
    // `workflowRunAuthorize` already rejects malformed
    // `workflow-process` principals at `gateAccess`, so this branch is
    // unreachable when the substrate is wired against the real
    // authorize callback. Fail closed so a future wiring that supplies
    // a permissive authorize (e.g. test substrates using `allowAll`)
    // cannot silently bypass the path-scope enforcement below.
    return {
      ok: false,
      reason: `workflow-process principal is malformed: ${parsed.summary}`,
    };
  }
  if (topLevelTreePaths.includes(WORKFLOW_RUN_ADDRESSES_PREFIX)) {
    return {
      ok: false,
      reason: `workflow-process principal may not write under ${WORKFLOW_RUN_ADDRESSES_PREFIX}/; the supervisor owns the claim-check subtree`,
    };
  }
  if (
    parsed.runId !== undefined &&
    topLevelTreePaths.includes(WORKFLOW_RUN_RUNS_PREFIX)
  ) {
    const runIds = await listDir(WORKFLOW_RUN_RUNS_PREFIX);
    for (const runId of runIds) {
      if (runId !== parsed.runId) {
        return {
          ok: false,
          reason: `workflow-process principal scoped to runId ${JSON.stringify(parsed.runId)} may not write under ${WORKFLOW_RUN_RUNS_PREFIX}/${runId}/`,
        };
      }
    }
  }
  return { ok: true };
}

/**
 * Walk the `mailbox/INBOX/` subtree and validate its shape. The only
 * entry permitted directly under `mailbox/` is the `INBOX/` directory;
 * the only entries permitted under `mailbox/INBOX/` are the mutable
 * `index.json` file and `<uid>.eml` message files. Each entry must be a
 * leaf blob rather than a nested directory. Returns the flat set of
 * `<uid>.eml` blob
 * paths so the caller can hold retained messages immutable against the
 * prior tree, plus `indexPresent` -- whether `index.json` exists under
 * the INBOX -- so the caller can enforce index continuity. An absent
 * `mailbox/` subtree lists as empty and contributes no message paths.
 */
async function enumerateMailboxInbox(
  listing: TreeListing,
): Promise<
  | { ok: true; emlPaths: Set<string>; indexPresent: boolean }
  | { ok: false; reason: string }
> {
  const emlPaths = new Set<string>();
  let indexPresent = false;
  const mailboxChildren = await listing(WORKFLOW_RUN_MAILBOX_PREFIX);
  if (mailboxChildren.size === 0) return { ok: true, emlPaths, indexPresent };
  for (const child of mailboxChildren.keys()) {
    if (child !== WORKFLOW_RUN_MAILBOX_INBOX_DIR) {
      return {
        ok: false,
        reason: `mailbox subtree contains unexpected entry ${JSON.stringify(child)} under ${WORKFLOW_RUN_MAILBOX_PREFIX}/; only "${WORKFLOW_RUN_MAILBOX_INBOX_DIR}" is allowed`,
      };
    }
  }
  const inboxPath = `${WORKFLOW_RUN_MAILBOX_PREFIX}/${WORKFLOW_RUN_MAILBOX_INBOX_DIR}`;
  if (mailboxChildren.get(WORKFLOW_RUN_MAILBOX_INBOX_DIR)?.type !== "tree") {
    return {
      ok: false,
      reason: `mailbox ${inboxPath} is a blob, not a directory carrying "${WORKFLOW_RUN_MAILBOX_INDEX_FILE}" and <uid>.eml message files`,
    };
  }
  const inboxEntries = await listing(inboxPath);
  if (inboxEntries.size === 0) {
    return {
      ok: false,
      reason: `mailbox ${inboxPath} is an empty directory; it must carry "${WORKFLOW_RUN_MAILBOX_INDEX_FILE}" and <uid>.eml message files`,
    };
  }
  for (const [entry, info] of inboxEntries) {
    const entryPath = `${inboxPath}/${entry}`;
    if (entry === WORKFLOW_RUN_MAILBOX_INDEX_FILE) {
      if (info.type !== "blob") {
        return {
          ok: false,
          reason: `mailbox ${entryPath} is a directory; the mailbox index must be a single file`,
        };
      }
      indexPresent = true;
      continue;
    }
    if (!MAILBOX_EML_FILENAME_RE.test(entry)) {
      return {
        ok: false,
        reason: `mailbox entry ${entryPath} does not match "${WORKFLOW_RUN_MAILBOX_INDEX_FILE}" or <uid>.eml (uid a decimal integer >= 1)`,
      };
    }
    if (info.type !== "blob") {
      return {
        ok: false,
        reason: `mailbox message ${entryPath} is a directory; each message must be a single .eml file`,
      };
    }
    emlPaths.add(entryPath);
  }
  return { ok: true, emlPaths, indexPresent };
}

/**
 * Validate the `mailbox/INBOX/` subtree (design conversational-mailbox).
 * Enforces the subtree shape via `enumerateMailboxInbox`, then holds a
 * RETAINED `<uid>.eml` message blob byte-identical against the prior tree
 * by its blob OID. A prior `<uid>.eml` absent from the prospective tree is
 * a legal expunge: a step agent physically removes a message from the
 * live INBOX. The raw bytes are not lost -- they stay reachable through the parent commit, and
 * a `workflow-run` repo's objects are never GC'd, so the
 * expunged message survives in history for the life of the run repo. The
 * audit trail therefore rests on "these objects are never pruned", not on
 * the live tree being monotonic.
 *
 * The `index.json` entry is mutable, but must PERSIST once it existed: if
 * the prior tree carried an index and the prospective tree drops it, the
 * whole mailbox has vanished, which would reset `uidValidity` / `uidNext`
 * on the next open and force uid reuse from 1. That is rejected. A
 * well-behaved backing always rewrites `index.json` on flush, so the guard
 * fails no legitimate push. Mirrors the blob-immutability discipline the
 * `runs/<runId>/blobs/` subtree uses, minus the deletion direction.
 */
async function validateMailboxSubtree(
  readBlob: (path: string) => Promise<Uint8Array>,
  priorReadBlob: (path: string) => Promise<Uint8Array | null>,
  prospectiveListing: TreeListing,
  priorListing: TreeListing,
  cache: ParseCache,
): Promise<ValidatePushResult> {
  const prospective = await enumerateMailboxInbox(prospectiveListing);
  if (!prospective.ok) return prospective;
  const prior = await enumerateMailboxInbox(priorListing);
  if (!prior.ok) {
    return {
      ok: false,
      reason: `prior tree's mailbox subtree is structurally invalid: ${prior.reason}`,
    };
  }
  for (const emlPath of prospective.emlPaths) {
    if (!prior.emlPaths.has(emlPath)) continue; // newly added
    const immutable = await checkRetainedBlobUnchanged(
      emlPath,
      prospectiveListing,
      priorListing,
      "mailbox message",
      "a retained mailbox message is immutable",
    );
    if (!immutable.ok) return immutable;
  }
  if (prior.indexPresent && !prospective.indexPresent) {
    return {
      ok: false,
      reason: `mailbox ${WORKFLOW_RUN_MAILBOX_PREFIX}/${WORKFLOW_RUN_MAILBOX_INBOX_DIR}/${WORKFLOW_RUN_MAILBOX_INDEX_FILE} present in the prior tree is missing from the prospective tree; the mailbox index must persist so uidValidity/uidNext continuity holds across reopens`,
    };
  }
  if (prospective.indexPresent) {
    return checkMailboxIndexContinuity(
      readBlob,
      prior.indexPresent ? priorReadBlob : null,
      prospectiveListing,
      priorListing,
      cache,
    );
  }
  return { ok: true };
}

/**
 * Hold a changed `index.json` to its format, to the prior index's
 * `uidValidity` and at least its `uidNext`, and to numbering each message it
 * adds from that `uidNext`: a replacement host reopens the mailbox from it,
 * so a malformed index breaks the mailbox, and a uid it reissues would name a
 * different message than the one the uid named before.
 */
async function checkMailboxIndexContinuity(
  readBlob: (path: string) => Promise<Uint8Array>,
  priorReadBlob: ((path: string) => Promise<Uint8Array | null>) | null,
  prospectiveListing: TreeListing,
  priorListing: TreeListing,
  cache: ParseCache,
): Promise<ValidatePushResult> {
  const indexPath = `${WORKFLOW_RUN_MAILBOX_PREFIX}/${WORKFLOW_RUN_MAILBOX_INBOX_DIR}/${WORKFLOW_RUN_MAILBOX_INDEX_FILE}`;
  const oid = await blobOidAt(prospectiveListing, indexPath);
  const priorOid =
    priorReadBlob === null ? null : await blobOidAt(priorListing, indexPath);
  if (oid !== null && oid === priorOid) return { ok: true };
  const parsed = await parseMailboxIndexCached(
    oid,
    () => readBlob(indexPath),
    `mailbox index ${indexPath}`,
    cache,
  );
  if (!parsed.ok) return parsed;
  const index = parsed.index;
  if (priorReadBlob === null || priorOid === null) return { ok: true };
  const priorParsed = await parseMailboxIndexCached(
    priorOid,
    async () => {
      const bytes = await priorReadBlob(indexPath);
      if (bytes === null) {
        throw new Error(
          `prior mailbox index ${indexPath} was listed but its bytes could not be read`,
        );
      }
      return bytes;
    },
    `prior mailbox index ${indexPath}`,
    cache,
  );
  if (!priorParsed.ok) {
    return {
      ok: false,
      reason: `prior tree's mailbox subtree is structurally invalid: ${priorParsed.reason}`,
    };
  }
  const prior = priorParsed.index;
  if (index.uidValidity !== prior.uidValidity) {
    return {
      ok: false,
      reason: `mailbox index ${indexPath} changes uidValidity from ${String(prior.uidValidity)} to ${String(index.uidValidity)}; a mailbox keeps the uidValidity its uids were issued under`,
    };
  }
  if (index.uidNext < prior.uidNext) {
    return {
      ok: false,
      reason: `mailbox index ${indexPath} lowers uidNext from ${String(prior.uidNext)} to ${String(index.uidNext)}; a mailbox never reissues a uid`,
    };
  }
  const priorUids = new Set(prior.messages.map((message) => message.uid));
  const reissued = index.messages.find(
    (message) => !priorUids.has(message.uid) && message.uid < prior.uidNext,
  );
  if (reissued !== undefined) {
    return {
      ok: false,
      reason: `mailbox index ${indexPath} adds uid ${String(reissued.uid)} below the prior uidNext ${String(prior.uidNext)}; a mailbox never reissues a uid`,
    };
  }
  return { ok: true };
}

/**
 * Parse a mailbox index through the scope's cache. A pack receive checks
 * each changed index against its prior version, which an earlier commit
 * of the receive carried, so the cache reads and parses each version
 * once. An index that is not a blob has no OID to key on, and its read
 * fails. A failed parse is not cached: it rejects the push.
 */
async function parseMailboxIndexCached(
  oid: string | null,
  read: () => Promise<Uint8Array>,
  label: string,
  cache: ParseCache,
): Promise<{ ok: true; index: MailboxIndex } | { ok: false; reason: string }> {
  const hit = oid === null ? undefined : cache.mailboxIndexes.get(oid);
  if (hit !== undefined) return { ok: true, index: hit };
  const text = new TextDecoder().decode(await read());
  let index: MailboxIndex;
  try {
    index = parseMailboxIndex(text, label);
  } catch (cause) {
    return {
      ok: false,
      reason: cause instanceof Error ? cause.message : String(cause),
    };
  }
  if (oid !== null) cache.mailboxIndexes.set(oid, index);
  return { ok: true, index };
}

export const workflowRunKindHandler: KindHandler = {
  kind: "workflow-run",
  directoryPrefix: "workflow-runs",
  async validatePush({
    repoId,
    ref,
    principal,
    topLevelTreePaths,
    readBlob,
    listDir,
    listDirOids,
    priorReadBlob,
    priorListDir,
    priorListDirOids,
    changedPathPrefixes,
    validationScope,
  }): Promise<ValidatePushResult> {
    const prospectiveListing = makeTreeListing(listDirOids);
    const priorListing = makeTreeListing(priorListDirOids);
    const cache = parseCacheFor(validationScope);
    // Bound the per-run event/blob walks to the runs this commit could
    // have touched. The substrate guarantees a prefix-preserving commit
    // mutates only paths under `changedPathPrefixes`; every run outside
    // them is carried forward byte-identical, so its per-run invariants
    // (seq-contiguity, terminal-lock, append-only, blob-immutability)
    // cannot change and were already validated when the run was last
    // written. `scopeRunIds` is the set of run ids under a
    // `runs/<runId>/` change prefix. It stays `undefined` -- validate
    // every run -- whenever the substrate could not bound the change set
    // (`changedPathPrefixes` is undefined) OR a change prefix touches the
    // `runs/` subtree at a coarser-than-per-run granularity (a bare
    // `runs/` prefix, which cannot identify which run changed), so the
    // scoping never narrows below what the substrate can prove.
    const scopeRunIds = runScopeFromChangedPrefixes(changedPathPrefixes);
    for (const entry of topLevelTreePaths) {
      if (
        entry.startsWith(`${WORKFLOW_RUN_CONTROL_PREFIX}/`) ||
        entry === WORKFLOW_RUN_CONTROL_PREFIX
      ) {
        return {
          ok: false,
          reason: `top-level entry ${JSON.stringify(entry)} is under the unsupported ${WORKFLOW_RUN_CONTROL_PREFIX}/ subtree`,
        };
      }
      if (!ALLOWED_TOP_LEVEL.has(entry)) {
        return {
          ok: false,
          reason: `unexpected top-level entry ${JSON.stringify(entry)}; allowed: "${WORKFLOW_RUN_RUNS_PREFIX}", "${WORKFLOW_RUN_ADDRESSES_PREFIX}", "${WORKFLOW_RUN_MAILBOX_PREFIX}", "${WORKFLOW_RUN_GITIGNORE_PATH}"`,
        };
      }
    }

    const scopingCheck = await enforceWorkflowProcessPathScope(
      principal,
      topLevelTreePaths,
      listDir,
    );
    if (!scopingCheck.ok) {
      logger.debug`workflow-run validatePush rejected ${repoId.kind}/${repoId.id} on ${ref}: ${scopingCheck.reason}`;
      return scopingCheck;
    }

    // A subtree with the parent's tree OID is byte-identical to the
    // parent's, which passed these walks when it was written, and each
    // walk reads nothing outside its own subtree. The OIDs come from the
    // two trees, so the skip trusts no caller's claim about what the
    // commit touched. Only two trees with one OID, or no entry on either
    // side, count as unchanged: an entry that keeps the OID but turns
    // into a file lists as absent, so it must reach the deletion checks.
    const prospectiveTop = await prospectiveListing("");
    const priorTop = await priorListing("");
    const subtreeChanged = (name: string): boolean => {
      const next = prospectiveTop.get(name);
      const before = priorTop.get(name);
      if (next === undefined || before === undefined) return next !== before;
      return (
        next.type !== "tree" ||
        before.type !== "tree" ||
        next.oid !== before.oid
      );
    };

    let consumedEvidence: readonly ConsumedWorkflowDispatch[] = [];
    let prunedEvidence: CommitDispatchEvidence["pruned"] = [];
    if (subtreeChanged(WORKFLOW_RUN_ADDRESSES_PREFIX)) {
      const claimCheck = await validateClaimCheckSubtree(
        listDir,
        readBlob,
        priorReadBlob,
        priorListDir,
        prospectiveListing,
        priorListing,
        cache,
      );
      if (!claimCheck.ok) {
        logger.debug`workflow-run validatePush rejected ${repoId.kind}/${repoId.id} on ${ref}: ${claimCheck.reason}`;
        return claimCheck;
      }
      consumedEvidence = claimCheck.consumed;
      prunedEvidence = claimCheck.pruned;
    }

    if (subtreeChanged(WORKFLOW_RUN_MAILBOX_PREFIX)) {
      // A prospective tree that drops the subtree still goes through the
      // walk so the index-continuity guard fires on the vanished
      // `index.json` (a message-only expunge is legal; dropping the whole
      // mailbox is not).
      const mailboxCheck = await validateMailboxSubtree(
        readBlob,
        priorReadBlob,
        prospectiveListing,
        priorListing,
        cache,
      );
      if (!mailboxCheck.ok) {
        logger.debug`workflow-run validatePush rejected ${repoId.kind}/${repoId.id} on ${ref}: ${mailboxCheck.reason}`;
        return mailboxCheck;
      }
    }

    const runsPresent =
      topLevelTreePaths.includes(WORKFLOW_RUN_RUNS_PREFIX) ||
      priorTop.has(WORKFLOW_RUN_RUNS_PREFIX);
    if (!runsPresent) {
      // A workflow-run repo without any `runs/` directory in either
      // the prior or the prospective tree is a genesis state for the
      // events subtree — `.gitignore`-only or claim-check-only trees
      // are accepted so the asset routes' init can land before any
      // run has produced an event.
      return {
        ok: true,
        dispatchEvidence: {
          consumed: consumedEvidence,
          accepted: [],
          pruned: prunedEvidence,
        },
      };
    }

    const enumerated = await enumerateEventBlobs(listDir, scopeRunIds);
    if (!enumerated.ok) {
      logger.debug`workflow-run validatePush rejected ${repoId.kind}/${repoId.id} on ${ref}: ${enumerated.reason}`;
      return { ok: false, reason: enumerated.reason };
    }

    const newlyTerminalRuns: NewlyTerminalRun[] = [];
    const approvalWaitChanges: ApprovalWaitChange[] = [];
    const acceptedEvidence: AcceptedWorkflowDispatch[] = [];
    for (const [runId, entries] of enumerated.runs) {
      if (entries.length === 0) {
        return {
          ok: false,
          reason: `run ${runId} has an empty events directory`,
        };
      }
      // Sequence contiguity: per-run events must run contiguously
      // through the tip from whatever seq the first entry uses. Without
      // this, a downstream consumer that iterates the log by seq would
      // skip past a gap silently. `entries` is sorted by filenameSeq
      // above. Producers start new logs at seq 1; the substrate checks
      // contiguity independently of the first entry's sequence number.
      const firstEntry = entries[0];
      if (firstEntry === undefined) throw new Error("unreachable");
      const baseSeq = firstEntry.filenameSeq;
      for (let i = 0; i < entries.length; i++) {
        const e = entries[i];
        if (e === undefined) throw new Error("unreachable");
        const expectedSeq = baseSeq + i;
        if (e.filenameSeq !== expectedSeq) {
          const expectedPath = `${WORKFLOW_RUN_RUNS_PREFIX}/${runId}/${WORKFLOW_RUN_EVENTS_DIR}/${String(expectedSeq)}.json`;
          return {
            ok: false,
            reason: `run ${runId} events have a sequence gap: ${expectedPath} is missing (next observed is ${e.blobPath})`,
          };
        }
      }
      const retained: boolean[] = [];
      for (const entry of entries) {
        const priorCheck = await checkRetainedBlobUnchanged(
          entry.blobPath,
          prospectiveListing,
          priorListing,
          "event",
          "event blobs are append-only",
        );
        if (!priorCheck.ok) {
          logger.debug`workflow-run validatePush rejected ${repoId.kind}/${repoId.id} on ${ref}: ${priorCheck.reason}`;
          return priorCheck;
        }
        retained.push(!(await blobIsNewlyAdded(entry.blobPath, priorListing)));
      }
      let terminalSeq: number | null = null;
      let terminalType: string | null = null;
      // The last word this commit adds on each approval the run waits on.
      const approvalWaits = new Map<string, boolean>();
      const afterTerminal = (entry: RunEventBlob): ValidatePushResult => ({
        ok: false,
        reason: `run ${runId} has event at seq ${String(entry.filenameSeq)} after terminal ${String(terminalType)} at seq ${String(terminalSeq)}`,
      });
      for (const [i, entry] of entries.entries()) {
        const newlyAdded = retained[i] !== true;
        // The parent passed these checks, and the blob OID fixes the
        // bytes, so an event the parent holds needs no parse unless it is
        // the parent's last event, whose type the terminal lock reads.
        if (!newlyAdded && retained[i + 1] === true) {
          if (terminalSeq !== null) return afterTerminal(entry);
          continue;
        }
        const parsed = await parseEventBlobCached(
          entry,
          readBlob,
          prospectiveListing,
          cache,
        );
        if (!parsed.ok) {
          logger.debug`workflow-run validatePush rejected ${repoId.kind}/${repoId.id} on ${ref}: ${parsed.reason}`;
          return { ok: false, reason: parsed.reason };
        }
        if (parsed.event.type === "CancelRequested") {
          const origin = parsed.event.origin;
          if (typeof origin !== "string") {
            return {
              ok: false,
              reason: `event ${entry.blobPath} CancelRequested origin must be a string`,
            };
          }
          // Enforce the cancel-origin principal only for a NEWLY-ADDED blob.
          // A CancelRequested's origin-vs-signer rule is a write-time
          // authorization: it belongs to the commit that authors the event. A
          // later commit that merely carries the event forward -- e.g. the
          // run's own workflow-process cascade write of CancelPropagated /
          // RunCancelled -- must not be rejected because the carried-forward
          // cancel was authored under a different (supervisor) signer.
          // Re-checking it protects nothing: the blob OID check above already
          // proves a carried-forward blob is unchanged, and the
          // deletion-direction check proves it cannot be dropped. A tampered
          // (byte-diverged) blob never reaches here --
          // checkRetainedBlobUnchanged rejects it first. Mirrors the
          // newly-terminal gate below, which likewise acts only on a blob
          // absent from the prior tree.
          if (newlyAdded) {
            const principalCheck = checkCancelOriginPrincipal(
              entry.blobPath,
              origin,
              principal,
            );
            if (!principalCheck.ok) {
              logger.debug`workflow-run validatePush rejected ${repoId.kind}/${repoId.id} on ${ref}: ${principalCheck.reason}`;
              return principalCheck;
            }
          }
        }
        if (terminalSeq !== null) return afterTerminal(entry);
        if (newlyAdded) {
          const { dispatch } = parsed.event;
          if (!dispatch.ok) {
            logger.debug`workflow-run validatePush rejected ${repoId.kind}/${repoId.id} on ${ref}: ${dispatch.reason}`;
            return dispatch;
          }
          if (dispatch.accepted !== null) {
            acceptedEvidence.push({ runId, ...dispatch.accepted });
          }
        }
        if (newlyAdded && parsed.event.approvalWait !== undefined) {
          approvalWaits.set(
            parsed.event.approvalWait.correlationId,
            parsed.event.approvalWait.waiting,
          );
        }
        const classified = classifyTerminalEvent(parsed.event.type);
        if (classified.terminal) {
          terminalSeq = entry.filenameSeq;
          terminalType = parsed.event.type;
          // Surface the run as newly terminal only when this commit is
          // the one that ADDS the terminal event -- i.e. the terminal
          // blob is absent from the prior tree. A commit that carries an
          // already-terminal run forward unchanged (a later compaction
          // commit folding the per-event files into one) finds the
          // terminal blob already present in the prior tree and emits no
          // signal, so a downstream consumer keyed on the signal does
          // not double-fire.
          if (newlyAdded) {
            const terminalBytes = await readBlob(entry.blobPath);
            newlyTerminalRuns.push({
              runId,
              status: classified.status,
              terminalEventJson: new TextDecoder().decode(terminalBytes),
            });
          }
        }
      }
      // A run that ended waits on nothing, and its approvals end with it.
      if (terminalSeq === null) {
        for (const [correlationId, waiting] of approvalWaits) {
          approvalWaitChanges.push({ runId, correlationId, waiting });
        }
      }
    }

    const combinedRuns = await validateCombinedEventRuns(
      listDir,
      readBlob,
      priorListDir,
      priorReadBlob,
      prospectiveListing,
      priorListing,
      scopeRunIds,
    );
    if (!combinedRuns.ok) {
      logger.debug`workflow-run validatePush rejected ${repoId.kind}/${repoId.id} on ${ref}: ${combinedRuns.reason}`;
      return { ok: false, reason: combinedRuns.reason };
    }

    const blobsEnumerated = await enumerateRunBlobs(listDir, scopeRunIds);
    if (!blobsEnumerated.ok) {
      logger.debug`workflow-run validatePush rejected ${repoId.kind}/${repoId.id} on ${ref}: ${blobsEnumerated.reason}`;
      return { ok: false, reason: blobsEnumerated.reason };
    }
    for (const blob of blobsEnumerated.blobs) {
      const immutability = await checkRetainedBlobUnchanged(
        blob.blobPath,
        prospectiveListing,
        priorListing,
        "blob",
        "blob entries are immutable once written",
      );
      if (!immutability.ok) {
        logger.debug`workflow-run validatePush rejected ${repoId.kind}/${repoId.id} on ${ref}: ${immutability.reason}`;
        return immutability;
      }
    }

    // Append-only / immutability extended to the deletion direction
    // for the runs subtree. The prospective-tree walks above only
    // see paths PRESENT in the prospective tree; a prospective tree
    // that omits a prior `runs/<runId>/events/<seq>.json` or
    // `runs/<runId>/blobs/<sha>` slips past those iterations
    // entirely. Enumerate the prior tree's runs subtree under the
    // same shapes and reject any prior path that does not reappear.
    const priorEnumerated = await enumerateEventBlobs(
      priorListDir,
      scopeRunIds,
    );
    if (!priorEnumerated.ok) {
      return {
        ok: false,
        reason: `prior tree's runs subtree is structurally invalid: ${priorEnumerated.reason}`,
      };
    }
    const prospectiveEventPaths = new Set<string>();
    for (const entries of enumerated.runs.values()) {
      for (const e of entries) prospectiveEventPaths.add(e.blobPath);
    }
    for (const entries of priorEnumerated.runs.values()) {
      for (const e of entries) {
        if (prospectiveEventPaths.has(e.blobPath)) continue;
        // A run sealed into its combined events.jsonl by this commit
        // legitimately drops its per-event files; the fold was validated
        // byte-for-byte against these same prior blobs above.
        if (combinedRuns.combinedRunIds.has(e.runId)) continue;
        return {
          ok: false,
          reason: `event ${e.blobPath} present in the prior tree is missing from the prospective tree; event blobs are append-only`,
        };
      }
    }
    const priorBlobsEnumerated = await enumerateRunBlobs(
      priorListDir,
      scopeRunIds,
    );
    if (!priorBlobsEnumerated.ok) {
      return {
        ok: false,
        reason: `prior tree's blobs subtree is structurally invalid: ${priorBlobsEnumerated.reason}`,
      };
    }
    const prospectiveBlobPaths = new Set<string>(
      blobsEnumerated.blobs.map((b) => b.blobPath),
    );
    for (const b of priorBlobsEnumerated.blobs) {
      if (prospectiveBlobPaths.has(b.blobPath)) continue;
      return {
        ok: false,
        reason: `blob ${b.blobPath} present in the prior tree is missing from the prospective tree; blob entries are immutable once written`,
      };
    }

    const partsCheck = await validateRunPartsSubtree({
      prospectiveListing,
      priorListing,
      scopeRunIds,
    });
    if (!partsCheck.ok) {
      logger.debug`workflow-run validatePush rejected ${repoId.kind}/${repoId.id} on ${ref}: ${partsCheck.reason}`;
      return partsCheck;
    }

    const stepsCheck = await validateRunStepsSubtree({
      listDir,
      readBlob,
      priorListDir,
      prospectiveListing,
      priorListing,
      scope: stepScopeFromChangedPrefixes(changedPathPrefixes),
      principal,
    });
    if (!stepsCheck.ok) {
      logger.debug`workflow-run validatePush rejected ${repoId.kind}/${repoId.id} on ${ref}: ${stepsCheck.reason}`;
      return stepsCheck;
    }

    return {
      ok: true,
      newlyTerminalRuns,
      approvalWaitChanges,
      dispatchEvidence: {
        consumed: consumedEvidence,
        accepted: [...acceptedEvidence, ...combinedRuns.accepted],
        pruned: prunedEvidence,
      },
    };
  },
  dispatchEvidenceOfPack,
  onRefUpdated() {
    // No cached index today. Consumers read events through the
    // substrate's subscribe / blob-read API.
  },
};

export const workflowRunAuthorize: AuthorizeFn = (
  principal: Principal,
  repoId,
  ref,
  action,
) => {
  if (repoId.kind !== "workflow-run") {
    return {
      allowed: false,
      reason: `workflow-run authorize received non-workflow-run repo ${repoId.kind}/${repoId.id}`,
    };
  }

  if (principal.kind === "hub") {
    return { allowed: true };
  }

  if (principal.kind === "workflow-process") {
    const parsed = WorkflowProcessPrincipal(principal);
    if (parsed instanceof type.errors) {
      return {
        allowed: false,
        reason: `workflow-process principal is malformed: ${parsed.summary}`,
      };
    }
    if (parsed.anchorRunId !== repoId.id) {
      return {
        allowed: false,
        reason: `workflow-process deployment ${parsed.anchorRunId} cannot access workflow-run ${repoId.id}`,
      };
    }
    switch (action) {
      case "init":
      case "writeTree":
      case "receivePack":
      case "createPack":
      case "resolveRef":
        return { allowed: true };
      default: {
        const _exhaustive: never = action;
        return {
          allowed: false,
          reason: `unhandled action: ${String(_exhaustive)}`,
        };
      }
    }
  }

  if (principal.kind === "supervisor") {
    const parsed = SupervisorPrincipal(principal);
    if (parsed instanceof type.errors) {
      return {
        allowed: false,
        reason: `supervisor principal is malformed: ${parsed.summary}`,
      };
    }
    if (parsed.anchorRunId !== repoId.id) {
      return {
        allowed: false,
        reason: `supervisor deployment ${parsed.anchorRunId} cannot access workflow-run ${repoId.id}`,
      };
    }
    switch (action) {
      case "init":
      case "writeTree":
      case "receivePack":
      case "createPack":
      case "resolveRef":
        return { allowed: true };
      default: {
        const _exhaustive: never = action;
        return {
          allowed: false,
          reason: `unhandled action: ${String(_exhaustive)}`,
        };
      }
    }
  }

  if (principal.kind === "sidecar") {
    const parsed = SidecarPrincipal(principal);
    if (parsed instanceof type.errors) {
      return {
        allowed: false,
        reason: `sidecar principal is malformed: ${parsed.summary}`,
      };
    }
    switch (action) {
      case "createPack":
      case "resolveRef":
        return { allowed: true };
      case "init":
      case "writeTree":
      case "receivePack":
        return {
          allowed: false,
          reason: `sidecars may only read workflow-run repos, not ${action}`,
        };
      default: {
        const _exhaustive: never = action;
        return {
          allowed: false,
          reason: `unhandled action: ${String(_exhaustive)}`,
        };
      }
    }
  }

  if (principal.kind === "user") {
    return authorizeUserPrincipal({
      principal,
      repoId,
      ref,
      action,
      resourcePrefix: "workflow-run",
    });
  }

  // Fail closed on any kind not handled above. The tenant-level
  // `workflow` principal kind (`@intx/types` principalKinds) is a
  // grant owner, not a workflow-run repo bearer, and never carries a
  // workflow-run push here -- so it is intentionally left denied.
  return {
    allowed: false,
    reason: `unknown principal kind: ${principal.kind}`,
  };
};

// ---------------------------------------------------------------------
// Claim-check API.
//
// Four operations layer on top of `RepoStore.writeTreeDelta` to give
// the workflow runtime a FIFO claim-check queue per address:
//
//   enqueueInbox          — append a new inbox entry for an inbound
//                           message.
//   dequeueToProcessing   — pick the lexicographically-first inbox
//                           entry and atomically move it to
//                           processing.
//   markConsumed          — atomically remove the processing entry
//                           and write the canonical
//                           consumed/<identity>.json dedup index
//                           entry.
//   replayProcessingToInbox — recovery path that moves every
//                           processing entry no live run owns back to
//                           inbox preserving
//                           its `<receivedAt>-<identity>` filename
//                           key so FIFO ordering survives a crash.
//
// All four route through `writeTreeDelta`, scoped to the per-address
// subtree via `changedPathPrefixes`. The substrate serializes concurrent
// claim-check operations on the per-repo lock and invokes each
// operation's `computeDelta` callback with a `prior` view of the
// committed tree. The callback reads only what it needs directly --
// `prior.listDirOids` for a directory's names and OIDs, and
// `prior.readBlobByOid` for a specific entry's bytes -- and returns a
// TARGETED delta (the `puts` and `deletes` for the paths that change),
// not the full subtree. The substrate applies that delta atomically over
// the prior tree, carrying every untouched entry forward by OID and
// landing the whole delta in a single commit, which is the atomic-commit
// guarantee these operations require.

export function addressSegmentFor(address: string): string {
  // The substrate boundary is the only place URL-encoding happens.
  // `validatePush` rejects non-round-trip segments; mirroring the same
  // encoder here is the only legitimate way to produce one.
  return encodeURIComponent(address);
}

function addressPrefix(addressSegment: string): string {
  return `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${addressSegment}/`;
}

function inboxPath(addressSegment: string, key: string): string {
  return `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${addressSegment}/${WORKFLOW_RUN_INBOX_DIR}/${key}.json`;
}

function processingPath(addressSegment: string, key: string): string {
  return `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${addressSegment}/${WORKFLOW_RUN_PROCESSING_DIR}/${key}.json`;
}

function consumedPath(addressSegment: string, identity: string): string {
  return `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${addressSegment}/${WORKFLOW_RUN_CONSUMED_DIR}/${identity}.json`;
}

function watermarkPath(addressSegment: string): string {
  return `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${addressSegment}/${WORKFLOW_RUN_WATERMARK_FILE}`;
}

function filenameKey(receivedAt: number, identity: string): string {
  return `${String(receivedAt)}-${identity}`;
}

type ClaimCheckEntry = { name: string; oid: string };

type AddressListing = {
  inbox: ClaimCheckEntry[];
  processing: ClaimCheckEntry[];
  consumed: ClaimCheckEntry[];
  watermark: number;
};

/**
 * Read one address's claim-check listing from the parent commit: the
 * filenames and blob OIDs directly under
 * `addresses/<addressSegment>/{inbox,processing,consumed}/` (NOT their
 * bytes), plus the retention watermark. The bytes of the single entry a
 * leg actually moves are read separately by OID via
 * `prior.readBlobByOid`, so the unbounded consumed/ dedup index is
 * enumerated (one `listDirOids` per bucket, names and OIDs only) but
 * never read blob-by-blob. Every read goes through the store's
 * cache-backed `prior` closures under the write lock. An empty listing
 * covers the repo/ref/address-absent first-write states -- all
 * legitimate for a brand-new operation.
 */
async function readAddressListing(
  prior: PriorDeltaReads,
  addressSegment: string,
): Promise<AddressListing> {
  const listing: AddressListing = {
    inbox: [],
    processing: [],
    consumed: [],
    watermark: 0,
  };
  const addrDir = `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${addressSegment}`;
  for (const child of await prior.listDirOids(addrDir)) {
    if (child.name === WORKFLOW_RUN_WATERMARK_FILE) {
      const blob = await prior.readBlobByOid(child.oid);
      listing.watermark = parseWatermark(blob, watermarkPath(addressSegment));
      continue;
    }
    const bucket =
      child.name === WORKFLOW_RUN_INBOX_DIR
        ? listing.inbox
        : child.name === WORKFLOW_RUN_PROCESSING_DIR
          ? listing.processing
          : child.name === WORKFLOW_RUN_CONSUMED_DIR
            ? listing.consumed
            : null;
    if (bucket === null) continue;
    for (const entry of await prior.listDirOids(`${addrDir}/${child.name}`)) {
      bucket.push({ name: entry.name, oid: entry.oid });
    }
  }
  return listing;
}

function utf8(s: string): Uint8Array {
  return new TextEncoder().encode(s);
}

function decodeQueueEnvelopeOrThrow(
  bytes: Uint8Array,
  blobPath: string,
): ClaimCheckEnvelope {
  let parsed: unknown;
  try {
    parsed = JSON.parse(new TextDecoder().decode(bytes));
  } catch (cause) {
    throw new Error(`claim_check_corrupt_json: ${blobPath}`, { cause });
  }
  const validated = ClaimCheckEnvelope(parsed);
  if (validated instanceof type.errors) {
    throw new Error(
      `claim_check_envelope_invalid: ${blobPath}: ${validated.summary}`,
    );
  }
  return validated;
}

function decodeConsumedEnvelopeOrThrow(
  bytes: Uint8Array,
  blobPath: string,
): ConsumedEnvelope {
  let parsed: unknown;
  try {
    parsed = JSON.parse(new TextDecoder().decode(bytes));
  } catch (cause) {
    throw new Error(`claim_check_corrupt_json: ${blobPath}`, { cause });
  }
  const validated = ConsumedEnvelope(parsed);
  if (validated instanceof type.errors) {
    throw new Error(
      `claim_check_consumed_invalid: ${blobPath}: ${validated.summary}`,
    );
  }
  return validated;
}

/**
 * Decode the per-address retention watermark from its blob bytes. The
 * caller treats an absent watermark blob as 0 (the address has never
 * pruned; nothing refused).
 */
function parseWatermark(bytes: Uint8Array, watermarkFull: string): number {
  let parsed: unknown;
  try {
    parsed = JSON.parse(new TextDecoder().decode(bytes));
  } catch (cause) {
    throw new Error(`claim_check_corrupt_json: ${watermarkFull}`, { cause });
  }
  const validated = WatermarkEnvelope(parsed);
  if (validated instanceof type.errors) {
    throw new Error(
      `claim_check_watermark_invalid: ${watermarkFull}: ${validated.summary}`,
    );
  }
  return validated.watermark;
}

export type EnqueueInboxArgs = {
  address: string;
  /** The inbound mail's Message-ID. */
  messageId: string;
  /**
   * The sender the hub authenticated for the mail. The entry is filed under
   * the delivery key derived from this sender and `messageId` (see
   * `deriveDeliveryKey`), so it must be non-empty and hold no NUL.
   */
  authenticatedSender: string;
  receivedAt: number;
  /**
   * Base64 of the inbound mail's raw MIME bytes. Inlined on the
   * claim-check envelope so the workflow-process child can recover its
   * step input at `trigger.fired` time (§3a -- the
   * supervisor is the sole mail owner and has no separate durable byte
   * store the child reads).
   */
  rawMessage?: string;
};

export type EnqueueInboxResult = {
  commitSha: string;
  inboxKey: string;
  envelope: ClaimCheckEnvelope;
};

/**
 * Which already-present state an `enqueueInbox` call found the message
 * in. Every value is POSITIVE evidence the message's bytes are durably on
 * disk (inbox/processing) or were already consumed -- so a caller gating a
 * receipt on the enqueue may safely acknowledge on any of them.
 */
export type EnqueueAlreadyPresentReason =
  | "duplicate"
  | "already_inbox"
  | "processing"
  | "consumed";

/**
 * Outcome of an `enqueueInbox` call. Modeled as a value (not an exception)
 * precisely because the return/throw boundary is the ack/withhold boundary
 * for a caller gating a durable-receipt ack: a returned outcome is safe to
 * acknowledge (the bytes are on disk -- freshly written or already present),
 * a throw is not (the write could not complete or its disposition cannot be
 * decided). `enqueued` is the only outcome that added a new inbox entry. A
 * dispatch-driving caller wakes its loop on it, and on `duplicate` or
 * `already_inbox`: an earlier call can have landed that entry and failed
 * before its caller woke the loop.
 */
export type EnqueueInboxOutcome =
  | ({ outcome: "enqueued" } & EnqueueInboxResult)
  | { outcome: "already-present"; reason: EnqueueAlreadyPresentReason };

/**
 * Internal signal thrown from the `enqueueInbox` merge callback when the
 * message is already present in a queue state. Caught at the `enqueueInbox`
 * boundary and turned into an `already-present` outcome; never escapes. It
 * carries the specific `reason` so the boundary maps it without re-deriving.
 */
class InboxEntryAlreadyPresent extends Error {
  constructor(
    readonly reason: EnqueueAlreadyPresentReason,
    message: string,
  ) {
    super(message);
    this.name = "InboxEntryAlreadyPresent";
  }
}

/**
 * Thrown by `enqueueInbox` when the inbound's `receivedAt` is strictly below
 * the address's retention watermark. This is refusal under UNCERTAINTY, not
 * proof of prior receipt: the consumed dedup entry that would rule out a
 * duplicate may have been pruned, so the substrate can no longer tell a
 * duplicate from a never-processed message and refuses rather than risk
 * reprocessing. A caller gating a durable-receipt ack MUST NOT acknowledge on
 * this -- acking an "I cannot tell" would terminally drop a message that was
 * never written. It is its own type (not a generic Error) so that a caller,
 * and monitoring, can surface it as a distinct loud signal rather than
 * blending it into ordinary I/O-failure noise.
 *
 * Structurally unreachable on the mail-inbound path today: `enqueueInbox` is
 * only ever called with a freshly stamped `receivedAt` (a redelivery
 * re-stamps `Date.now()` rather than carrying the original), and the watermark
 * only ever advances to at most `consumedAt - retentionHorizonMs <= now`, so a
 * fresh `receivedAt` sits a full horizon above it. The sole path that carries
 * an original (old) `receivedAt` back into the queue is
 * `replayProcessingToInbox`, which writes straight to `inbox/` and bypasses
 * this gate entirely. If any redelivery source is ever changed to carry the
 * original `receivedAt` into `enqueueInbox`, this becomes reachable and its
 * withhold-not-ack handling becomes load-bearing.
 */
export class StaleInboxEnqueueError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "StaleInboxEnqueueError";
  }
}

/**
 * Append a new sender-scoped inbox entry for `address`, filed under the
 * delivery key derived from `authenticatedSender` and `messageId`. The merge
 * callback reads the address listing under the per-repo lock and returns a
 * delta that adds the one entry.
 *
 * Returns `already-present` when the message is already in a queue state at
 * the address, including an inbox entry at a different `receivedAt`. The
 * check runs inside the merge callback, so it also catches the
 * concurrent-enqueue race that the per-repo lock alone cannot surface. Two
 * lookups decide it:
 *
 *   - The delivery key: an entry filed under the key counts only when its
 *     envelope carries that key.
 *   - The bare Message-ID: an entry filed under it counts only when its
 *     envelope carries no key. Such a legacy entry de-duplicates by
 *     Message-ID alone, whatever the sender, so a mail consumed in the
 *     legacy form does not run again when it is redelivered. This lookup
 *     stays for as long as legacy entries can exist, which is indefinitely:
 *     an address that gets no more mail never prunes its legacy `consumed/`
 *     entries.
 *
 * A filename alone never decides a hit, because a Message-ID can be the same
 * string as a delivery key.
 */
export async function enqueueInbox(
  store: RepoStore,
  principal: Principal,
  repoId: RepoId,
  args: EnqueueInboxArgs,
): Promise<EnqueueInboxOutcome> {
  const addressSegment = addressSegmentFor(args.address);
  const ref = WORKFLOW_RUN_CLAIM_CHECK_REF;
  const deliveryKey = await deriveDeliveryKey(
    args.authenticatedSender,
    args.messageId,
  );
  const inboxKey = filenameKey(args.receivedAt, deliveryKey);
  const envelope: ClaimCheckEnvelope = {
    messageId: args.messageId,
    authenticatedSender: args.authenticatedSender,
    deliveryKey,
    receivedAt: args.receivedAt,
    address: args.address,
    ...(args.rawMessage !== undefined ? { rawMessage: args.rawMessage } : {}),
  };
  const newInboxPath = inboxPath(addressSegment, inboxKey);
  const inboxFname = `${inboxKey}.json`;
  const label = `address ${args.address} message ${args.messageId} (delivery key ${deliveryKey})`;
  // The two forms an existing entry for this message can take: the
  // sender-scoped form under the delivery key, and the legacy form under the
  // bare Message-ID.
  const forms: {
    identity: string;
    matches: (fields: MessageIdentityFields) => boolean;
  }[] = [
    {
      identity: deliveryKey,
      matches: (fields) => fields.deliveryKey === deliveryKey,
    },
    {
      identity: args.messageId,
      matches: (fields) => fields.deliveryKey === undefined,
    },
  ];
  // The already-present cases throw `InboxEntryAlreadyPresent` from the merge
  // callback and are caught here into an `already-present` outcome; the
  // stale-refusal throws `StaleInboxEnqueueError`, and a substrate/I/O failure
  // throws a generic error -- both of those propagate. The return/throw split
  // is deliberate and load-bearing: it is the ack/withhold boundary for a
  // caller gating a durable-receipt ack (return = safe to ack, throw =
  // withhold), so `stale` sits with I/O on the throw side, NOT with the
  // already-present cases (see `StaleInboxEnqueueError`).
  let commitSha: string;
  try {
    ({ commitSha } = await store.writeTreeDelta(principal, repoId, ref, {
      changedPathPrefixes: new Set([addressPrefix(addressSegment)]),
      message: `enqueue inbox ${args.address} ${deliveryKey}`,
      computeDelta: async (_parentCommitSha, prior) => {
        const listing = await readAddressListing(prior, addressSegment);
        // Refuse a definitively-stale enqueue: a message whose receivedAt
        // is strictly below the retention watermark could have had its
        // consumed/ dedup entry pruned, so a duplicate can no longer be
        // ruled out. Reject it LOUDLY rather than risk reprocessing. This
        // is the second half of the exactly-once guarantee: above the
        // watermark the consumed/ index is authoritative; below it, refuse.
        if (args.receivedAt < listing.watermark) {
          throw new StaleInboxEnqueueError(
            `claim_check_stale_enqueue: ${label} receivedAt ${String(args.receivedAt)} is below the retention watermark ${String(listing.watermark)}; its dedup entry may have been pruned, so it is refused as definitively-stale`,
          );
        }
        const readQueueEntry = async (dir: string, entry: ClaimCheckEntry) =>
          decodeQueueEnvelopeOrThrow(
            await prior.readBlobByOid(entry.oid),
            `${addressPrefix(addressSegment)}${dir}/${entry.name}`,
          );
        const exact = listing.inbox.find((e) => e.name === inboxFname);
        if (exact !== undefined) {
          const exactEnvelope = await readQueueEntry(
            WORKFLOW_RUN_INBOX_DIR,
            exact,
          );
          if (exactEnvelope.deliveryKey === deliveryKey) {
            throw new InboxEntryAlreadyPresent(
              "duplicate",
              `claim_check_duplicate_inbox: ${newInboxPath} already exists`,
            );
          }
          // A legacy entry whose Message-ID is this delivery key holds the
          // path. A write over it would drop that mail, so refuse. The
          // refusal withholds the ack, so the mail is not lost. A
          // redelivery at a new receivedAt does not recover it: while a
          // legacy entry holds this identity in inbox, processing or
          // consumed, the validator refuses a second position for it, so
          // the mail stays withheld.
          throw new Error(
            `claim_check_inbox_path_taken: ${newInboxPath} holds a different message`,
          );
        }
        for (const form of forms) {
          const consumed = listing.consumed.find(
            (e) => e.name === `${form.identity}.json`,
          );
          if (consumed === undefined) continue;
          const consumedEnvelope = decodeConsumedEnvelopeOrThrow(
            await prior.readBlobByOid(consumed.oid),
            consumedPath(addressSegment, form.identity),
          );
          if (form.matches(consumedEnvelope)) {
            throw new InboxEntryAlreadyPresent(
              "consumed",
              `claim_check_already_consumed: ${label} is already in the consumed dedup index as ${form.identity}`,
            );
          }
        }
        for (const form of forms) {
          const processing = findQueueEntry(listing.processing, form.identity);
          if (processing === undefined) continue;
          const processingEnvelope = await readQueueEntry(
            WORKFLOW_RUN_PROCESSING_DIR,
            processing,
          );
          if (form.matches(processingEnvelope)) {
            throw new InboxEntryAlreadyPresent(
              "processing",
              `claim_check_already_processing: ${label} is currently in processing as ${form.identity}`,
            );
          }
        }
        // Reject a second inbox entry for the same message at a different
        // receivedAt. The validatePush atomicity check also catches a
        // second entry under one identity on the commit path, but surfacing
        // it here gives the caller a precise outcome and keeps the bad tree
        // off the substrate.
        for (const form of forms) {
          const inboxDup = findQueueEntry(listing.inbox, form.identity);
          if (inboxDup === undefined) continue;
          const inboxEnvelope = await readQueueEntry(
            WORKFLOW_RUN_INBOX_DIR,
            inboxDup,
          );
          if (form.matches(inboxEnvelope)) {
            throw new InboxEntryAlreadyPresent(
              "already_inbox",
              `claim_check_already_inbox: ${label} is already in the inbox at ${inboxPath(addressSegment, inboxDup.name.slice(0, -".json".length))}`,
            );
          }
        }
        return {
          puts: { [newInboxPath]: utf8(JSON.stringify(envelope)) },
          deletes: [],
        };
      },
    }));
  } catch (err) {
    if (err instanceof InboxEntryAlreadyPresent) {
      return { outcome: "already-present", reason: err.reason };
    }
    throw err;
  }
  return { outcome: "enqueued", commitSha, inboxKey, envelope };
}

export type DequeueToProcessingResult = {
  commitSha: string;
  key: string;
  envelope: ClaimCheckEnvelope;
} | null;

/**
 * Move the FIFO-first inbox entry for `address` to processing.
 * Returns `null` when the inbox is empty so the caller can
 * distinguish "nothing to do" from "operation failed".
 *
 * FIFO is keyed on the parsed numeric `receivedAt` prefix of the
 * inbox filename, with a lexicographic identity tiebreak. The
 * substrate does NOT rely on uniform digit widths — sorting raw
 * filenames would put `"100-…"` ahead of `"99-…"` since `'1' < '9'`,
 * which violates the FIFO invariant.
 */
export async function dequeueToProcessing(
  store: RepoStore,
  principal: Principal,
  repoId: RepoId,
  address: string,
): Promise<DequeueToProcessingResult> {
  const addressSegment = addressSegmentFor(address);
  const ref = WORKFLOW_RUN_CLAIM_CHECK_REF;
  let dequeued: { key: string; envelope: ClaimCheckEnvelope } | null = null;
  const delta: WriteTreeDeltaArgs = {
    changedPathPrefixes: new Set([addressPrefix(addressSegment)]),
    message: `dequeue ${address}`,
    computeDelta: async (_parentCommitSha, prior) => {
      const listing = await readAddressListing(prior, addressSegment);
      const inboxDir = `${addressPrefix(addressSegment)}${WORKFLOW_RUN_INBOX_DIR}/`;
      // Sort by numeric receivedAt with an identity tiebreak. A raw
      // string sort would not agree with chronological order when
      // receivedAt values have non-uniform digit widths.
      type InboxCandidate = {
        entry: ClaimCheckEntry;
        receivedAt: number;
        identity: string;
      };
      const candidates: InboxCandidate[] = [];
      for (const entry of listing.inbox) {
        const parsed = parseQueueFilename(entry.name);
        if (parsed === null) {
          throw new Error(
            `claim_check_invalid_inbox_filename: ${inboxDir}${entry.name}`,
          );
        }
        candidates.push({ entry, ...parsed });
      }
      candidates.sort((a, b) => {
        if (a.receivedAt !== b.receivedAt) return a.receivedAt - b.receivedAt;
        if (a.identity < b.identity) return -1;
        if (a.identity > b.identity) return 1;
        return 0;
      });
      const first = candidates[0];
      if (first === undefined) {
        // Empty inbox: nothing to move. The commit is a no-op rewrite of
        // the same tree; the caller reads `dequeued === null`.
        dequeued = null;
        return { puts: {}, deletes: [] };
      }
      const firstPath = `${inboxDir}${first.entry.name}`;
      const key = first.entry.name.slice(0, -".json".length);
      const bytes = await prior.readBlobByOid(first.entry.oid);
      const envelope = decodeQueueEnvelopeOrThrow(bytes, firstPath);
      dequeued = { key, envelope };
      return {
        puts: { [processingPath(addressSegment, key)]: bytes },
        deletes: [firstPath],
      };
    },
  };
  const commitSha = await store
    .writeTreeDelta(principal, repoId, ref, delta)
    .then(
      (written) => written.commitSha,
      (cause: unknown) => {
        // The move landed and only its sync failed, so the entry is in
        // processing/ and no later dequeue takes it. A crash that rolls the
        // ref back leaves it in the inbox for the next dispatch instead.
        if (!(cause instanceof RefNotDurableError)) throw cause;
        logger.warn`Dequeued mail for ${address}, but its ref is not durable: ${cause.message}`;
        return cause.oid;
      },
    );
  if (dequeued === null) return null;
  const captured: { key: string; envelope: ClaimCheckEnvelope } = dequeued;
  return { commitSha, key: captured.key, envelope: captured.envelope };
}

export type ReadProcessingEntryResult = {
  envelope: ClaimCheckEnvelope;
} | null;

/**
 * Read the processing-queue entry filed under `identity` (see
 * `claimCheckIdentity`) at `address` without mutating the tree. Returns the
 * decoded claim-check envelope (carrying, when the enqueuer inlined them, the
 * base64 `rawMessage` bytes) or `null` when no processing entry exists for
 * the identity.
 *
 * This is the read half of mailbox ownership (§3a): the supervisor's
 * dispatch loop moves an inbox entry to processing and forwards a
 * `trigger.fired{messageId}` to the workflow-process child; the child
 * calls this to recover the inbound message bytes that become its step
 * input.
 *
 * The read is a flat working-tree read of
 * `addresses/<seg>/processing/`. The substrate materializes each
 * claim-check commit's touched paths into the repo's working tree (the
 * delta write removes each deleted path and writes each put after
 * validation passes), so a read issued after `dequeueToProcessing`
 * committed -- which is exactly when the supervisor forwards
 * `trigger.fired` -- observes the processing entry. Reading the working tree (rather than walking the
 * committed git tree) matches the workflow-process child's sibling
 * read of `runs/<runId>/events/`. Because the
 * read issues no commit it cannot race the supervisor's `markConsumed`
 * write; it returns a point-in-time snapshot of the directory.
 */
export async function readProcessingEntry(
  store: RepoStore,
  _principal: Principal,
  repoId: RepoId,
  address: string,
  identity: string,
): Promise<ReadProcessingEntryResult> {
  const addressSegment = addressSegmentFor(address);
  const repoDir = store.getRepoDir(repoId);
  const processingDir = `${repoDir}/${WORKFLOW_RUN_ADDRESSES_PREFIX}/${addressSegment}/${WORKFLOW_RUN_PROCESSING_DIR}`;
  let filenames: string[];
  try {
    filenames = await fs.promises.readdir(processingDir);
  } catch (cause) {
    // A missing processing directory is the legitimate "no entry yet"
    // state; any other failure surfaces.
    if (
      cause instanceof Error &&
      (cause as NodeJS.ErrnoException).code === "ENOENT"
    ) {
      return null;
    }
    throw cause;
  }
  for (const filename of filenames) {
    if (parseQueueFilename(filename)?.identity !== identity) continue;
    const blobPath = `${processingDir}/${filename}`;
    const bytes = await fs.promises.readFile(blobPath);
    const envelope = decodeQueueEnvelopeOrThrow(
      new Uint8Array(bytes),
      blobPath,
    );
    return { envelope };
  }
  return null;
}

/**
 * Whether `address` holds inbox entries no dispatch has taken yet. Reads the
 * committed tree, as dequeue does: a failed write can leave the checkout
 * without an entry Git still holds.
 */
export async function hasInboxEntries(
  store: RepoStore,
  principal: Principal,
  repoId: RepoId,
  address: string,
): Promise<boolean> {
  const reads = await store.openCommittedReads(
    principal,
    repoId,
    WORKFLOW_RUN_CLAIM_CHECK_REF,
  );
  if (reads === null) return false;
  const inbox = await reads.listDir(
    `${addressPrefix(addressSegmentFor(address))}${WORKFLOW_RUN_INBOX_DIR}`,
  );
  return inbox.some((entry) => entry.name.endsWith(".json"));
}

export type MarkConsumedArgs = {
  address: string;
  /** The processing entry's identity (see `claimCheckIdentity`). */
  identity: string;
  runId: string;
  consumedAt: number;
  /**
   * Present when the supervisor deliberately refused the message instead of
   * delivering it to the run. The consumed entry remains the durable dedup
   * record, while Hub projection uses this detail to fail (rather than settle)
   * an allocation-dispatch row.
   */
  rejection?: {
    code: string;
    message: string;
  };
  /**
   * Retention horizon for the consumed dedup index, in milliseconds.
   * The commit advances the per-address watermark to
   * `consumedAt - retentionHorizonMs` (never backward, never past the
   * entry being written) and prunes consumed entries below it. The
   * boot edge resolves the operator's `CONSUMED_RETENTION_MS` config
   * to a concrete value and threads it here. Omit to apply
   * `DEFAULT_CONSUMED_RETENTION_MS` (24h).
   */
  retentionHorizonMs?: number;
};

export type MarkConsumedResult = {
  commitSha: string;
  envelope: ConsumedEnvelope;
  /** Watermark the commit advanced to (epoch-ms `receivedAt` horizon). */
  watermark: number;
  /** Identities whose consumed entries this commit pruned. */
  prunedIdentities: string[];
};

/**
 * `markConsumed` found no processing entry for the message: it is in the
 * consumed index already, or was never dequeued. Retrying cannot succeed.
 */
export class NotInProcessingError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "NotInProcessingError";
  }
}

/**
 * Atomically remove the processing entry for `identity` at `address`,
 * write the canonical `consumed/<identity>.json` dedup index entry,
 * advance the per-address retention watermark, and prune consumed
 * entries the watermark has passed. The caller is expected to have
 * called `dequeueToProcessing` for this identity; calling
 * `markConsumed` without a matching processing entry throws
 * `NotInProcessingError`.
 *
 * The consumed envelope carries the processing entry's `messageId`,
 * `authenticatedSender` and `deliveryKey`, and preserves its original
 * `receivedAt`, so the dedup index doubles as an audit record.
 *
 * Retention (the bounded-`consumed/` contract): the watermark advances
 * to `max(priorWatermark, min(consumedAt - retentionHorizonMs,
 * thisEntry.receivedAt))` -- monotonic, and never past the entry being
 * written so the new entry is always retained. Every consumed entry
 * whose `receivedAt` is strictly below the new watermark is dropped
 * (the oldest age-ordered tail). `consumed/` therefore reaches a
 * bounded steady state of roughly one horizon's worth of entries
 * instead of growing one entry per message forever.
 */
export async function markConsumed(
  store: RepoStore,
  principal: Principal,
  repoId: RepoId,
  args: MarkConsumedArgs,
): Promise<MarkConsumedResult> {
  const addressSegment = addressSegmentFor(args.address);
  const ref = WORKFLOW_RUN_CLAIM_CHECK_REF;
  const retentionHorizonMs =
    args.retentionHorizonMs ?? DEFAULT_CONSUMED_RETENTION_MS;
  let consumedEnvelope: ConsumedEnvelope | null = null;
  let advancedWatermark = 0;
  const prunedIdentities: string[] = [];
  const { commitSha } = await store.writeTreeDelta(principal, repoId, ref, {
    changedPathPrefixes: new Set([addressPrefix(addressSegment)]),
    message: `consume ${args.address} ${args.identity}`,
    computeDelta: async (_parentCommitSha, prior) => {
      const listing = await readAddressListing(prior, addressSegment);
      const consumedFull = consumedPath(addressSegment, args.identity);
      const consumedFname = `${args.identity}.json`;
      if (listing.consumed.some((e) => e.name === consumedFname)) {
        throw new NotInProcessingError(
          `claim_check_already_consumed: ${consumedFull} already in the dedup index`,
        );
      }
      const processingDir = `${addressPrefix(addressSegment)}${WORKFLOW_RUN_PROCESSING_DIR}/`;
      const processingEntry = findQueueEntry(listing.processing, args.identity);
      if (processingEntry === undefined) {
        throw new NotInProcessingError(
          `claim_check_processing_not_found: address ${args.address} message ${args.identity} has no processing entry`,
        );
      }
      const processingFull = `${processingDir}${processingEntry.name}`;
      const processingBytes = await prior.readBlobByOid(processingEntry.oid);
      const processingEnvelope = decodeQueueEnvelopeOrThrow(
        processingBytes,
        processingFull,
      );
      const envelope: ConsumedEnvelope = {
        messageId: processingEnvelope.messageId,
        ...(processingEnvelope.authenticatedSender !== undefined
          ? { authenticatedSender: processingEnvelope.authenticatedSender }
          : {}),
        ...(processingEnvelope.deliveryKey !== undefined
          ? { deliveryKey: processingEnvelope.deliveryKey }
          : {}),
        receivedAt: processingEnvelope.receivedAt,
        address: args.address,
        runId: args.runId,
        consumedAt: args.consumedAt,
        ...(args.rejection !== undefined ? { rejection: args.rejection } : {}),
      };
      consumedEnvelope = envelope;

      // The watermark may only advance, and never past the entry this
      // commit writes (so the new entry is always retained -- a message
      // consumed long after receipt may legitimately sit below
      // `consumedAt - horizon`, and it is pruned on a later commit once
      // the watermark passes ITS receivedAt).
      const horizonBoundary = args.consumedAt - retentionHorizonMs;
      const newWatermark = Math.max(
        listing.watermark,
        Math.min(horizonBoundary, envelope.receivedAt),
      );
      advancedWatermark = newWatermark;

      // Prune the oldest consumed tail: read each retained consumed
      // entry's receivedAt and drop any that has fallen strictly below
      // the new watermark. This is the one leg that must scan the
      // consumed index — its filenames carry only the identity, so the
      // receivedAt lives in the bytes — and is the residual the
      // consumed-shard lever removes. The new entry (added via puts) is
      // never below the watermark by construction.
      const consumedDir = `${addressPrefix(addressSegment)}${WORKFLOW_RUN_CONSUMED_DIR}/`;
      const deletes: string[] = [processingFull];
      for (const entry of listing.consumed) {
        const blobPath = `${consumedDir}${entry.name}`;
        const bytes = await prior.readBlobByOid(entry.oid);
        const consumedReceivedAt = decodeConsumedEnvelopeOrThrow(
          bytes,
          blobPath,
        ).receivedAt;
        if (consumedReceivedAt < newWatermark) {
          prunedIdentities.push(entry.name.slice(0, -".json".length));
          deletes.push(blobPath);
        }
      }
      return {
        puts: {
          [consumedFull]: utf8(JSON.stringify(envelope)),
          [watermarkPath(addressSegment)]: utf8(
            JSON.stringify({ watermark: newWatermark }),
          ),
        },
        deletes,
      };
    },
  });
  if (consumedEnvelope === null) throw new Error("unreachable");
  const captured: ConsumedEnvelope = consumedEnvelope;
  return {
    commitSha,
    envelope: captured,
    watermark: advancedWatermark,
    prunedIdentities,
  };
}

export type ReplayProcessingToInboxResult = {
  commitSha: string;
  replayedKeys: string[];
  /** Owned entries left in processing/ for their live run to consume. */
  retainedIdentities: string[];
};

export type ScanRunsForBootResult = {
  ownedIdentities: Set<string>;
  pendingSealRunIds: string[];
};

/**
 * Walk `runs/` once and return the two boot-recovery inputs the supervisor's
 * spawn needs, from one snapshot of the committed history at `ref`:
 *
 * - `ownedIdentities`: the claim-check identities that NON-terminal runs
 *   took -- the messages a live run still owns, the one that started it and
 *   each follow-up turn's. A run's `RunStarted` records the identity as
 *   `consumedDeliveryKey` for a sender-scoped entry or as `consumedMessageId`
 *   for a legacy entry, and never both; a follow-up turn's `SignalReceived`
 *   records it as its signal id. Spawn and every respawn feed this into
 *   `replayProcessingToInbox`'s `ownedIdentities`, which compares it with
 *   each entry's claim-check identity. A parked run's message is then not
 *   re-admitted to inbox and dispatched a second time while the run is
 *   recovered by re-driving its durable log. Without this, the re-drive AND
 *   the re-triggered fresh run both re-park the same awaitSignal gate on the
 *   same runId, and the two concurrent runtime bodies race to a corrupt
 *   terminal; a follow-up turn redelivered to a run that already received it
 *   is ignored, and its dispatch waits for a turn that never comes.
 * - `pendingSealRunIds`: runs that are terminal but still in per-event form --
 *   an interrupted fold left them unsealed. Spawn hands these to the recovery
 *   sweep, which re-runs the idempotent fold. A terminal event is a *proposal*:
 *   the authoritative decision is `compactRunEvents`, which independently
 *   re-checks the run's max-seq event and no-ops a run that is not actually
 *   terminal, so this scan may be loose.
 *
 * Only committed history shows what a run took: a write lays its files in the
 * checkout before it commits, so a failed write leaves an event there that the
 * resumed run never reads, and mail held back for it would never be handled.
 * The run events live on the run-event ref; the claim-check ref
 * (`refs/heads/events`) cannot see them, which is why this lives at the caller
 * rather than inside `replayProcessingToInbox`'s single-ref delta. A run whose
 * log is sealed (combined `events.jsonl`, only permitted for a terminated run)
 * contributes to neither set; an absent `runs/` directory yields empty
 * results. `runId` limits the walk to that one run: a respawn needs only the
 * top-level run, the one mail reaches. A walk of one run rejects when it
 * cannot read that run, since an empty result would put back mail it took.
 */
export async function scanRunsForBoot(
  store: RepoStore,
  principal: Principal,
  repoId: RepoId,
  ref: string,
  opts: { readonly runId?: string } = {},
): Promise<ScanRunsForBootResult> {
  const owned = new Set<string>();
  const pendingSealRunIds: string[] = [];
  const reads = await store.openCommittedReads(principal, repoId, ref);
  if (reads === null) return { ownedIdentities: owned, pendingSealRunIds };
  let runIds = (await reads.listDir(WORKFLOW_RUN_RUNS_PREFIX)).flatMap(
    (entry) => (entry.type === "tree" ? [entry.name] : []),
  );
  if (opts.runId !== undefined) {
    const only = opts.runId;
    runIds = runIds.filter((runId) => runId === only);
  }
  const decoder = new TextDecoder();
  for (const runId of runIds) {
    const runPath = `${WORKFLOW_RUN_RUNS_PREFIX}/${runId}`;
    let eventEntries: CommittedTreeEntry[];
    try {
      // A sealed run (combined events file) is terminal by the handler's
      // own invariant -- only a terminated run is sealed -- so it owns
      // nothing and is already folded.
      const runChildren = await reads.listDir(runPath);
      if (
        runChildren.some(
          (entry) =>
            entry.type === "blob" && entry.name === WORKFLOW_RUN_EVENTS_FILE,
        )
      ) {
        continue;
      }
      // Empty when the run has no events yet (grants may be staged before
      // the first event).
      eventEntries = await reads.listDir(
        `${runPath}/${WORKFLOW_RUN_EVENTS_DIR}`,
      );
    } catch (cause) {
      if (opts.runId !== undefined) {
        throw new Error(
          `scanRunsForBoot: reading events for run ${runId} failed`,
          { cause },
        );
      }
      // A failed read drops the run from BOTH result sets, and a live run
      // dropped from ownedIdentities gets its message re-admitted and
      // dispatched a second time on the same runId -- the double-driver
      // corruption this scan exists to prevent. Surface it, but still skip:
      // aborting the whole boot scan over one run is worse.
      logger.error`scanRunsForBoot: reading events for run ${runId} failed; skipping it may re-admit its message and start a second run on the same runId: ${cause instanceof Error ? cause.message : String(cause)}`;
      continue;
    }
    let terminal = false;
    // The message that started the run, and the mail of each turn it took
    // since: a follow-up message is delivered with its claim-check identity
    // as the signal id.
    const taken: string[] = [];
    for (const entry of eventEntries) {
      if (entry.type !== "blob" || !entry.name.endsWith(".json")) continue;
      let parsed: unknown;
      try {
        parsed = JSON.parse(
          decoder.decode(await reads.readBlobByOid(entry.oid)),
        );
      } catch (cause) {
        if (opts.runId !== undefined) {
          throw new Error(
            `scanRunsForBoot: reading event ${entry.name} for run ${runId} failed`,
            { cause },
          );
        }
        // A corrupt or unreadable event drops this run's classification: a
        // missed RunStarted re-admits its message (a second run on the same
        // runId), a missed terminal event skips a needed seal. Surface it,
        // but skip the event rather than abort the scan.
        logger.error`scanRunsForBoot: reading event ${entry.name} for run ${runId} failed; skipping it may re-admit its message and start a second run on the same runId: ${cause instanceof Error ? cause.message : String(cause)}`;
        continue;
      }
      if (
        typeof parsed !== "object" ||
        parsed === null ||
        !("type" in parsed)
      ) {
        continue;
      }
      const type = parsed.type;
      if (typeof type !== "string") continue;
      if (TERMINAL_EVENT_TYPES.has(type)) {
        terminal = true;
        break;
      }
      if (type === "RunStarted") {
        const key =
          "consumedDeliveryKey" in parsed
            ? parsed.consumedDeliveryKey
            : undefined;
        const mid =
          "consumedMessageId" in parsed ? parsed.consumedMessageId : undefined;
        if (typeof key === "string") taken.push(key);
        else if (typeof mid === "string") taken.push(mid);
      }
      if (type === "SignalReceived" && "signalId" in parsed) {
        const signalId = parsed.signalId;
        if (typeof signalId === "string") taken.push(signalId);
      }
    }
    if (terminal) {
      pendingSealRunIds.push(runId);
      continue;
    }
    for (const identity of taken) owned.add(identity);
  }
  return { ownedIdentities: owned, pendingSealRunIds };
}

export type WorkflowRunLifecycle = "absent" | "live" | "terminal";

/**
 * Classify a run's lifecycle from a read surface: a sealed combined log is
 * terminal; otherwise the latest per-event file decides terminal-vs-live, and a
 * run with no events is absent. The surface owns every read detail -- the
 * absent/ENOENT discrimination, the entry filter, and wrapping an
 * unreadable latest event as `workflow_run_event_unreadable` -- so this core
 * never sees a raw read error.
 */
async function classifyRunLifecycle<
  E extends { readonly seq: number },
>(surface: {
  sealedLogPresent(): Promise<boolean>;
  listEventEntries(): Promise<readonly E[]>;
  readEvent(entry: E): Promise<unknown>;
}): Promise<WorkflowRunLifecycle> {
  if (await surface.sealedLogPresent()) return "terminal";
  const entries = await surface.listEventEntries();
  const latest = entries.reduce<E | undefined>(
    (candidate, entry) =>
      candidate === undefined || entry.seq > candidate.seq ? entry : candidate,
    undefined,
  );
  if (latest !== undefined) {
    const parsed = await surface.readEvent(latest);
    if (
      typeof parsed === "object" &&
      parsed !== null &&
      "type" in parsed &&
      typeof parsed.type === "string" &&
      TERMINAL_EVENT_TYPES.has(parsed.type)
    ) {
      return "terminal";
    }
  }
  return entries.length === 0 ? "absent" : "live";
}

/** Read one run's lifecycle from a committed workflow-run tree. */
export async function readCommittedWorkflowRunLifecycle(
  reads: CommittedReads | null,
  runId: string,
): Promise<WorkflowRunLifecycle> {
  if (reads === null) return "absent";
  const runPath = `${WORKFLOW_RUN_RUNS_PREFIX}/${runId}`;
  const eventsPath = `${runPath}/${WORKFLOW_RUN_EVENTS_DIR}`;
  return classifyRunLifecycle<{ seq: number; name: string; oid: string }>({
    async sealedLogPresent() {
      const runChildren = await reads.listDir(runPath);
      return runChildren.some(
        (entry) =>
          entry.type === "blob" && entry.name === WORKFLOW_RUN_EVENTS_FILE,
      );
    },
    async listEventEntries() {
      const eventEntries = await reads.listDir(eventsPath);
      return eventEntries.flatMap((entry) => {
        if (entry.type !== "blob") return [];
        const seq = parseEventSeq(entry.name);
        return seq === null ? [] : [{ seq, name: entry.name, oid: entry.oid }];
      });
    },
    async readEvent(entry) {
      const eventPath = `${eventsPath}/${entry.name}`;
      try {
        return JSON.parse(
          new TextDecoder().decode(await reads.readBlobByOid(entry.oid)),
        );
      } catch (cause) {
        throw new Error(`workflow_run_event_unreadable: ${eventPath}`, {
          cause,
        });
      }
    },
  });
}

export type ReplayProcessingToInboxOpts = {
  /**
   * Claim-check identities (see `claimCheckIdentity`) a LIVE (non-terminal)
   * run already took: the mail that started it, each follow-up turn's, and
   * the signals it received. Recovery re-drives that run against the durable
   * log, so re-admitting one to `inbox/` would dispatch a SECOND run on the
   * shared runId, or a turn the run already has. Entries in this set are
   * left in `processing/` and returned as `retainedIdentities`, which the
   * supervisor consumes once the run reaches a new park or ends. The caller
   * computes this by reading the run event logs, which live on a DIFFERENT
   * ref (`refs/heads/main`) than the claim-check subtree this operation
   * commits to (`refs/heads/events`).
   * Empty/absent means replay every processing entry (the pre-existing
   * behaviour: recover all orphans).
   */
  ownedIdentities?: ReadonlySet<string>;
  /**
   * Replay only the entries with these claim-check identities, and leave
   * every other processing entry where it is, unreported. For a caller that
   * knows no run took these while runs are still going, which makes a scan
   * for `ownedIdentities` race the runs it reads.
   */
  onlyIdentities?: ReadonlySet<string>;
};

/**
 * Recovery path: move every processing entry at `address` that no live
 * run owns back to inbox preserving the original
 * `<receivedAt>-<identity>` filename key so FIFO ordering survives a
 * workflow-process crash. Returns the set of keys that were moved and
 * the identities of the owned entries left in place; when nothing was moved
 * the returned `replayedKeys` is empty (and the commit is a no-op
 * rewrite of the same tree).
 *
 * The replay is atomic across all processing entries — a partial
 * replay that left some entries in processing would corrupt the
 * FIFO discipline (the next dequeue would pull the wrong entry).
 *
 * Watermark carve-out (load-bearing — do NOT "tighten" this): the
 * replay deliberately does NOT apply the `receivedAt < watermark`
 * stale-reject that `enqueueInbox` applies. A `processing/` entry was
 * already dequeued past the dedup index, so re-admitting it to
 * `inbox/` even when its `receivedAt` has fallen below an advanced
 * watermark is correct — the message is a legitimately in-flight one
 * recovered after a crash, not a fresh inbound that could be a
 * duplicate. Applying the stale-reject here would silently LOSE that
 * message. The watermark only ever gates fresh inbound at the enqueue
 * boundary; the recovery replay is exempt by design.
 */
export async function replayProcessingToInbox(
  store: RepoStore,
  principal: Principal,
  repoId: RepoId,
  address: string,
  opts: ReplayProcessingToInboxOpts = {},
): Promise<ReplayProcessingToInboxResult> {
  const addressSegment = addressSegmentFor(address);
  const ref = WORKFLOW_RUN_CLAIM_CHECK_REF;
  const ownedIdentities = opts.ownedIdentities ?? new Set<string>();
  const replayedKeys: string[] = [];
  const retainedIdentities: string[] = [];
  const { commitSha } = await store.writeTreeDelta(principal, repoId, ref, {
    changedPathPrefixes: new Set([addressPrefix(addressSegment)]),
    message: `replay processing ${address}`,
    computeDelta: async (_parentCommitSha, prior) => {
      const listing = await readAddressListing(prior, addressSegment);
      const processingDir = `${addressPrefix(addressSegment)}${WORKFLOW_RUN_PROCESSING_DIR}/`;
      const inboxDir = `${addressPrefix(addressSegment)}${WORKFLOW_RUN_INBOX_DIR}/`;
      const inboxNames = new Set(listing.inbox.map((e) => e.name));
      const puts: Record<string, string | Uint8Array> = {};
      const deletes: string[] = [];
      for (const entry of listing.processing) {
        const bytes = await prior.readBlobByOid(entry.oid);
        // A processing entry whose run is still live (non-terminal durable
        // log) is owned by the recovery re-drive of that same run. Re-
        // admitting the message to inbox would dispatch a SECOND run for
        // it, colliding with the re-drive on the shared runId. Leave such
        // an entry in processing; the supervisor consumes it once the run
        // reaches a new park or ends. Only genuinely orphaned entries (no
        // run, or a terminal run) are replayed. The run logs live on a
        // different ref, so the caller precomputes the owned set.
        const envelope = decodeQueueEnvelopeOrThrow(
          bytes,
          `${processingDir}${entry.name}`,
        );
        if (
          opts.onlyIdentities !== undefined &&
          !opts.onlyIdentities.has(claimCheckIdentity(envelope))
        ) {
          continue;
        }
        if (ownedIdentities.has(claimCheckIdentity(envelope))) {
          retainedIdentities.push(claimCheckIdentity(envelope));
          continue;
        }
        const inboxFull = `${inboxDir}${entry.name}`;
        if (inboxNames.has(entry.name)) {
          throw new Error(
            `claim_check_replay_collision: ${inboxFull} already exists; cannot replay processing entry`,
          );
        }
        // Re-admit the in-flight entry WITHOUT the watermark stale-reject
        // enqueueInbox applies: it was already past dedup, so a
        // below-watermark receivedAt is no reason to refuse it. Applying
        // the stale-check here would lose a legitimately in-flight
        // message after a crash. Do not tighten this.
        puts[inboxFull] = bytes;
        deletes.push(`${processingDir}${entry.name}`);
        replayedKeys.push(entry.name.slice(0, -".json".length));
      }
      return { puts, deletes };
    },
  });
  return { commitSha, replayedKeys, retainedIdentities };
}
