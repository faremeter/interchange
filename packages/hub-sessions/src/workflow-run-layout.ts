// The layout of a workflow-run repo: its refs, directory and file names,
// path builders, and the event and mailbox file names. Every module that
// reads or writes a workflow-run repo takes these names from here, so a
// writer and a reader cannot disagree on where a value lives. This module
// imports no other hub-sessions module. The claim-check queue and consumed
// file names stay with the claim-check code in `workflow-run-kind.ts`, which
// also enforces the layout at push time.

import type { WorkflowEvent } from "@intx/workflow/state-machine";

// Workflow-run events commit on the substrate's default branch; the
// supervisor wires the workflow-process child against this ref.
export const WORKFLOW_RUN_REF = "refs/heads/main";

// The claim-check subtree commits on its own ref, so subscribers see one
// coherent claim-check commit stream apart from the run event log.
export const WORKFLOW_RUN_CLAIM_CHECK_REF = "refs/heads/events";

/** The refs that hold a deployment's history. */
export const WORKFLOW_RUN_RESTORE_REFS = [
  WORKFLOW_RUN_REF,
  WORKFLOW_RUN_CLAIM_CHECK_REF,
] as const;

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

/** Filename of a run's combined event log, a sibling of its `events/` dir. */
export const WORKFLOW_RUN_EVENTS_FILE = "events.jsonl";

/** The repo-relative path of one run's grants (`WORKFLOW_RUN_GRANTS_FILE`). */
export function workflowRunGrantsPath(runId: string): string {
  return `${WORKFLOW_RUN_RUNS_PREFIX}/${runId}/${WORKFLOW_RUN_GRANTS_FILE}`;
}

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
/** Suffix of a per-message raw-bytes blob (`<uid>.eml`). */
export const WORKFLOW_RUN_MAILBOX_EML_SUFFIX = ".eml";

/**
 * Per-message filename shape for the `mailbox/INBOX/` subtree:
 * `<uid>.eml`, where `<uid>` is a decimal integer >= 1 (no leading zero,
 * never `0`). Pins the shape so a malformed message name fails the push
 * at the boundary rather than landing silently.
 */
export const MAILBOX_EML_FILENAME_RE = /^[1-9][0-9]*\.eml$/;

/** The `<uid>.eml` file name of a mailbox message. */
export function mailboxEmlFileName(uid: number): string {
  return `${String(uid)}${WORKFLOW_RUN_MAILBOX_EML_SUFFIX}`;
}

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

/** The `<seq>.json` file name of a per-event log entry. */
export function eventFileName(seq: number): string {
  return `${String(seq)}.json`;
}

/**
 * The stored form of a workflow event in the repo: the event with `type` in
 * place of `kind`.
 */
export type OnDiskEvent<E extends WorkflowEvent = WorkflowEvent> =
  E extends WorkflowEvent ? Omit<E, "kind"> & { type: E["kind"] } : never;
