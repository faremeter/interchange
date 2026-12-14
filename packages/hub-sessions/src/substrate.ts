// The db-free substrate layer of this package.
//
// `@intx/hub-sessions` holds two layers: the git-backed repo-store substrate
// (the `RepoStore`, the workflow-run claim-check and event-log primitives, the
// kind-handler protocol) and the db-backed control-plane services (sessions,
// credential push, the websocket layer). The substrate layer never imports
// `@intx/db`; the services layer does. The package barrel (`index.ts`)
// re-exports both, so importing any symbol through it pulls drizzle and the
// rest of the hub data layer into module-evaluation.
//
// This entry exposes only the substrate layer, so any consumer that needs
// repo/substrate access without the control-plane services -- for example a
// process that reads and writes the workflow-run repos but
// runs nowhere near a database -- can import it without dragging `@intx/db`
// into its boot graph. Every symbol re-exported here is defined in a db-free
// module.

export {
  eventFileName,
  MAILBOX_EML_FILENAME_RE,
  mailboxEmlFileName,
  parseEventSeq,
  requireEventSeq,
  WORKFLOW_RUN_ADDRESSES_PREFIX,
  WORKFLOW_RUN_BLOBS_DIR,
  WORKFLOW_RUN_CLAIM_CHECK_REF,
  WORKFLOW_RUN_CONSUMED_DIR,
  WORKFLOW_RUN_CONTROL_PREFIX,
  WORKFLOW_RUN_EVENTS_DIR,
  WORKFLOW_RUN_EVENTS_FILE,
  WORKFLOW_RUN_GITIGNORE_PATH,
  WORKFLOW_RUN_GRANTS_FILE,
  WORKFLOW_RUN_INBOX_DIR,
  WORKFLOW_RUN_MAILBOX_EML_SUFFIX,
  WORKFLOW_RUN_MAILBOX_INBOX_DIR,
  WORKFLOW_RUN_MAILBOX_INDEX_FILE,
  WORKFLOW_RUN_MAILBOX_PREFIX,
  WORKFLOW_RUN_PARTS_DIR,
  WORKFLOW_RUN_PROCESSING_DIR,
  WORKFLOW_RUN_REF,
  WORKFLOW_RUN_RESTORE_REFS,
  WORKFLOW_RUN_RUNS_PREFIX,
  WORKFLOW_RUN_STEP_SEED_FILE,
  WORKFLOW_RUN_STEP_STATE_DIR,
  WORKFLOW_RUN_STEPS_DIR,
  WORKFLOW_RUN_WATERMARK_FILE,
  workflowRunGrantsPath,
  workflowRunStepSeedPath,
  workflowRunStepStatePrefix,
} from "./workflow-run-layout";
export type { OnDiskEvent } from "./workflow-run-layout";

export {
  claimCheckIdentity,
  DEFAULT_CONSUMED_RETENTION_MS,
  dequeueToProcessing,
  enqueueInbox,
  hasInboxEntries,
  markConsumed,
  NotInProcessingError,
  scanRunsForBoot,
  readCommittedWorkflowRunLifecycle,
  readProcessingEntry,
  replayProcessingToInbox,
  StaleInboxEnqueueError,
  MAX_MAIL_PART_PATH_COMPONENT_BYTES,
} from "./workflow-run-kind";
export type {
  ClaimCheckEnvelope,
  WorkflowRunSupervisorPrincipal,
  WorkflowRunWorkflowProcessPrincipal,
  DequeueToProcessingResult,
  EnqueueAlreadyPresentReason,
  EnqueueInboxArgs,
  EnqueueInboxOutcome,
  EnqueueInboxResult,
  MarkConsumedArgs,
  MarkConsumedResult,
  WorkflowRunLifecycle,
  ReplayProcessingToInboxOpts,
  ReplayProcessingToInboxResult,
} from "./workflow-run-kind";

export {
  encodeCombinedEventLog,
  splitCombinedEventLog,
} from "./workflow-run-event-log";

export {
  STEP_STATE_ENTRIES_DIR,
  STEP_STATE_ENTRY_FILE_RE,
  createCommittedStepStateReader,
  isSameStepStateInvocation,
  maxStepStateEntryNumber,
  reconstructStepState,
  serializeStepStateEntry,
  stepStateEntryBucket,
  stepStateEntryBucketPrefix,
  stepStateEntryPath,
  stepStateSpillPath,
} from "./step-state";
export type {
  ReconstructedStepState,
  StepStateContent,
  StepStateInvocation,
  StepStateMetadata,
  StepStateReader,
} from "./step-state";
export {
  readCommittedFile,
  readCommittedStepStateSeed,
} from "./step-state-snapshot";

export {
  MAILBOX_INDEX_VERSION,
  MailboxIndex,
  parseMailboxIndex,
} from "./mailbox-index";

export { subscribeKind } from "./repo-store/subscribe-kind";
export type { SubscribeKindEntry } from "./repo-store/subscribe-kind";

export type {
  CommittedReads,
  CommittedTreeEntry,
  PriorDeltaReads,
  Principal,
  RepoId,
  RepoStore,
  WriteResult,
  InitRepoOpts,
  NewlyTerminalRun,
  RepoDirectoryReads,
} from "./repo-store/types";
export type { LocalRepoStore } from "./repo-store/store";
export { isPlainPathSegment, WriteNotDurableError } from "./repo-store/types";
export { createRepoDirectoryReads } from "./repo-store/directory-reads";
export { createWorkflowRunLocalRepoStore } from "./workflow-run-repo-store";
