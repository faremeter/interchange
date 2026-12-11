// Reactor assembly helper.
//
// `createReactorAssembly` is the canonical way to construct a reactor when the
// caller wants the standard wiring: a default size-cap tool-result transform,
// authz as a before-tool extension, and a `BlobReader` over the supplied
// context store. Future reactor consumers (the harness today; in-process agent
// runtimes tomorrow) should use this helper rather than calling `createReactor`
// directly so the wiring stays consistent across composition points.

import type { CredentialMaterialResolver } from "@intx/types";
import { createBlobReader, type BlobReader } from "@intx/types/blob-reader";
import {
  type BeforeToolExtension,
  type ReactorDirector,
} from "@intx/types/reactor";
import {
  type Compactor,
  type ContextTransform,
  type ToolResultTransform,
} from "@intx/types/context-strategy";
import { type ContextStore } from "@intx/types/context-store";
import { type InferenceSource } from "@intx/types/inference-config";
import {
  type ToolDefinition,
  type ToolRunner,
} from "@intx/types/tool-execution";

import {
  createAuthzExtension,
  type AuthzExtensionOptions,
} from "./authz-extension";
import type { CorrelationValidator } from "./correlation";
import type { Dependencies } from "./harness";
import {
  createReactor,
  type Reactor,
  type ReactorConfig,
  type ReactorEmittedEvent,
} from "./reactor";
import { createSizeCapTransform } from "./transforms";

const DEFAULT_SIZE_CAP_MAX_CHARS = 10_000;

/**
 * Configuration for `createReactorAssembly`. Required fields mirror
 * `ReactorConfig`. Optional fields toggle the composed extensions: the helper
 * builds an authz before-tool extension when `authorize` is supplied and
 * always prepends a default size-cap tool-result transform.
 *
 * The helper does NOT wrap the supplied `contextStore`; callers that need
 * additional behavior (the harness wraps for connector-thread state) layer
 * that on themselves before passing the store in.
 */
export type ReactorAssemblyConfig = {
  sessionId: string;
  director: ReactorDirector;
  source: InferenceSource;
  /**
   * Fail over `source` to the next entry in the priority-ordered source
   * list, in place, returning false at the end of the list. Omit for a
   * single-source reactor with no failover target.
   */
  failOverToNextSource?: () => boolean;
  /** Reset `source` to the most-preferred source, in place. */
  resetToPreferredSource?: () => void;
  /**
   * Resolves the active source's credential secret by `credentialId` from the
   * run's credential cell at send time. Threaded verbatim to the reactor;
   * optional, defaulted fail-closed by the harness when omitted.
   */
  readMaterial?: CredentialMaterialResolver;
  toolRunner: ToolRunner;
  contextStore: ContextStore;
  onEvent: (event: ReactorEmittedEvent) => void;

  authorize?: AuthzExtensionOptions["authorize"];
  /**
   * Tool definitions forwarded to the authz extension so it can build the
   * approver-facing snapshot at an `ask` suspension. Only consumed when
   * `authorize` is also supplied. Omitting it puts the authz extension in its
   * no-snapshot mode; the production edge always supplies the resolved set.
   */
  toolDefinitions?: readonly ToolDefinition[];
  beforeToolExtensions?: BeforeToolExtension[];
  toolResultTransforms?: ToolResultTransform[];
  contextTransforms?: ContextTransform[];
  compactors?: Record<string, Compactor>;
  sizeCapMaxChars?: number;

  deps: Dependencies;
  correlationValidator?: CorrelationValidator;
  inferenceRunner?: ReactorConfig["inferenceRunner"];
  gateTimeout?: number;
  shutdownTimeoutMs?: number;
  doomLoopThreshold?: number | false;
};

/**
 * Output of `createReactorAssembly`. The `reactor` is started by the caller as
 * usual. `blobReader` is exposed so the caller can pass it to tool factories
 * that resolve `tool-output:///{callId}` URIs against the same context store
 * the reactor commits to.
 */
export type ReactorAssembly = {
  reactor: Reactor;
  blobReader: BlobReader;
};

/**
 * Build the standard reactor wiring. This is the canonical reactor-assembly
 * path: any consumer that needs the default size-cap transform, authz, and
 * blob reader should call this helper instead of constructing
 * a `ReactorConfig` by hand. Direct `createReactor` use is reserved for
 * reactor-internal tests and any future consumer that genuinely needs a
 * different composition.
 */
export function createReactorAssembly(
  config: ReactorAssemblyConfig,
): ReactorAssembly {
  const {
    sessionId,
    director,
    source,
    failOverToNextSource,
    resetToPreferredSource,
    readMaterial,
    toolRunner,
    contextStore,
    onEvent,
    authorize,
    toolDefinitions,
    beforeToolExtensions: callerBeforeToolExtensions,
    toolResultTransforms: callerToolResultTransforms,
    contextTransforms,
    compactors,
    sizeCapMaxChars,
    deps,
    correlationValidator,
    inferenceRunner,
    gateTimeout,
    shutdownTimeoutMs,
    doomLoopThreshold,
  } = config;

  // Authz is composed in front of any caller-supplied before-tool extensions
  // so policy enforcement runs first. Without authz, the caller's list (if
  // any) is passed through unchanged.
  const authzExtension =
    authorize !== undefined
      ? createAuthzExtension({
          authorize,
          ...(toolDefinitions !== undefined ? { toolDefinitions } : {}),
        })
      : undefined;

  const composedBeforeToolExtensions: BeforeToolExtension[] | undefined =
    authzExtension !== undefined
      ? [authzExtension, ...(callerBeforeToolExtensions ?? [])]
      : callerBeforeToolExtensions;

  // The size-cap transform is always prepended so oversized payloads spill
  // before any caller transform sees them. Caller transforms run after and
  // can rely on the inline content already being bounded.
  const sizeCapTransform = createSizeCapTransform({
    maxChars: sizeCapMaxChars ?? DEFAULT_SIZE_CAP_MAX_CHARS,
    contextStore,
  });
  const composedToolResultTransforms: ToolResultTransform[] = [
    sizeCapTransform,
    ...(callerToolResultTransforms ?? []),
  ];

  // exactOptionalPropertyTypes is on: only set optional keys when defined.
  const reactorConfig: ReactorConfig = {
    sessionId,
    director,
    source,
    ...(failOverToNextSource !== undefined ? { failOverToNextSource } : {}),
    ...(resetToPreferredSource !== undefined ? { resetToPreferredSource } : {}),
    ...(readMaterial !== undefined ? { readMaterial } : {}),
    toolRunner,
    contextStore,
    onEvent,
    deps,
    toolResultTransforms: composedToolResultTransforms,
    ...(composedBeforeToolExtensions !== undefined
      ? { beforeToolExtensions: composedBeforeToolExtensions }
      : {}),
    ...(contextTransforms !== undefined ? { contextTransforms } : {}),
    ...(compactors !== undefined ? { compactors } : {}),
    ...(correlationValidator !== undefined ? { correlationValidator } : {}),
    ...(inferenceRunner !== undefined ? { inferenceRunner } : {}),
    ...(gateTimeout !== undefined ? { gateTimeout } : {}),
    ...(shutdownTimeoutMs !== undefined ? { shutdownTimeoutMs } : {}),
    ...(doomLoopThreshold !== undefined ? { doomLoopThreshold } : {}),
  };

  const reactor = createReactor(reactorConfig);
  const blobReader = createBlobReader(contextStore);

  return { reactor, blobReader };
}
