// The probe child's job, on any host. `runWorkflowProbeChildFromProcessEnv`
// is the Node process host's wrapper; a host without a process passes its
// own env record, result sink and closure opener.

import { serializeGrantWalk } from "@intx/types/grant-snapshot";
import { hexEncode } from "@intx/types/hex";
import { computeWireDefinitionHash } from "@intx/types/wire-definition-hash";
import {
  collectDeclaredPluginNames,
  projectLiveToInert,
} from "@intx/workflow/projection";

import { encodeEnvelope, type FrameEnvelope } from "../ipc/envelope";
import { signHmac } from "../ipc/crypto";
import {
  DIRECTOR_SOURCE,
  loadWorkflowDefinitionFromClosure,
  loadWorkflowDirectorRegistryFromClosure,
  loadWorkflowPluginToolDefinitionsFromClosure,
  resolveWorkflowModuleEntries,
} from "../workflow-definition-loader";
import type {
  WorkflowClosure,
  WorkflowClosureOpener,
} from "../workflow-closure";
import { parseProbeChildEnv } from "./env";
import { enrichProbeError } from "./errors";
import type { ProbeResultPayload, WalkCapabilities } from "./protocol";

export {
  UnreadableClosureDependencyError,
  type ClosureEntry,
  type ClosurePackage,
  type WorkflowClosure,
  type WorkflowClosureOpener,
  type WorkflowRootManifest,
} from "../workflow-closure";
export type { WalkCapabilities } from "./protocol";

/**
 * One line the child writes to a sink. The bytes must reach the host before
 * the child ends so the result is not truncated.
 */
export type ProbeChildLineWriter = (line: string) => Promise<void>;

/** What `runWorkflowProbeChild` reads its input from and writes its result to. */
export interface RunWorkflowProbeChildOpts {
  /** The env record the host set: the IPC anchors and the closure reference. */
  readonly rawEnv: Readonly<Record<string, string | undefined>>;
  /** Sink for the one result line. */
  readonly writeLine: ProbeChildLineWriter;
  /** Opens the closure the env's closure reference names. */
  readonly openClosure: WorkflowClosureOpener;
}

/**
 * The airlocked child's whole job: read the closure reference and IPC
 * anchors from its fresh env, load+evaluate the workflow entry, run the
 * capability walk plus the live->inert projector, and ship the inert
 * projection + advisory grant set + wire hash back inside one HMAC-signed
 * result frame.
 *
 * A closure that does not open or evaluate (malformed code, an entry that
 * throws, a package with no `interchange.workflow`) is caught and shipped
 * as an `ok: false` frame so the host reaps cleanly and answers
 * `workflow.probe.error` with the reason -- rather than the child crashing
 * and the host seeing a bare "exited without result".
 */
export async function runWorkflowProbeChild(
  walkCapabilities: WalkCapabilities,
  opts: RunWorkflowProbeChildOpts,
): Promise<void> {
  const { channelId, hmacKey, closureRef } = parseProbeChildEnv(opts.rawEnv);

  let payload: ProbeResultPayload;
  try {
    payload = await computeProbePayload(
      await opts.openClosure(closureRef),
      walkCapabilities,
    );
  } catch (err) {
    payload = { ok: false, error: enrichProbeError(err) };
  }

  const envelope: FrameEnvelope = { seq: 0, channelId, payload };
  const envelopeBytes = encodeEnvelope(envelope);
  const mac = hexEncode(await signHmac(envelopeBytes, hmacKey));
  await opts.writeLine(`${JSON.stringify({ envelope, mac })}\n`);
}

async function computeProbePayload(
  closure: WorkflowClosure,
  walkCapabilities: WalkCapabilities,
): Promise<ProbeResultPayload> {
  const definition = await loadWorkflowDefinitionFromClosure({ closure });
  // A child opens the loops and actions modules only at boot, after the
  // operator approved this probe's result, and its own directors module only
  // when the definition names one of its directors.
  await resolveWorkflowModuleEntries({ closure });
  // Load the static tool `definitions` each declared plugin package
  // contributes from the SAME closure, so the walk emits `tool:<name>`
  // grants for plugin-contributed tools (Tier-2 governance). A plugin
  // package reaches an agent only through `env.plugins`, so its tool grant
  // surface is invisible to the walk otherwise -- the run-child would then
  // load the plugin from the closure and the reactor would fail closed on
  // an un-approved `tool:<name>`. The projection hashes the same
  // declarations, so a plugin whose tools change gets a new wire hash.
  const pluginToolDefinitions =
    await loadWorkflowPluginToolDefinitionsFromClosure({
      closure,
      plugins: collectDeclaredPluginNames(definition),
    });
  const projection = projectLiveToInert(definition, pluginToolDefinitions);
  const wireHash = await computeWireDefinitionHash(projection);
  // Compose the director registry from the SAME closure the run-child will,
  // so the `director:<id>` grants advertised here match what the runtime
  // resolves. Built-ins-only when no referenced director id resolves to a
  // package shipping `interchange.directors`.
  const directors = await loadWorkflowDirectorRegistryFromClosure({
    closure,
    definition,
  });
  const walk = walkCapabilities(definition, directors, pluginToolDefinitions);
  // Fail closed on an unresolved director: the runtime does not re-gate
  // `director:<id>` against the approved grant set, so this advertisement is
  // the only approval checkpoint for a director. Shipping an ok probe whose
  // grant set silently omits a director the runtime would still try to
  // resolve would let the operator approve an incomplete manifest. Mirrors
  // the live-authored approval gate (`createApprovalSetGate`).
  const [unresolved] = walk.unresolvedDirectors;
  if (unresolved !== undefined) {
    return {
      ok: false,
      error: `unresolvable director: ${unresolved}; ${DIRECTOR_SOURCE}`,
    };
  }
  return {
    ok: true,
    projection,
    grants: collectDeploymentGrants(walk),
    grantWalkSnapshot: serializeGrantWalk(walk, definition.grantRequirements),
    wireHash,
  };
}

/**
 * Flatten the per-step walk output into the deployment-wide advisory
 * grant set: the deduplicated, sorted union of every step's grant
 * strings. Sorting makes the shipped set order-independent.
 */
function collectDeploymentGrants(walk: ReturnType<WalkCapabilities>): string[] {
  const grants = new Set<string>();
  for (const declarations of walk.perStep.values()) {
    for (const grant of declarations.grants) {
      grants.add(grant);
    }
  }
  return [...grants].sort();
}
