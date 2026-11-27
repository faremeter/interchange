# @intx/hub-agent

Sidecar-side orchestrator. Wires the package-side pieces of the
sidecar runtime — the per-agent key and repo stores, a session
manager, and the hub WebSocket link — into a single start/close
handle, and forwards a spawned child's verified inference events back
to the hub.

In-process harness construction and agent provisioning are retired:
every agent now runs as a supervised workflow-process child on the
workflow-run substrate. What remains in `createSessionManager` is
directory teardown over the agent repo store.

Consumed by `apps/sidecar` as the orchestrator that turns a sidecar
process into a host for hub-deployed agents.

The package root reaches no Node module or Node global outside the list
`tests/workflow/node-free-graph.test.ts` reviews: the orchestrator and
its stores read and write through the `StorageRuntime` the host passes
in. `@intx/hub-agent/node` holds what a Node sidecar adds, the delivery
of a workflow's source assets to its disk: `applyAssetPack` checks an
asset pack out as plain files, `indexAssetPackIntoGitDir` indexes one
into the gitdir `sourceAssetGitDir` names, and
`materializeWorkflowAssets` does either or both for each asset a closure
references. What every host's asset delivery needs stays on the root:
`assetReferenceFormats` says which of the two each asset needs, and
`MAX_INLINE_ASSET_PAYLOAD_BYTES` caps the payload one frame may deliver
inline.

`createSidecarOrchestrator` takes a `SidecarOrchestratorConfig`
specifying how to reach the hub (`hubURL`, `sidecarId`, `token`,
`transport`), the storage runtime and the directory in it that hold agent
state (`runtime`, `dataDir`), the sidecar's crypto operations
(`cryptoOps`), the deployment limits every `hello`
advertises (`capacity`), and the host-injected deploy-router
factory (`createDeployRouter`) that routes every `agent.deploy` frame
on the link. Optional fields supply the multi-step inbound routers
(`mailInboundRouter`, `signalInboundRouter`, `drainInboundRouter`,
`credentialsInboundRouter`), the incarnation report the `hello` carries
(`getIncarnations`) and the routability hooks, and the reconnect
cadence. See `SidecarOrchestratorConfig` in
`src/sidecar-orchestrator.ts` for the full surface.

`HarnessBuilder` is a one-method source-admission seam
(`canBuildSource`) the host supplies: the deploy router calls it to
admit a step's pinned inference source before spawning, so an
unbuildable source is rejected on the control plane rather than during
the next inference call. It is not a harness-wiring seam — the package
declares the shape and stays free of the concrete inference packages
the check consults.
