# Capability-Based Sidecar Placement

Workflows describe the runtime they need without naming a provisioner.
Provisioners advertise runtime guarantees, and tenant policy adds constraints
that workflows cannot weaken.

Capability selectors use grant-style specificity over namespaced identifiers.
A selector is exact (`runtime:browser`), a trailing namespace wildcard
(`runtime:*`), or the global wildcard (`*`). Other wildcard placements are
rejected.

## Workflow requirements

```ts
const workflow = defineWorkflow({
  id: "ios-app-agent",
  agent: iosAppAgent,
  sidecarPlacement: {
    capabilities: [
      { capability: "platform:ios", effect: "require" },
      { capability: "device:simulator", effect: "require" },
    ],
  },
});
```

Rules may require a capability or require that it is blocked:

```ts
type SidecarCapabilityRule = {
  capability: string;
  effect: "require" | "block";
};
```

Grant-style specificity supports broad rules with narrower exceptions:

```ts
const browserOnly = [
  { capability: "runtime:*", effect: "block" },
  { capability: "runtime:browser", effect: "require" },
] satisfies readonly SidecarCapabilityRule[];
```

The namespace rule is itself a guarantee that must be declared. For example,
`browserOnly` matches a provisioner that declares both `runtime:*` as blocked
and the narrower `runtime:browser` exception as available; enumerating exact
blocked runtimes does not establish the namespace-wide guarantee.

Requirements from inline loops, trigger bodies, and child workflows are folded
into the deployment because they execute in the same sidecar. Exact duplicate
`(capability, effect)` rules collapse to their first occurrence; opposing
effects remain distinct so the normal block-wins tie-break still applies.

## Provisioner declarations

```ts
const iosSimulator: SidecarProvisioner = {
  id: "ios-simulator",
  apiVersion: 2,
  bindingFingerprint: "ios-simulator:v1",
  capabilities: [
    { capability: "platform:ios", state: "available" },
    { capability: "device:simulator", state: "available" },
    { capability: "runtime:posix", state: "blocked" },
  ],
  async ensure(_request) {
    return { kind: "accepted" };
  },
  async destroy(_request) {
    return { kind: "destroyed", cleanup: "confirmed" };
  },
};
```

```ts
type SidecarCapabilityDeclaration = {
  capability: string;
  state: "available" | "blocked";
};
```

Asset-sourced workflow deployments automatically reuse validated probe results
for the same pinned revision under the current `WORKFLOW_PROBE_CACHE_VERSION`.
This internal constant in `workflow-probe-cache.ts` must be bumped when probe
behavior or the stored result shape changes. It invalidates probe results while
preserving the revision's frozen dependency resolution.

Probe workers sharing the Hub's cache must use compatible evaluator code and
environments; deployment configuration owns that requirement. Provisioner ids,
binding fingerprints and adapter manifests do not partition the probe cache.
The Hub still checks current placement policy for every deployment.

A cache hit skips the probe sidecar but not the probe choice. The Hub asks the
probe chooser for a probe provisioner before it reads the cache. A deploy
therefore needs a probe provisioner that matches the probe policy, even when
the cache holds the result, and fails if the chooser selects none. A deploy
whose placement hint asks for a [registered sidecar](#registered-sidecars) uses
the built-in `registered` provisioner instead.

An omitted capability is unknown. It does not mean blocked. Provisioners decide
internally whether to create, isolate, share, or reuse their backing capacity.
To place a probe or deployment on a sidecar it already runs, a provisioner
answers `ensure` with that sidecar's id instead of starting capacity for the
identity the request carries. The Hub accepts that sidecar only when it was
minted for the same provisioner binding, last reported the same adapter
manifest, has not been retired or revoked, and has a custodian that may run the
work, whether or not it still hosts other work; otherwise it rejects the
placement with `sidecar_reuse_rejected`. The provisioner decides whether a
sidecar with no work left keeps running idle for later work or stops. The Hub
keeps an idle sidecar connected and routes nothing to it. A provisioner that
keeps it running answers `cleanup: required`, and the Hub removes the deployment
over that connection if it has not already. Stopping a sidecar in answer to a
`destroy` must remove its restorable deployment state and report
`cleanup: confirmed`; one that may host other work needs `retireIfIdle`, below,
to answer `retired` first. A provider returning `cleanup: required` must keep a
sidecar cleanup path available.

The Hub retires a sidecar identity once it learns that no sidecar runs with
it: its `ensure` was rejected, a `destroy` confirmed cleanup, or its
provisioner reported it stopped. A retired identity takes no new work, but
work still on it keeps reconnecting, so work on a sidecar a provisioner wrongly
reported gone is not cut off. Only unregistering retires a registered sidecar,
and it ends its work; see [Registered sidecars](#registered-sidecars). Once
neither current work nor a cleanup obligation is left on it, the Hub refuses
its next handshake: it asks the sidecar to undeploy everything it reports and
closes the socket. Only new handshakes are refused; a connection already open
stays open, idle, until it closes.

The Hub calls the optional `attach` hook once at start with a host whose calls
are scoped to that provisioner's current binding, so a provisioner needs no
record of its own of what is on its sidecars.

`listSidecars` returns every sidecar not retired, idle ones included, and every
retired one with work left, with the deployments and probes on each, and each
one's tenant and principal. Given `sidecarIds`, it returns only those of them. A
sidecar's `scope` is the opaque value its provisioner last returned from an
accepted `ensure` placing work on it. The Hub stores it and never reads it, so a
provisioner can tell whom an idle sidecar serves without a record of its own. A
sidecar's `capacity` is present only on the Hub holding its connection; absent
means unknown, not disconnected. The list is a hint. The Hub records which
sidecar a placement chose only after `ensure` returns; until then the list shows
it as `provisioning` on the identity the request offered. A provisioner capping
probes per sidecar can therefore overshoot, since probe placement has no room
check.

`retireIfIdle` is what permits stopping a sidecar that may host other work. It
retires the sidecar only when nothing is left on it, and answers `retired`,
`in_use`, or `not_owned`. A deployment whose cleanup is still owed counts; one
the Hub confirmed removed and a probe being released do not. It takes the same
sidecar lock as placement, so a placement either commits first and the answer is
`in_use`, or comes later and is refused with `sidecar_reuse_rejected`, which a
deployment retries on a new generation and which fails a probe unless the
chooser selects a provisioner for another attempt (see
[Choosing again after a failed ensure](#choosing-again-after-a-failed-ensure)).
A provisioner retires a sidecar first and stops it afterwards.

A provisioner can do this inside `destroy`. For a connected sidecar, the Hub
removes the deployment's copy and records that before calling `destroy`, so the
last `destroy` on a sidecar gets `retired`, as does each of several at once. The
provisioner stops the sidecar, which must tolerate being repeated, and answers
`cleanup: confirmed`. On `in_use` it answers `cleanup: required` and leaves the
sidecar running.

Within one provisioner, an `ensure` placing work on a sidecar and `retireIfIdle`
on that sidecar must not overlap. The Hub records a placement only after
`ensure` returns, and later still when it has to wait for the sidecar's
inventory, which can take until the connection deadline. Until then
`retireIfIdle` cannot see the placement and answers `retired`; the placement is
then refused, which fails a probe and costs a deployment one of its ensure
attempts. So a provisioner does not offer a sidecar to `ensure` while retiring
it, and does not retire a sidecar its own `ensure` chose until `listSidecars`
shows that placement on it or the placement's `destroy` arrives, whether it
retires from `destroy` or a sweep. A note kept in memory is enough for this: a
provisioner runs in its Hub's process, so the note and an `ensure` in flight are
lost together, and the Hub cleans up such a placement before it tries again.

The Hub does not close this race itself. Provisioner instances on other Hubs
cannot see each other's `ensure` calls, so there a retirement can still land
between an `ensure` choosing a sidecar and the Hub recording the placement. The
refusal then stands: a deployment retries on a new generation, and a probe
fails the deploy that requested it.

A sidecar can still go idle with no `destroy` to notice: the work that made
`destroy` answer `in_use` finished later, or a crash left a worker behind. A
periodic sweep covers these: for each sidecar in the provider's inventory or
`listSidecars`, it calls `retireIfIdle` and stops the worker on `retired`. A
worker that just started answers `in_use`, so the order of those two reads does
not matter. A provisioner that keeps idle sidecars running for later work leaves
them out of the sweep, and the sweep follows the rule above for sidecars its own
`ensure` calls are still placing work on.

A sidecar disconnected at its last `destroy` stays in use. Its copy is not
confirmed removed, so `retireIfIdle` answers `in_use`, and still does once the
disconnect deadline makes the allocation `destroy_failed`. If the sidecar
reconnects, the Hub finishes that cleanup and a later sweep retires it. A
provider that knows the worker is dead reports it with `sidecarStopped`.
Otherwise the sidecar waits for operator recovery of that allocation.

Provider resources are tagged with the sidecar id, which `destroy` needs anyway
because a Hub crash can lose `externalRef`, and with the binding fingerprint. A
sweep touches only resources of the current fingerprint, because the list leaves
out sidecars of an older binding, which may still run healthy work. A placement
the Hub never recorded got no deployment, so nothing is left to release for it
on the sidecar.

`sidecarStopped` reports a sidecar that is already gone, such as one that died.
It retires a sidecar minted for that provisioner's current binding whatever is
on it, and answers `not_owned`, which is final, for any other. A thrown
`sidecarStopped` is transient, so the provisioner retries it. Work on a sidecar
nobody reports waits for its disconnect deadline. Without a report, a stopped
sidecar keeps a valid token, which opens only an idle connection that gets work
only if a provisioner places work on that sidecar again. The same holds for a
sidecar minted under a binding the provisioner no longer has: it cannot report
it, but reuse already refuses it because the binding differs.

A report leaves work still on the sidecar alone by default: disconnected work
keeps its reconnect window, since the provisioner may bring the sidecar back
elsewhere. A provisioner that knows the work will not come back on that
sidecar passes `endReconnectWindow`. The Hub records that on the sidecar and
ends the reconnect window of its disconnected work at once, handing it to the
usual connection loss path, which today replaces a parked run and fails an
active one. Standby alone does not make a deployment replaceable:
one in standby whose run sleeps on a timer, or that has no run yet, fails too.
Work that disconnects later, and work a Hub restart would otherwise give a
fresh window, gets no window either. Work still connected to
the sidecar contradicts the report; the Hub logs it and leaves that work
running until it disconnects. `endReconnectWindow` covers allocations only,
since a probe needs no help: one still waiting for its sidecar fails when its
first-connect window ends, and one already running fails as soon as its
connection drops. The Hub attaches provisioners only after its startup has
scheduled every allocation's reconnect, so a report retried at startup sees
work connected before the restart as disconnected.

A provisioner's declared guarantees, such as `isolation:workload`, must still
hold for work that shares a sidecar. The stock sidecar does not isolate the
work it hosts from each other or from
itself: every workflow child runs as the sidecar's OS user over its data
directory, so work that shares one can read each other's keys and run state,
and any child can read the sidecar's own environment, its Hub token and
credential encryption key included. A provisioner that declares
`isolation:workload` does not share a sidecar.

### Active and retained capacity

A sidecar defaults to 128 active deployments and 256 retained records. Operators
set `SIDECAR_MAX_ACTIVE_DEPLOYMENTS` (positive integer) and
`SIDECAR_MAX_RETAINED_DEPLOYMENTS` (non-negative integer) at sidecar startup;
zero refuses retention and triggers cleanup as described below. The combined
limit cannot exceed 2,048 records. Startup fails if stored inventory
exceeds either configured limit, without deleting records to make it fit.
Starting, running, stopped-but-unconfirmed, and cleanup copies
whose removal is unconfirmed keep their reservation. Confirmed removal frees the
active slot even when releasing the provider's hold is still pending or failed.
The complete `hello` advertises both limits and reports both pools; `welcome`
routes the active copies. The Hub rejects a `hello` that omits its capacity.
The complete `hello` must fit the 64 MiB WebSocket frame-size limit as well as
the record ceiling. Hello errors use the same 4,096-character limit as individual
stop reports.
The Hub reads capacity and retained-copy proofs together from the current
connection and uses the advertised active limit for placement and probe adoption.
Restart resumes active records without stopped or teardown marks and leaves
retained records unspawned.

A full sidecar rejects a new deployment before accepting or starting it. Its
`agent.deploy.error` carries `error: { code: "capacity_full", message }`, which the Hub records
as `sidecar_deployment_rejected` and releases through ordinary cleanup. An error
with code `deployment_failed` or a missing reply still leaves initialization uncertain.
Refusal still requires cleanup of history the Hub may have restored before sending
the deploy frame; it does not confirm removal.

For a terminal run, the Hub requests `workflow.control` with `action: retain`.
A reconnect reporting a terminal copy live triggers this request immediately
after welcome; the lifecycle sweep shares an in-flight request and retries failures.
The sidecar stops execution and durably records `retention: kept` before
acknowledging the freed active slot. Reconnect replays that decision in hello.
The lifecycle sweep requests retention in the background, with at most eight
requests in flight per sidecar and one per allocation. Copies already awaiting
a request or waiting for room on their sidecar are excluded from later retention
scans. A slow sidecar does not consume another sidecar's request slots. Expiry,
accepted-history recovery, and confirmed retention refusals remain eligible.
Waiting for a retention acknowledgement does not hold a lifecycle worker; a
later sweep acts on a refusal.
The Hub matches confirmation to the allocation's accepted generation and counts
unconfirmed copies conservatively. Admission and probe adoption share the same
sidecar lock, so simultaneous placements cannot reserve the same last slot.
Provisioner holds continue to own both active and retained copies until release.

New placements and probe adoption are blocked while the sidecar's inventory is
unknown, including during reconnect. They wait for a complete hello outside any
database transaction, then repeat the locked capacity check. The connection
deadline is shared across retries; probe adoption expiry follows probe cleanup.
Existing workflows and cleanup continue during the wait.
Reused placements release their reconciliation slot while waiting and resume
the accepted provisioner result on the same Hub without repeating `ensure`.
Inventory must arrive within the original connection deadline. While that Hub
still holds the accepted result, expiry fails the deployment and releases its
provider hold instead of starting another placement. A timely hello can still be
used by a delayed reconciliation claim. A Hub restart loses that in-memory result
and uses interrupted-provisioning recovery, which may replace the
placement.

When the kept pool is full, the sidecar durably records `retention: refused`
for the newly stopped copy and logs an error. Existing retained copies stay.
The Hub finishes recovering accepted history, records
`sidecar_retention_limit_exceeded` on the allocation, and releases the copy
without changing its workflow outcome. A cleanup failure can replace the
allocation reason, logging the prior reason before doing so. Successful cleanup
after a disconnect timeout clears that timeout; the prior allocation reason
remains in the logs. History still only on that sidecar can
be lost with the copy, as under ordinary release. The sidecar's refusal survives
retry and restart even if a kept slot becomes available later.

An uncertain marker write keeps its reservations; failed deletion keeps the
copy counted until removal is durable. Unconfirmed retention writes do not free
active capacity. Recovery of history already accepted by the Hub is retried
under the release policy; retention does not import commits a copy makes after
its history closed.

Retain confirms the durable copy after the run is terminal. When the Hub took
the anchor run's end from the copy's own history, that history drains for up to
60 seconds: the Hub keeps taking the copy's packs, such as the receipt of the
mail the run handled and the fold of the run's events. The terminal retain or
stop closes the drain early. It waits for earlier receives to settle, then
compares the tips the copy reports with the Hub's, and closes once they match.
A copy whose release is already due is stopped rather than retained, so it
still reports its tips. Once the drain closes or its 60 seconds pass, the Hub
treats the history it accepted as final, fails the deployment's remaining
dispatches, and may release the copy; a release after a drain that nothing
closed is logged. When the Hub decided the end itself, the history closed with
the end, and later sidecar commits remain local. Stopping a terminal copy that
reconnects after retention expires closes its history the same way. A live
workflow stop still waits for the worker's reported history before recording
the terminal outcome.

Kept copies with confirmed finality are skipped until release or accepted-history
recovery is due. Failed retain requests back off from five seconds to five
minutes, without extending the release deadline. Disconnected copies wait for
reconnect; their release and disconnect policies still apply.
Deployment-record durability requires the [sidecar storage guarantees](../apps/sidecar/README.md).

A sidecar reads its adapter manifest only when it starts. A provisioner that
answers `ensure` with a sidecar it already runs must return one that booted
with the `adapterManifest` the request carries. This rule also applies when the
provisioner retries an `ensure` for the same generation. The Hub records a
digest of the manifest with each probe and allocation generation and with each
sidecar identity it mints, and replaces a sidecar's digest with the one its
hello reports. It accepts a reused sidecar only when the sidecar's digest
matches the request's. Thus the Hub refuses reuse across a manifest change. A
deployment that adopts its probe's sidecar goes through the same check. A
sidecar recorded before the Hub kept these digests matches only once its hello
reports one. A manifest change applies to new placements only: work that runs
stays on its sidecar. A probe needs no connection to be placed, so one placed
on a disconnected sidecar is checked against the last digest the Hub recorded
for it.

Work placed on a sidecar a provisioner already runs gets the same 2 minutes to
connect as a new sidecar, even while that sidecar is restarting: after that a
probe fails, and a deployment is failed and has to be started again, which
costs little since it has not run yet.

### Provisioning retries

Provisioning and parked restoration allow at most 10 attempts for retryable
failures, counted across every provisioner the chooser selects. Once a first
placement is accepted, missing the connection deadline
fails it with `sidecar_connect_failed` instead of starting another attempt.
Until a deployment first initializes, a rejected `ensure` is not destroyed
before the next attempt, because it started nothing. That attempt follows its
backoff on a provisioner that already failed for the deployment and starts at
once on one that has not. Any other failed `ensure`, and every failed `ensure`
of a deployment that has initialized, is destroyed first.
Binding an identity spends an attempt before `ensure`, even if interrupted.
Cleanup and Hub restarts preserve the count. Only replacing a parked worker
that completed initialization resets the count and backoff; replacements that
never connect keep spending the same budget.

Retryable provisioning failures back off for 1, 2, 4, 8, 16, then 30 seconds,
independently of cleanup attempts. Old-sidecar reconnects preserve this delay.
Exhaustion fails the workflow with `sidecar_provisioning_retry_exhausted` unless
cancellation is pending and no deployment remains. Outstanding capacity is released
through the cleanup policy below. The failure includes the last cause
and is recorded before replacement cleanup. That cleanup continues under the
same generation, preserving its confirmations, attempt count and disconnect
deadline. No eleventh attempt is started.

### Release and replacement cleanup

Release requires both the provisioner's hold to be released and deployment
cleanup to be confirmed. A successful `destroy` must report `cleanup: confirmed`
when the worker and local state cannot return, or `cleanup: required` when the
sidecar must acknowledge removal. Repeated calls must preserve that answer
until removal is confirmed. A never-accepted ensure needs no sidecar
acknowledgement because it could not have received a deployment frame.

A provider must not permanently stop the only cleanup endpoint, preserve its
restorable deployment state, and return `cleanup: required`. A stopped process
alone does not prove that its deployment state cannot return. Similarly, an
allocation missing from an in-memory map after a provider restart is unknown,
unless the provider has independent proof that its worker and state are gone.

The reconciler owns acknowledged undeploys and requests connected-sidecar
cleanup independently of provider availability. Provider destruction can still
confirm removal when sidecar cleanup fails. Fencing preserves cleanup access
without workflow routes, and a lost acknowledgement can be retried after the
record is gone.

The allocation's `deployment_cleanup_confirmed` flag records removal for the
current cleanup generation. The Hub persists it after an undeploy acknowledgement
or confirmed provider destruction, under the current generation and lease. Later
attempts, including after a Hub restart, skip sidecar cleanup once this proof is
recorded; the provider's hold must still be released. Starting a new release or
replacement, or binding replacement capacity, resets the flag, except that
releasing a replacement preserves its existing copy-removal confirmation. A
replacement may still need to remove the old copy of a parked deployment even
though its ensure acceptance has already been cleared. Removal
defaults to unconfirmed; a failed write never counts as confirmation, while a
lost commit response can be recovered by reading the row on the next attempt.

Binding replacement capacity advances the generation again after cleanup, so a
delayed hello carrying the old cleanup binding cannot displace the replacement.

The independent `provider_hold_released` flag records any successful `destroy`
result under the current generation and lease, even when cleanup is still required.
It survives retries and Hub restarts and resets with a new release, replacement,
or capacity binding; releasing a replacement preserves it. Once recorded, provider
failures cannot spend the cleanup budget or prevent release after the sidecar
confirms removal. While removal is unconfirmed, the Hub can still ask the provider
for destruction confirmation. A release falls back to sidecar cleanup or the
disconnect wait if its provider is unavailable. Replacement also needs a provider
for its next placement and follows the provider-availability grace below.

Release and replacement use the same cleanup limits. A new release or replacement
starts a fresh attempt budget; retries, reconnects and giving up an exhausted
replacement preserve the remaining budget.
When the provider has released its hold but cleanup still needs a disconnected
sidecar, the allocation stays `releasing` or `replacing` without spending cleanup attempts.
It waits until reconnect or a durable deadline based on `maxDisconnected`.
An initialized deployment's disconnect deadline survives release;
otherwise the first observed cleanup wait starts the window, including cleanup
of a parked deployment's old copy during replacement. Repeated checks and
Hub restarts do not extend it. Releasing during replacement preserves the same
cleanup deadline. A current reconnect clears the disconnect deadline with its
reconciliation wake, so a later disconnection gets a new
window even if the readiness or cleanup pass has not run yet. The initial
deployment's first-connect deadline stays until initialization completes.

Expiry records `sidecar_cleanup_disconnect_timeout`, logs an error, and keeps
the reservation and cleanup binding. If replacement cleanup times out or exhausts
its retry budget, the still-live workflow fails and no replacement is provisioned.
A reconnect before failure preserves `replacing` and allows replacement after
confirmed cleanup. A returned cleanup connection moves only
this failure back to `releasing`, preserving its attempt count. The workflow's
terminal outcome stays unchanged and it regains no routes; the reconciler owns
the acknowledged undeploy.
The repair sweep retries a missed reconnect write for a parked release or replacement
or a disconnect-timeout failure while the cleanup connection is present. A parked
cleanup wait is woken only while its deadline schedule and attempt count are unchanged
and no active reconciliation lease owns it. Repeated notifications cannot reset the attempt budget
or reopen exhaustion or permanent provider rejection. Failed provider calls while
the hold remains unreleased and attempted undeploys spend the retry budget,
including a request whose connection disappears before its acknowledgement. Provider confirmation
of removal completes cleanup even while the sidecar is disconnected.
Binding synchronization and identity lookup failures retry without spending
cleanup attempts, with a five-minute grace per Hub process. Sending the request
or confirming removal clears this grace; disconnects and reconnects do not.
Expiry records `sidecar_cleanup_preparation_timeout`
and requires operator recovery. Hub restart resets the grace. Failed provider
calls for an unreleased hold still count if sidecar preparation also fails.

If a provisioner needed for provisioning, replacement, or releasing an outstanding
hold is missing from the Hub's plugin registry, or its version or binding differs
from the recorded provider, the Hub gives the configuration five minutes to recover.
Provider availability is checked only for provider operations. Readiness and
initialization of an allocated worker do not require a provisioner, so a missing
provider cannot fail an otherwise healthy deployment after Hub restart.
The Hub keeps this deadline in memory per allocation and checks every 30 seconds.
Repeated checks and reconnects do not extend it or spend provisioning or cleanup
attempts. Finding the matching provider clears the deadline and resumes work.
A Hub restart starts a fresh five-minute window when it next observes the missing
provider; this grace period has no durable database state.
It is a best-effort limit per Hub process, not a cluster-wide deadline. If multiple
Hubs claim the same allocation, each observes its own grace window.

If the provider is still unavailable at expiry, the Hub records
`provisioner_unavailable` and fails the live workflow unless cancellation is pending
and no deployment remains. Unfinished cleanup becomes `destroy_failed`, preserving
its cleanup binding and removal proof; when no infrastructure obligation remains,
the allocation becomes `failed`.
Restoring the provider does not automatically reopen either failure.
Connected-sidecar cleanup still runs before checking the provider. A release whose
hold was already released does not need the provider and can finish sidecar cleanup
under the attempt and disconnect limits. Actual failed undeploys still
spend cleanup attempts during the provider grace period and may exhaust that
budget before the configuration deadline.

Provider and sidecar failures share `maxCleanupAttempts` (10 by default).
Exhaustion records `destroy_failed` with `sidecar_cleanup_retry_exhausted` and
stops polling. Exhaustion and permanent provider rejections both keep a cleanup
binding and generation fence for inventory reconciliation, including retained-copy
proofs. Neither reconnect nor Hub restart reopens them, and their reported copies
are not removed through the hello orphan-cleanup path. A copy whose removal or
retained storage is confirmed does not occupy an active slot; the failed provider
obligation remains recorded independently. Unconfirmed copies keep their active
reservation. Unregistering or revoking a
[registered sidecar](#registered-sidecars) resumes exhaustion, as it does a
disconnect or preparation timeout. Otherwise both failures require operator
recovery; there is no in-product action to retry cleanup. After confirming
outside the Hub that the copy and its
provider hold are gone, a principal with the run's `recover` action releases the
reservation through `POST /api/tenants/:tenantId/workflows/runs/:runId/capacity/recover`.
The Hub does not verify that claim and records who made it. Reconnects resume
disconnected waits immediately but preserve backoff after counted failures.
If neither undeploy nor provider destruction stopped the copy, it may remain
running without Hub routes until cleanup resumes after a disconnect timeout
or an operator stops it after another cleanup failure.

These bounds intentionally give up automatic convergence with later infrastructure
changes. If A times out before B releases the last hold on their shared sidecar,
A's unconfirmed copy keeps the sidecar in use, so B's `destroy` leaves it
running until it reconnects, is reported stopped, or an operator recovers A. A
provisioner that stops the sidecar without `retireIfIdle` leaves A failed: the
Hub no longer polls A's provider, and the destroyed sidecar cannot reconnect.
External removal after a timeout has the same limitation. A successful removal
whose final acknowledgement is lost can also exhaust retries and leave a failed
record after the copy is gone.
Such records require operator recovery. A disconnect deadline limits Hub waiting;
it neither proves removal nor stops an unreachable worker.

Cleanup retries log warnings without replacing the allocation's release reason.
Exhaustion and permanent rejection log errors and record the cleanup outcome on
the allocation. When release cleanup fails a live deployment, its original workflow or
allocation reason takes precedence for the workflow failure. Replacement cleanup
failure records the cleanup reason on the still-live workflow. Dispatch abandonment
caused by that failure records the cleanup error separately.
Successful release after a reconnect clears the disconnect-timeout marker.
Detailed cleanup history is kept in logs.

## Sidecar custodians

Every sidecar identity has a custodian: whoever controls the machine it runs
on, and so can read the work the Hub sends it, including the plaintext secrets
of every credential that work uses and the run's own Hub token, which lets
them act with every grant the run holds. A sidecar the Hub minted for a
provisioner's `ensure` belongs to the operator. A sidecar that a tenant or a
principal [registers](#registered-sidecars) belongs to that tenant or
principal. The custodian is fixed for the identity's life, because nothing the
Hub already sent can be taken back. Deleting a principal deletes their
sidecars instead, and the Hub closes their connections. The delete is refused
while a probe runs on one of them.

The Hub places on a sidecar only work its custodian may run:

| Custodian | Work it may run                           |
| --------- | ----------------------------------------- |
| Operator  | Any                                       |
| Tenant    | That tenant's deployments and probes      |
| Principal | Deployments and probes for that principal |

A deployment is for the principal who deployed it, except one that asks for
[registered sidecars](#registered-sidecars), which is for the person it acts
for. A deployment whose grant requirements delegate its creator's authority
(`source: "creator"`) runs on a sidecar of a tenant or a principal only when
it is for the creator, and only on the creator's own sidecar, so no one gains
the creator's authority by running the work. The Hub reads the requirements
from the deployment's frozen grant snapshot, which also covers requirements a
probe on a sidecar of a tenant or a principal reported falsely. Requirements
sourced from the invoker delegate the deployer's own authority. Grants added
to a run directly reach the machine with the run's token, like any other.

Whoever runs a tenant's sidecar can also change the history of the work on it
and deploy code of their own with its runs' Hub tokens. Once a deployment has
been placed on a tenant's sidecar, neither it nor anything its runs deploy
after that, probes included, may be placed on a principal's sidecar, so none
of it reaches anyone's own machine. Work that went to a tenant's sidecar
because the person's own was offline therefore never moves back to it.

The reuse check enforces this, so a provisioner that names another custodian's
sidecar is refused with `sidecar_reuse_rejected`.

A probe that ran on a sidecar of a tenant or a principal is used for that
deployment but is not published to the probe cache, because its custodian
controls what the sidecar reported. A deployment onto
[registered sidecars](#registered-sidecars) still uses a result the cache
holds, but on a miss it probes without claiming the cache, so it holds up no
other deployment.

### Reviewing a probe before deploying

A deployment gets the grants and grant requirements its probe reports, runs
each tool with the effect the probe gives it, receives the secret of each
credential the probe binds, and receives a Hub token, which acts with the run's
grants, for each tool and action the probe says declares `interchange.hub`.
Requirements sourced from the invoker are filled from the grants of the person
it is for, and a binding may name any credential the tenant owns or inherits.
Whoever holds the sidecar that probes it can make it report any of them.

To review them first, probe with `POST /api/tenants/:tenantId/workflows/probes`.
It places the probe as a deployment with the same body would be placed, saves
the workflow definition, and deploys nothing. The response lists the access the
probe reported, who holds the sidecar that answered, and a
`definitionVersionId`. It does not show what else the probe reported, such as
the workflow's triggers, its `inboundMailPolicy` and its `sidecarPlacement`. The
version covers those too, so a deployment that names it cannot get others. The
Hub does not store who answered;
`GET /api/tenants/:tenantId/workflows/probes/:definitionVersionId` returns the
rest again. To check a version someone else probed on a Hub with an operator
provisioner, probe the workflow yourself without a registered hint: the same
report returns the same `definitionVersionId`, and `answeredBy` then says that
the operator's sidecar gave it.

A definition is keyed by its asset and the hash of what the workflow declares,
which includes its credential bindings and the tools and actions that get a Hub
token. Each different set of grants a probe reports for it is a version. A
version never changes: a probe that reports the same grants gets the same
version, and one that reports others gets a new version. The definition's status
is `probed` until its first deployment, and each deployment makes the version
its own probe reported the current one.

A deploy that names a `definitionVersionId` fails with
`definition_version_mismatch` unless its own probe reports exactly that
version, wherever that probe runs. It fails the same way when only the order of
the steps differs, since when steps disagree on a tool's effect the first one
can decide it. After such a failure, probe again and review the new version. A
workflow that declares something different each time it loads can never match. A
deployment that names no version trusts whichever sidecar probes it.

A version fixes what the workflow may do, not its code: an action handler whose
code changed but which declares the same things still matches. To deploy the
code you probed, name the same `commitSha` in both requests. A `tarball` package
has no such pin, because each request reads the latest commit of its asset.

## Registered sidecars

A tenant or a principal can run a sidecar on a machine of their own and
register it with `POST /api/tenants/:tenantId/sidecars`. `custodian:
"principal"` registers one of the caller's own and needs a user principal with
the `sidecar:*` `create` grant; `custodian: "tenant"` registers one of the
tenant's and needs `sidecar:*` `manage`. A workflow run can register neither,
because a grant scoped to its consumer would not hold when the Hub checks the
grant again later. The request may carry up to 16 labels. The Hub mints the
identity and returns the sidecar id, its token, the Hub's sidecar WebSocket URL
and the adapter manifest. The token is shown only once. The machine starts a
sidecar with them, which connects and stays idle until work is placed on it.
The [sidecar](../apps/sidecar/README.md) reads them from its environment:
`HUB_WS_URL` is `hubWebSocketUrl`, `SIDECAR_ID` and `SIDECAR_TOKEN` are the id
and token, and `SIDECAR_ADAPTER_MANIFEST` is the adapter manifest as JSON, left
unset when the response has none. The Hub does not supply the other two it
needs: `SIDECAR_DATA_DIR`, a durable directory, and
`SIDECAR_CREDENTIAL_ENCRYPTION_KEY`, a 32-byte hex key that seals credential
material at rest.

The Hub always registers a built-in provisioner, `registered`, that places work
on these sidecars. It is a candidate only for work whose placement hint asks
for a registered sidecar, and then the only one, chosen as the default chooser
would without asking the operator's chooser:

| Hint                 | Places the work on                                 |
| -------------------- | -------------------------------------------------- |
| `registered`         | Any registered sidecar whose custodian may run it  |
| `registered:<label>` | Such a sidecar that was registered with that label |

The id `registered` is reserved: the Hub refuses to start when an operator
provisioner uses it too.

A deployment that asks for registered sidecars acts for one person, recorded
with it: the user who deployed it, or, when a run deployed it, the person that
run's own deployment acts for. The Hub places it, and probes it, as that
person's work. Deploy refuses a registered hint with
`registered_sidecar_not_allowed` when:

- a run deploys it whose own deployment did not ask for registered sidecars,
  so a run on the operator's capacity never sends work to someone's machine;
- a principal that is neither a user nor a run deploys it;
- the person it would act for is not active;
- once the probe has frozen the grant requirements, no registered sidecar may
  hold the authority the deployment delegates.

Choosing registered sidecars for a workflow therefore lets every deployment it
makes use them too, or only the tenant's once a tenant's sidecar [had
it](#sidecar-custodians). Whoever runs its machine can also deploy with its Hub
token without asking for registered sidecars. Such a deployment still acts for
that person, and so does anything it deploys in turn, but it is placed as the
work of the run that deployed it. Deploy also refuses a `registered:` hint
whose label no sidecar can carry.

Its `ensure` picks among those sidecars the ones connected to this Hub, booted
with the current adapter manifest, and with a free active slot: the person's
own first, unless a tenant's sidecar had the work, then the one with the most
free slots. It rejects with `registered_sidecar_not_allowed` once that person
is no longer active. When no sidecar qualifies it rejects with
`no_registered_sidecar`, which is retryable, so a deployment retries through
its provisioning backoff while one connects; a probe fails at once. The
rejection says when only a tenant's sidecar may run the work. It declares no
capabilities, because the Hub cannot check what a machine it does not run
guarantees, so it matches no work or tenant policy that requires or blocks one.
The [probe rules](#probe-policy) do not apply to it. Its `destroy` answers
`cleanup: required` and leaves the sidecar running, except for an unregistered
or revoked sidecar, whose machine may be gone for good: there it answers
`cleanup: confirmed`. A revoked sidecar counts as one until the Hub gives it
its reconnect window back.

A Hub reaches only the sidecars connected to it. With several Hubs, a
registered sidecar therefore takes only work its own Hub places, and placement
on another Hub rejects as if no sidecar were connected.

A registered sidecar takes work only while it runs the Hub's current adapter
manifest, which the registration response carries and
`GET .../sidecars/adapter-manifest` returns. After the operator changes the
manifest, it takes no new work until it restarts with the new one. The sidecar
list shows such a sidecar with `adapterManifestCurrent: false`, and a
`no_registered_sidecar` rejection says how many connected sidecars that may run
the work load another manifest.

With `sidecar:*` `create` a caller lists their own registered sidecars with
`GET`, and with `sidecar:*` `manage` every registered sidecar in the tenant,
personal ones included, so one whose custodian left can still be removed.
`DELETE .../sidecars/:sidecarId` retires one the caller may list and revokes
it, as described below. Its work gets no reconnect window, as when a provisioner
reports a sidecar stopped with `endReconnectWindow`, and the Hub releases that
work without waiting for the machine to clean up, including work whose cleanup
was waiting for the machine or had stopped: it timed out waiting, ran out of
retries or timed out preparing. A connected sidecar is told to undeploy it.
Once the work is released, the Hub refuses the sidecar's token. Whatever is
still on the machine, such as a copy of a run on a machine that was only
offline, is left to its custodian, who should stop it. A caller with neither
grant gets 403 from both routes, so a principal who lost `create` cannot remove
their own sidecar. The sidecar is revoked by then, and takes work again without
a new registration once they regain the grant.

### Registering is a trusted action

A registered sidecar runs on a machine the Hub does not control. It receives
the plaintext secret of every credential its work uses, tenant credentials
and credentials inherited from parent tenants included, and the run's Hub
token, and whoever controls the machine can use them along with everything
else the work handles. When it probes the work, it also picks which credentials
the work binds and which of its tools and actions get a Hub token, so unless
the deployment names a
[reviewed definition version](#reviewing-a-probe-before-deploying), it can
obtain any credential the tenant owns or inherits, and a Hub token for the run. They can
also run code other than the approved definition, since the checks that pin it
run on the sidecar. The Hub cannot prevent this without making every
credentialed call itself. Holding `sidecar:*` `create` therefore amounts to
using the secrets and the run authority of one's own deployments placed on
one's sidecars, and holding `sidecar:*` `manage` to using those of every
deployment placed on the tenant's sidecars. A deployment may bind any
credential the tenant owns or inherits, so a holder of either grant who may
also deploy can read every one of those secrets. Grant them only to principals
trusted with those. The default owner and admin roles hold both through their
`*` grants, so every owner and admin may register sidecars by default.

The [custodian rule](#sidecar-custodians) bounds what registering exposes. A
principal's sidecar runs only deployments for that principal, so registering
one never exposes another principal's work. A tenant's sidecar runs every
deployment of that tenant that asks for registered sidecars and delegates no
creator's authority, whoever it is for, so the tenant's registrar can read
that work too.

So can anyone who may deploy there. The stock sidecar does not isolate the
deployments it hosts from each other or from itself, so the code of any
deployment on a tenant's sidecar can read the run state, credentials and Hub
tokens of every other one, and the sidecar's own token, which connects as that
sidecar. Placing a deployment on it needs only the grant to deploy and a
registered hint, or a run already on registered sidecars. Register a tenant's
sidecar only if everyone who may deploy in the tenant is trusted with all the
work it will host. Where they are not, each person can register their own.

Labels are not scoped by custodian: `registered:<label>` matches a tenant's
sidecar as well as the person's own. The person's own sidecar is picked first,
but no hint keeps work to it, so when it is offline or full the work goes to a
tenant's sidecar with the same label.

The Hub holds a deployment that acts for a person to what that person may do,
wherever it runs. A run's own `mail.send:*:*` grant does not apply alone: the
run sends only where that person may send too, and nowhere once they are no
longer active. When a run deployed it, each of its invoker requirements needs
that person's authority as well as the deploying run's. The mail of a
deployment on registered sidecars also carries no `asset` coordinate, so other
deployments of the same asset do not admit it by `mail.accept:asset:<id>`.

The Hub records who registered each sidecar. The sidecar takes work only while
that principal exists, is active and still holds the grant registering it
needed, and until it is unregistered. Otherwise it is revoked: the `registered`
provisioner skips it, the Hub places no work on it, and the Hub ends its work as
it does when the sidecar is unregistered. The work gets no reconnect window, so
its runs fail, or move to other capacity when they are paused or parked, and the
Hub releases it without waiting for the machine to clean up. A connected sidecar
is told to undeploy it once the Hub has handled what the sidecar already sent.
If that takes more than 5 seconds, the Hub closes the connection instead and
drops what it has not handled, such as run history. Either way the Hub tokens
the sidecar was sent stop working. Once the registrar may run work on the
sidecar again, it takes work again, with a reconnect window. Once no cleanup is
left, the Hub treats the sidecar's handshakes as it does a retired sidecar's.

The Hub checks this before it deploys to a registered sidecar or sends it a
credential secret or a run's Hub token, so a revoked sidecar receives none of
them, rotated credentials included. Once a sidecar is unregistered, every Hub
also refuses to send its work mail. Losing a grant has no event of its own, so
every 30 seconds each Hub also checks the registered sidecars connected to it
and every registered sidecar that hosts work: work on a revoked sidecar ends
within 5 seconds of that check, and a Hub still routing to an unregistered one
stops. Until then a revoked sidecar can still receive mail, and either can
receive its runs' grants, which carry no secret. A run that starts on a revoked
sidecar starts without its Hub token. Secrets the sidecar received before it
was revoked cannot be taken back, so rotate them.

## Tenant policy

Tenant configuration uses the same rules:

```ts
const config: TenantConfig = {
  sidecarPlacement: {
    capabilities: [
      { capability: "network:outbound", effect: "block" },
      { capability: "runtime:posix", effect: "block" },
    ],
  },
};
```

Every policy in the tenant ancestry is enforced independently. Workflows and
child tenants may add constraints but cannot override an ancestor's policy.

## Probe policy

A Hub composition may add provider-neutral requirements for the temporary
capacity that evaluates workflow source code:

```ts
await createHubServer({
  sidecarProvisioners,
  probeSidecarProvisioners,
  probeSidecarCapabilityRules: [
    { capability: "isolation:workload", effect: "require" },
    { capability: "network:outbound", effect: "block" },
  ],
});
```

Probe rules are enforced independently from tenant policy and apply only to
probe provisioner selection. They do not become workflow requirements. They
keep unapproved code off the operator's capacity, so they do not apply to a
probe on [registered sidecars](#registered-sidecars), which run on their
custodian's machines. After the probe, the deployment chooser selects the
deployment provisioner. If that provisioner is not the probe's provisioner
with the same API version and binding fingerprint, the Hub releases the probe
capacity and creates the deployment through the selected provisioner.

Probe and deployment provisioners are configured as separate lists. The same
provisioner may appear in both lists, which permits the Hub to adopt matching
probe capacity for the deployment.

Capabilities describe guarantees, not vendors. A sandbox-backed provisioner
can declare `isolation:workload` and a more specific mechanism such as
`isolation:microvm`; policies should not name the provisioner implementation.

## Selection

The Hub resolves inherited tenant policy before selecting probe capacity. After
probing and freezing the workflow, it:

1. Reads the folded workflow requirements.
2. Combines those requirements with the already-resolved tenant policy.
3. Evaluates every configured deployment provisioner against its declared guarantees.
4. Fails when no provisioner matches.
5. Passes the non-empty matching set to the configured chooser.
6. Stores the selected provisioner binding for reconciliation and cleanup.

The default chooser selects the first match in registration order. A Hub
composition may provide an asynchronous chooser for probe capacity, deployment
capacity, or both to implement another policy such as round-robin selection or
priority with overflow. The chooser receives the matching provisioners and a
context:

| Field           | Meaning                                                                   |
| --------------- | ------------------------------------------------------------------------- |
| `purpose`       | `probe`, `deployment`, or `resume` for a paused deployment a wake places  |
| `tenantId`      | The deploying tenant                                                      |
| `anchorRunId`   | The deployment's anchor run, also for its probe. Absent for a probe alone |
| `principalId`   | The principal who deployed the workflow                                   |
| `placementHint` | The deployer's placement hint, when the deploy request carried one        |
| `signal`        | Aborts when the Hub stops waiting for the choice                          |
| `attempts`      | The ensures that failed for this probe, deployment or wake, oldest first  |

`ensure` receives the same `principalId`, or for a deployment on registered
sidecars the person it acts for, and the same `placementHint`. Both are frozen
at deploy, so every later placement of the deployment, including a
replacement or a wake, passes the same ones. The Hub reads the hint only to
send work to [registered sidecars](#registered-sidecars); a hint that asks for
one never reaches the chooser. The hint is user input, so a provisioner must
not treat it as permission to place work anywhere; a provisioner may use the
principal and the hint to keep sidecars per principal, or ignore them.

### Choosing for a wake

A paused deployment keeps its copy, and a wake runs it again there without
asking the chooser, unless its pause released its capacity or the copy was
lost. The Hub then removes the copy and releases its provider hold, leaving the
allocation `unlinked` (see
[workflow lifecycle](workflow-lifecycle-policy.md)). A wake places it again
through the chooser with `purpose: "resume"`, whichever provisioner held its
last copy, as a first deployment is placed: the chooser starts with no
attempts, is asked again after each failed `ensure` of this wake, and may
return the same provisioner or another. Each wake gets the full budget of
ensures. Returning `null`, a chooser error, a policy that no provisioner
matches, or a spent budget leaves the deployment paused and unlinked instead
of failing it.

### Choosing again after a failed ensure

When an `ensure` fails, the Hub records the failure and asks the chooser again.
Returning a provisioner that already failed retries it, returning another one
moves the work there, and returning `null` fails the probe or deployment with
the last failure's code and message. A `null` from the first choice, before
any `ensure` failed, fails the probe or deployment with
`provisioner_declined`. The Hub matches requirements again before
each choice, using the tenant policy as it is at that moment and the workflow
requirements frozen at deploy, so the chooser only ever sees provisioners that
match. If none match, the deployment fails with `provisioner_no_match`.

Each attempt carries `provisionerId`, `code`, `message`, and `retryable`. The
code is the provisioner's own rejection code, or one of the Hub's:

| Code                     | The Hub records it when                           |
| ------------------------ | ------------------------------------------------- |
| `ensure_failed`          | `ensure` threw or timed out                       |
| `ensure_outcome_unknown` | The Hub restarted before it recorded the outcome  |
| `sidecar_reuse_rejected` | The Hub refused the sidecar the provisioner named |

The Hub does not interpret a provisioner's code. A provisioner that is full
should reject with `capacity_exhausted`, so a chooser can tell a full
provisioner from a broken one.

A deployment moves to another provisioner only once nothing can remain on the
one that failed. A rejected `ensure` started nothing, so the Hub asks the chooser at
once and calls no `destroy`. It records the rejection first, so this also holds
when the Hub stops before it has acted on the answer. After any other failure the Hub first destroys on
the provisioner that failed and asks the chooser when that cleanup is
confirmed; while it is not, the deployment stays with that provisioner under
the [cleanup policy](#release-and-replacement-cleanup).

```ts
const priorityWithOverflow: SidecarProvisionerChooser = (
  candidates,
  { attempts },
) => {
  const full = new Set(
    attempts
      .filter((attempt) => attempt.code === "capacity_exhausted")
      .map((attempt) => attempt.provisionerId),
  );
  return candidates.find((provisioner) => !full.has(provisioner.id)) ?? null;
};
```

The default chooser never moves work after a failure. A probe fails, and a
deployment retries the provisioner that failed when the failure was retryable
and fails otherwise. If a policy change removed that provisioner from the
matches, the deployment fails with the last failure's code.

Limits:

- A probe, a deployment and each wake of a paused deployment get at most 10
  ensures. After the tenth the Hub no longer asks the chooser.
- A probe is retried inside the deploy request, without backoff. Each attempt is
  its own probe; the periodic probe cleanup destroys a failed one, so a
  provisioner slow to destroy does not delay the next attempt.
- A deployment is moved only until it first finishes initializing, and again
  while a wake places it (see [Choosing for a wake](#choosing-for-a-wake)).
  Once its copy has initialized it keeps its provisioner: a retryable failure
  retries it and a non-retryable one fails the deployment.
- A deployment's failed attempts are stored, so the chooser sees them after a
  Hub restart. State a chooser keeps itself, such as a round-robin counter,
  belongs to one Hub process. The Hub asks again for a choice it could not act
  on, for example after losing the allocation's lease.
- The first choice for a deployment does not include its probe's failed
  attempts.
- A deployment chooser that throws, exceeds the operation timeout, or returns a
  provisioner outside the matching set fails the deployment with
  `sidecar_provisioner_choice_failed`, except for a wake, which leaves the
  deployment paused (see [Choosing for a wake](#choosing-for-a-wake)). The same
  chooser failure during the deploy request fails the request with
  `sidecar_unavailable` instead.
- An accepted `ensure` whose sidecar never connects, unavailable sidecar
  inventory, and a probe sidecar with no room for its deployment still fail
  without asking the chooser.
- A deployment needs the provisioner it is bound to until its next sidecar is
  bound. If that provisioner is removed from the Hub or its binding changes
  before then, the chooser is not asked, even when cleanup on it is confirmed
  and another provisioner matches. The deployment waits out the five-minute
  provider-availability grace under
  [Release and replacement cleanup](#release-and-replacement-cleanup) and fails
  with `provisioner_unavailable`. A paused deployment's unlink and a wake no
  longer need it once the copy's provider hold is released: its sidecar
  confirms the removal, and the deployment is left unlinked or placed by the
  chooser.
