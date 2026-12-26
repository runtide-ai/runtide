# ADR 0067: Environment worker auto-launch through launcher profiles

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0014](0014-pre-1.0-release-policy.md), [ADR 0016](0016-tenancy-identity-and-isolation.md), [ADR 0060](0060-workspace-membership-and-workspace-lifecycle.md), [ADR 0064](0064-runtime-authorization-core.md), [ADR 0065](0065-isolation-profiles-and-authorization-audit.md), [ADR 0066](0066-resource-sharing-transfer-claim-and-execution-authorization.md), [`docs/architecture.md`](../architecture.md), [`docs/deployment-topology.md`](../deployment-topology.md), [`docs/compatibility.md`](../compatibility.md), [`docs/testing.md`](../testing.md)

## Context

Runtide environments are Workspace-owned resources with an official Environment Worker queue.
A Session carries an `environment_id`; tool work is queued for that environment and an external
`ma-worker` claims it with an environment-scoped `ma_env_...` key. The server is the control plane
and never executes sandbox tools itself (ADR 0001).

That model has an operational gap. Creating an Environment through the API does not create a
worker. The caller must mint an environment key, start a separate `ma-worker` process with the
matching `environment_id` and key, and wait for that worker to show up in environment presence. A
Session created in a fresh environment therefore sits in `waiting_worker` until an operator
performs those steps. The gap is especially visible when a client creates a default Environment in
a newly created Workspace immediately before creating a Session: an already-running worker bound
to another environment cannot claim the new work.

The pinned Claude Managed Agents Environment API does not provide a general launcher contract.
`POST /v1/environments` accepts `config.type = "self_hosted"` as a bare config; `config.type =
"cloud"` carries its own networking and package fields but Runtide does not implement cloud
environments. Environment creation is a pinned wire contract and must not acquire arbitrary
provider, image, command, or launcher fields. The compatibility surface is still evolving, so
Runtide should keep provider-specific details out of pinned Environment config.

Two tempting shortcuts are unsuitable:

- Having `ma-server` spawn `ma-worker` directly would put tool execution on the control-plane host,
  mix deployment-specific secrets and process lifetime into the server, and create an arbitrary
  process-execution surface.
- Letting one existing environment key claim work for any environment would remove the
  environment-scoped credential boundary and make cross-environment and cross-Workspace isolation
  depend on worker correctness alone.

The desired behavior is therefore: a caller creates an Environment and requests a worker; some
deployment-controlled launcher starts the appropriate worker; the server records the intent,
credential, status, and lifecycle without owning the provider implementation.

## Decision

### Separate control-plane intent from launcher realization

The server owns the durable **desired state** for an environment's worker. An external
`ma-worker-launcher` owns **how** a worker is realized. The server never invokes a sandbox provider
and never starts a worker process.

The division of responsibility is:

| Component | Owns |
|---|---|
| `ma-server` | Environment-scoped worker desired state, launcher profile name, revision, launch/worker status, lifecycle gating, and worker bootstrap credentials |
| `ma-worker-launcher` | Launcher profile configuration, provider selection (local process, container, Kubernetes, etc.), image, resources, work root, process/container lifecycle, and retry/cleanup |
| `ma-worker` | Existing environment-scoped polling/claim/heartbeat/stop and per-work sandbox behavior |

A launcher profile is an opaque deployment-configured name such as `default`, `docker-python`, or
`k8s-minimal`. The server stores only the profile name, not its implementation. Profile
definitions are controlled by the launcher's deployment configuration; users and Workspace
settings cannot define arbitrary commands, images, paths, or providers.

All launcher replicas in a deployment are assumed to be **homogeneous**: they load the same profile
configuration and provider capabilities. With multiple replicas, any replica may claim any pending
launch request; after claiming, it resolves the profile from its local homogeneous configuration.
If no replica configuration contains the requested profile, the claim reports the launch as failed
with `unknown_profile` rather than leaving the request unclaimed forever. Heterogeneous launcher
pools, per-profile launcher affinity/routing, and different profile sets across replicas are not
part of this decision; a deployment that needs different profiles runs the same superset
configuration on every replica.

### Pinned wire compatibility

No pinned `/v1/**` route changes shape. In particular:

- `POST /v1/environments` and `PATCH /v1/environments/{id}` keep the current official fields and
  the `config.type = "self_hosted"` bare configuration. `config.type` never accepts arbitrary
  worker type strings.
- Existing manual environment-key creation and manually started `ma-worker` processes remain
  supported. A workspace can continue to use external workers without a launcher.
- Auto-launch is opt-in through the Runtide extension surface under `/v1/runtide/**`. Official SDK
  clients and workers see no new request or response fields and no new required headers.
- Launcher transport is an internal service surface authenticated with a dedicated launcher
  credential, not a Workspace API key or a human session. A single launcher process is valid; the
  multi-replica claim/lease rules are an optional HA extension, not a deployment requirement.

The extension API exposes the minimal worker lifecycle. `PUT` and `POST .../worker-retry` require
the existing Environment write permission; `GET .../worker-status` requires Environment read
permission. All three return Workspace-isolated, audited responses. The dedicated internal
launcher API is authenticated only by the deployment launcher credential and rejects human and
Workspace credentials.

- `PUT /v1/runtide/environments/{environment_id}/worker-desired-state` sets
  `{ "desired_state": "running" | "stopped", "profile": "<opaque-profile-name>" }` and returns the
  desired state, profile, and monotonic revision. When `profile` is omitted, the deployment default
  profile is used. Repeating an equivalent request does not increment the revision and does not
  create a new launch request.
- `GET /v1/runtide/environments/{environment_id}/worker-status` returns desired state, profile,
  revision, per-launch lifecycle state, observed worker identity/count (including manual workers),
  self-reported worker type and sandbox provider, and last error.
- `POST /v1/runtide/environments/{environment_id}/worker-retry` is the explicit retry entry point
  for a failed launch. It creates a new launch request for the current `desired_state=running` and
  profile with a fresh `launch_request_id` and cleared backoff/failure state while leaving
  `revision` unchanged. If desired state is `stopped` it returns a conflict; if a launch is already
  `requested/provisioning/online`, it is idempotent and does not create a duplicate launch.
- Calling the extension is explicit. Callers that create an Environment directly through the pinned
  API do not get an implicit worker launch.
- The worker launcher consumes durable launch requests (derived from desired state) through a
  dedicated service-authenticated internal API. The server does not use a fire-and-forget HTTP call
  to the launcher; desired state and launch records survive server and launcher restarts. The
  internal launcher API exposes exactly the closed operation set needed for reconciliation:
  claim the next eligible launch request with a lease; report progress/error/stopped state for a
  claimed request; issue or rotate the worker credential for a claimed request
  (revoke-then-issue); and read a bounded launcher reconciliation snapshot containing desired
  state, archived state, launch metadata, and worker attribution needed by the orphan reaper. An
  active launch whose lease expires or is released may be re-claimed by any homogeneous replica;
  status/report/credential operations require the current lease and cannot be performed by a
  stale owner. The API does not expose Workspace resource content, arbitrary keys, or provider
  commands.
- A launch request is identified by `(workspace_id, environment_id, revision,
  launch_request_id)` and can be claimed with a lease. A single launcher instance is the default and
  is sufficient for the first deployment. Multiple launcher replicas are an optional HA mode; when
  present they are homogeneous (same profile config and provider capabilities), use the same
  lease/fencing protocol, and must converge on one active worker for an environment, with an
  expired lease reclaimable and a retry superseding the prior terminal failed request.

Exact request/response schemas, transaction recipes, and internal route tables belong in a linked
design document when implementation begins; this ADR fixes the ownership, compatibility, and
lifecycle rules.

### Durable state and lifecycle

The server persists per-environment desired state and launch observations, scoped by
`workspace_id` with the same RLS and archived-Workspace gates as other workspace-owned state:

- An environment has at most one desired worker in the initial model. `desired_state` is
  `running` or `stopped`; `profile` is an opaque string; `revision` increases when desired state
  or profile changes. Each concrete launch attempt carries a distinct `launch_request_id`;
  `worker-retry` creates a new `launch_request_id` at the same revision.
- Per-launch lifecycle state is one of:
  - `requested`: durable launch intent exists, not yet claimed by a launcher;
  - `provisioning`: claimed by a launcher under a lease, worker not yet observed;
  - `online`: a successful worker poll/presence request authenticated by that launch's
    environment credential was observed;
  - `failed`: launcher start/report failed or the crash retry threshold was reached;
  - `stopped`: desired state became stopped, the Environment/Workspace was archived, or the
    launch was superseded by a profile/revision change and cleanup completed.
  A new launch request (revision/profile change or `worker-retry`) supersedes the prior terminal
  request; only one launch is current for an Environment. If poll presence expires after `online`
  (but before the failure threshold), the launch returns to `provisioning` while retaining its
  attempt/backoff state; the launcher then reconciles/restarts the worker under the normal retry
  rules.
- Creating or updating desired state to `running` produces a durable launch intent. A launcher
  claims it and reports launch progress. For an auto-launched worker, `online` is established only
  by a successful `GET /v1/environments/{environment_id}/work/poll` request authenticated by the
  launch-bound environment credential, with the worker id supplied through the existing
  `anthropic-worker-id` poll header. The server resolves `launch_request_id` from the credential
  metadata; an optional `x-runtide-launch-request-id` Runtide extension header, when present, must
  match that metadata. A mismatching header value is ignored for attribution (the credential
  metadata remains authoritative) and logged, without failing the pinned `work.poll` request.
  Poll presence is recorded in
  `environment_work_workers` (or the launch-presence equivalent) and marks only the matching launch
  `online`. This works for an idle worker because workers continue to poll when no work is queued;
  per-work heartbeat (`.../work/{work_id}/heartbeat`) is a lease mechanism and never affects
  auto-launch state. A launcher status report alone, a manual-environment-key poll, or a
  session-token work heartbeat never marks an auto-launch online or clears its crash counter.
- If the launcher is unavailable, the environment remains `requested` or `failed` with a visible
  error; it does not silently pretend a worker exists.
- Worker death or lost poll presence is reconciled by the launcher for the current
  revision/launch request. A replacement launch revokes the superseded environment-scoped worker
  credential and issues a new credential in one server transition before the replacement worker
  starts, leaving no dual-valid overlap window. Existing work leases and generation fencing still
  govern in-flight work (ADR 0001).
- Changing the profile, or moving to `stopped`, supersedes the old launch. The launcher stops the
  old worker and cleans up its resources before treating the new revision as online; a stale
  worker cannot claim new work after revocation.
- Archiving or deleting an Environment or Workspace sets the effective desired state to stopped and
  denies new launch claims. Cleanup is idempotent and does not rely on the worker being reachable.
- **Bounded startup and churn.** The server and launcher enforce anti-amplification limits rather
  than trusting users to delete environments carefully:
  - one desired worker per Environment, with a deployment-configured per-Workspace cap on
    simultaneously active auto-launched workers. The cap counts distinct Environments in the
    Workspace whose current launch is `requested`, `provisioning`, or `online`; `failed` and
    `stopped` launches do not occupy a slot. A new desired-state `running` transition that needs a
    new active slot is rejected with a stable quota error at the cap. An equivalent `PUT` is a
    no-op and does not re-run cap admission. A `profile` change on a desired-running Environment
    whose current launch is `requested`/`provisioning`/`online` replaces the same slot and does not
    consume another; a `profile` change starting from `failed`/`stopped` requires an available
    active slot under the same rule as `worker-retry`. `worker-retry` on a `failed` launch requires
    an available active slot and does not create a second slot for the same Environment; an
    idempotent retry while already `requested`/`provisioning`/`online` does not allocate a slot;
  - a launcher-global cap on concurrent launches and active managed workers, enforced by the
    server at claim time across all homogeneous launcher replicas, plus a bounded launch queue;
    each replica may also enforce a local concurrency cap, but the server-side claim count is the
    shared global limit; excess work stays `requested`/queued without spawning provider resources;
  - Environment create/delete and desired-state changes are rate-limited per Workspace, and a
    superseding revision cancels the old launch and waits for cleanup/reaper progress. Rate
    limiting plus per-environment singleflight and revision isolation are the anti-churn controls;
    there is no separate post-create/delete cooldown window;
  - launcher reconciliation is singleflight per `(workspace_id, environment_id)` and never starts a
    second worker for the same revision; old processes/containers/Pods are stopped before a
    replacement is started where the provider supports it;
  - an orphan reaper removes launcher-owned workers whose environment is archived/deleted, whose
    launch record is terminal/stale, or whose labels have no matching desired state. The reaper is
    idempotent and bounded per tick. The durable desired state and launch records are authoritative
    over any in-flight provider action.
- **Crash-loop backoff.** Failed starts are retried with bounded exponential backoff plus jitter,
  keyed by `(workspace_id, environment_id, launch_request_id)`. The server's launch record is the
  source of truth for persisted attempt count, `next_attempt_at`, last error, and failure-threshold
  state: launchers report attempts/failures through the claimed request and receive the persisted
  state in claim responses, so a launcher restart or a reclaim by another replica cannot reset a
  hot crash loop. The **server** evaluates the deployment-configured failure threshold from its
  persisted attempt state and transitions the launch to `failed`; launchers report failures but do
  not own a second threshold configuration. After threshold the launch stops automatic restarts
  until desired state/profile changes or an explicit `worker-retry` creates a new launch request.
  The first successful launch-credential poll presence that marks the launch `online` resets the
  failure counter (no separate stability window is tracked in the initial model); a
  manual-environment-key poll never does. Exact backoff bounds and thresholds belong to the
  implementation design. Launch attempts and final failure are visible through `worker-status` and
  structured logs, never only in local launcher state.
- Launch/worker state transitions are observable through `worker-status`, structured operational
  logs, and existing work statistics. They do not introduce public Session or Environment response
  fields.

### Worker credentials and self-reported type

Auto-launched workers use the existing environment-scoped worker authentication model, with
distinct lifetimes for the launcher and the worker:

- **Launcher credential.** The launcher authenticates to its internal service API with a
  deployment-provisioned, rotatable, deployment-wide service credential scoped only to dedicated
  launcher operations (not a Workspace API key or human session, and not able to call ordinary
  Workspace resource APIs). Individual claim leases are bound to
  `(workspace_id, environment_id, launch_request_id)`; the launcher uses the lease only for that
  request's status/credential operations and cannot reuse it for another Workspace or Environment.
- **Worker credential.** The worker receives a long-lived, environment-scoped credential with no
  fixed short TTL, so a long-running Worker does not suddenly fail authentication. The credential
  is created for a launch (or obtained by rotating the previous credential through the launcher
  API), stored as a hash with metadata (workspace, environment, launch_request_id, worker
  attribution, created/revoked timestamps), and delivered in plaintext once through an environment
  variable or `0600` secret file. The server never persists the plaintext in the database, logs,
  audit details, or Workspace-facing API responses; the plaintext appears once in the internal
  launcher credential-issue response and only in the launcher/worker secret handoff.
- Rotation is revoke-then-issue in one server transition: a replacement launch or explicit
  rotation revokes the superseded credential and issues the new credential before the replacement
  worker starts, so there is no window where both credentials are valid. Stopping, superseding, or
  archiving a launch/Environment revokes the credential. If a deployment later chooses bounded-TTL
  worker tokens, it must provide a renewal/rotation protocol before enabling them; the initial
  model uses the long-lived revocable credential.
- A worker cannot use a credential from another Environment or Workspace. Manual environment keys
  keep their existing long-lived, revocable semantics.
- An auto-launched worker is attributed through its launch-bound environment credential on the
  existing `work.poll` request, with the existing `anthropic-worker-id` header; an optional
  `x-runtide-launch-request-id` header may be sent and must agree with credential metadata. It may
  also report optional `worker_type`, `sandbox_provider`, and `runtime_version` through Runtide
  extension headers. Manual workers keep using existing polls with no launch metadata. The server
  treats credential metadata (`launch_request_id`) as the launch-attribution key: only matching
  launch-credential poll presence advances auto-launch state/resets its backoff; manual-worker
  polls count toward general Environment worker availability but never advance or clear an
  auto-launch. The label fields are recorded and returned as-is in `worker-status`, not verified,
  not compared with the opaque launcher profile, and not used as a security attestation or
  `degraded` branch.

### Security and isolation invariants

- `ma-server` never makes provider calls and never spawns a local worker as a production behavior.
  Launcher profiles and providers run under separate deployment credentials.
- The launcher service credential is deployment-wide but limited to dedicated internal launcher
  operations. A claimed launch lease is bound to one `(workspace_id, environment_id,
  launch_request_id)` and cannot be used to report status or obtain a worker credential for a
  different Workspace or Environment; the launcher cannot call ordinary Workspace resource APIs,
  mint unrelated keys, or define arbitrary commands.
- The launch request carries no sandbox/command payload. Provider, image, resource limits, network,
  and work root come from launcher deployment configuration for the selected profile.
- Environment-scoped worker credentials and existing per-work sandbox handles keep the execution
  boundary: a worker still belongs to one Environment, and each claimed work attachment still owns
  its own sandbox lifecycle. Auto-launch does not make one environment key valid for another
  environment.
- A stopped, archived, or unowned environment cannot be relaunched through a stale request. Launch
  claims, credential issue/revocation, and launch-credential poll presence are fenced by
  environment state, credential state, and lease/generation.
- Cross-Workspace access by tenants returns `404 not_found_error` as on other Workspace-owned
  resources; a launcher lease is validated against its claimed Workspace/Environment on every
  internal operation, and administrative launcher operations use the dedicated service credential
  and audit.

### Worker status projection

The worker status projection represents worker provisioning as an Environment state rather than
letting a Session silently wait forever. This repository owns the extension API, launcher/worker
contract, and status projection fields.

- auto-launch state: `requested` until claimed, `provisioning` while claimed but not observed,
  `online` only from a successful `work.poll` presence authenticated by the matching launch-bound
  environment credential (and matching `launch_request_id`), `failed` with the launcher-reported
  error, and `stopped` when desired state stopped/archived or the launch was superseded and
  cleaned up;
- observed worker availability separately: total online workers, including manual workers, and
  any self-reported worker type/sandbox labels (observational only, never a health/mismatch
  branch). A manual worker can make the Environment usable for work without changing the
  auto-launch state or clearing its failure/backoff counter.

Worker status reports both auto-launch state and observed worker availability so callers can
distinguish a launch that is still provisioning from an Environment served by a manual worker. If
no worker is available, status reports no observed worker while the existing `waiting_worker`
queue semantics and worker protocol remain unchanged.

The initial API model does not expose a profile-discovery or list operation. Callers use the
deployment default profile unless they supply a non-default profile through the extension API; the
stored profile is returned read-only in `worker-status`. A launch request is claimable even if its
profile is absent from launcher configuration; the claiming launcher reports the launch `failed`
with `unknown_profile`, exposure through `worker-status`, and no fallback to another provider.

## Non-goals and deferred mechanisms
 
 - No server-side process spawning, sandbox provisioning, or provider API calls in `ma-server`.
- No requirement for a multi-replica launcher in the first deployment; one launcher is supported
  and multi-replica is optional HA.
- No short-TTL worker token without a renewal protocol; the initial worker credential is long-lived
  and revocable.
- No arbitrary provider/profile configuration in pinned `Environment.config` and no new
  `config.type` values.
- No Workspace-wide or multi-Environment worker credential, cross-Environment claim, worker pool
  fair scheduling, or M:N worker identity model. One worker remains bound to one Environment in
  this decision; reusable multi-environment workers require a separate identity/grant ADR.
- No per-Workspace launcher profile definitions or user-supplied provider commands. Profiles are
  deployment configuration controlled by the launcher operator.
- No profile discovery/list API in the initial model. The deployment default profile is used unless
  a profile name is supplied through the extension API; profile-name input is API/operator-only. A
  launcher capability/profile discovery mechanism is deferred.
- No heterogeneous multi-launcher scheduling or profile-affinity routing. Every launcher replica
  is assumed to share the same profile configuration and may claim any profile; per-profile
  launcher pools or different profile sets across replicas are deferred.
- No per-launcher identity in profile selection: launch requests do not target a specific launcher
  replica or launcher group.
- No worker-type attestation or sandbox-provider verification. Reported labels are observational.
- No automatic multi-replica desired count, autoscaling, or HA placement policy in the initial
  model; one desired worker per Environment is the initial closed loop.
- No cloud Environment implementation; `config.type = "cloud"` remains unsupported.

## Consequences

A caller can create an Environment and request a worker through the extension, and observe
provisioning until the launcher's worker is online. Operators can change provider/image/resource
configuration in launcher profiles without changing the server API or database Environment config.
Manual workers and external self-hosted deployments keep working unchanged, and official
Environment/SDK/worker compatibility remains intact.

The implementation must add Workspace-scoped desired-state/launch storage, internal launcher
authentication, one-time environment worker credential issuance, worker launch/presence
extension fields, launcher reconciliation/lease handling, and the worker status projection.
Deployment documentation must define the launcher service, profile
configuration, local-development provider limits, and secret handling, including the deployment
coupling that the server's configured default profile name must exist in the homogeneous launcher
profile configuration; a missing default profile fails the launch with `unknown_profile`.
Deployment docs must also register the extension endpoints, optional worker headers, and launch
presence behavior in `docs/compatibility.md` as Runtide extensions alongside the unchanged pinned
wire contract.

## Rejected alternatives

- **`ma-server` directly spawns a worker process.** It violates the control-plane/execution split
  in ADR 0001, embeds provider process management and credentials in the HTTP server, and turns
  environment creation into an arbitrary process-execution surface.
- **One workspace/environment key accepts work for any Environment.** It removes the
  environment-scoped credential and tenancy boundary, makes cross-Workspace isolation depend on
  worker correctness, and cannot be safely reconciled with existing environment work claims.
- **One fire-and-forget launch request from the server.** A request can be lost when the launcher
  is down or the server restarts; there is no durable retry, stop, status, or duplicate-launch
  prevention. Desired state plus durable launch records are required.
- **Short-lived worker credentials without renewal.** A worker that outlives the TTL would stop
  authenticating or require an implicit fail-open refresh; initial credentials are long-lived and
  revocable, and any future bounded-TTL token must include an explicit renewal/rotation protocol.
- **Unbounded worker spawning on repeated Environment creation.** Without per-Workspace caps,
  launcher concurrency limits, rate limiting, singleflight, and orphan reaping, create/delete
  churn can leak processes/containers/Pods. Limits and reaping are part of the decision, not
  operational afterthoughts.
- **Requiring multiple launcher replicas for HA on day one.** A single launcher is a valid initial
  topology; leases make optional replicas safe without forcing an external leader-election system.
- **Store provider/image/command fields in official `Environment.config` or arbitrary
  `config.type` strings.** This breaks the pinned Managed Agents wire contract, makes the
  compatibility surface provider-specific while upstream is still evolving, and lets user input
  influence execution placement.
- **Make launcher profiles Workspace runtime settings.** A writable runtime setting could lower
  the hosting/security boundary or point a Workspace at an arbitrary provider. Profiles are
  deployment-owned.
- **Let every external `POST /v1/environments` implicitly auto-launch.** It changes pinned API
  behavior and forces a launcher on deployments that intentionally run external workers. Use the
  extension opt-in after creation instead.

## Acceptance criteria

- Creating an Environment and setting desired state to `running` writes a launch request and
  eventually reaches `online` with a launcher-started worker; a Session in that Environment
  executes a tool (including `bash`) without manual worker setup. Acceptance covers the extension
  API, launcher/worker integration, persistence, RLS, and lifecycle tests.
- With auto-launch disabled or no launcher running, status is visibly `requested`/`failed`/
  `stopped` and no worker is silently fabricated; manual environment-key worker flow still works.
- A killed worker is replaced for the current revision; a superseded worker's environment
  credential is revoked/expired and its stale work claims are fenced.
- Archiving or deleting the Environment/Workspace stops reconciliation, revokes credentials, and
  prevents new claims; launcher cleanup is idempotent.
- Changing the launcher profile increments the revision and replaces the worker without duplicate
  concurrent launches; two launcher replicas converge on one active launch and a crashed claim
  lease is reclaimed.
- A failed launch enters `failed` at the configured backoff threshold; `worker-retry` creates a new
  launch request at the same revision with cleared failure/backoff state, is rejected while
  desired state is stopped, and is idempotent while a launch is already requested/provisioning/
  online. Repeating an equivalent `PUT` desired-state request never triggers a retry.
- `PUT` desired state and `GET` worker status are Workspace-isolated, RBAC/audit compliant, and
  return no plaintext credentials. Launcher internal operations reject human credentials and
  reject a launch lease reused for another Workspace/Environment; the deployment-wide launcher
  credential cannot call ordinary Workspace resource APIs.
- Worker self-reported type/provider are recorded in the status projection without claiming
  attestation or producing a label-mismatch `degraded` status; unknown launcher profiles are
  claimable and fail with an explicit `unknown_profile` error without fallback to an unrelated
  provider. A manual worker poll does not mark a failed/provisioning auto-launch `online` or reset
  its crash counter; `worker-status` reports manual availability and auto-launch state separately.
- The initial API model uses the deployment default profile with no profile-discovery operation;
  the stored profile is returned read-only and `worker-retry` is accepted for a failed launch.
- The internal launcher operation set is closed to claim/lease, progress/error/stopped report,
  credential issue/rotate, and bounded reconciliation snapshot reads; no desired-state-vs-request
  ambiguity, provider command channel, or Workspace resource read is exposed to the launcher.
- Server-side launch records persist attempt/backoff/last-error state and a claim by a second
  launcher replica receives that state; the first successful launch-credential poll presence resets
  the failure counter and a work heartbeat cannot.
- A long-running worker keeps authenticating beyond any short launcher claim/boot window;
  relaunch/profile change revokes the old environment credential and issues a new one without a
  dual-valid overlap window.
- Repeated Environment create/delete cycles respect the per-Workspace active-worker cap, launch
  concurrency cap, rate limiting, singleflight, and orphan reaper; observed launcher-managed
  processes never grow without bound, with no separate post-create/delete cooldown.
- Crash-looping worker starts use bounded exponential backoff with jitter and a failure threshold;
  after the threshold the Environment is `failed`/`stopped` from automatic retries until an
  explicit change/retry, the first successful launch-credential poll presence that marks the launch
  `online` resets the failure counter, and launcher restarts do not bypass the persisted backoff
  state.
- Pinned `/v1/**` OpenAPI surface, official SDK/worker compatibility checks, manual worker
  behavior, and the existing Environment Work protocol remain unchanged; all repository checks,
  migration/RLS tests, real Postgres lifecycle tests, and launcher restart/cleanup tests pass.
  `docs/compatibility.md` registers the Runtide extension routes, optional worker headers,
  launch-presence semantics, and the per-Workspace rate limit on pinned Environment create/delete
  as deliberate Runtide extensions/behavior differences.
