# Roadmap

The only forward-looking document in this repository. Everything outside this file describes
behavior that exists today.

Scope decisions: core Claude Managed Agents surface; multi-workspace from day one; server runs the
agent loop and dispatches tool calls while environment workers execute tools and hydrate session
resources through the official Environment Worker protocol ([ADR 0001](adr/0001-official-worker-compatibility.md));
strict wire contract ([ADR 0002](adr/0002-wire-contract-and-conventions.md)); workspace-scoped
credentials and capabilities ([ADR 0003](adr/0003-tenancy-and-auth.md)); Postgres storage, S3-compatible
blobs, KMS envelope encryption ([ADR 0005](adr/0005-storage-secrets-and-migrations.md)); horizontally
scalable server with isolated production sandboxes ([ADR 0006](adr/0006-deployment-and-sandbox-isolation.md));
tiered official SDK and worker acceptance ([ADR 0007](adr/0007-compatibility-acceptance-and-release.md)).

Control-plane foundations and resources, sessions/events/SSE/threads/resources, the official
Environment Work queue, the native server harness and reference worker, environment worker
auto-launch, MCP and resource mounting, and the extended API surface (models, deployments,
deployment runs, dreams, tunnels, user profiles, and complete) are implemented; see
[`architecture.md`](architecture.md) and
[`compatibility.md`](compatibility.md). Tier 1 official TypeScript, Python, Go, and Java client SDK
smokes, Tier 2 official C#, Ruby, and PHP client SDK smokes (`sdk-compat-tier2`), and the official
Python/TypeScript/Go `EnvironmentWorker` + `ant` CLI worker matrix run in CI and are required on
every pull request and release. The weekly and manually dispatchable upstream drift workflow
(`.github/workflows/upstream-drift.yml`) runs `scripts/check-upstream-drift.py` to report live SDK
drift and configured OpenAPI digest drift, recording the OpenAPI check as skipped when
`RUNTIDE_UPSTREAM_OPENAPI_URL` is unconfigured (ADR 0032); check the latest workflow run/job
summary and `spec/pins.md` for current drift status rather than assuming pins are current.

## Sessions, events, and SSE

- Session create/list/get/update/delete/archive with status and revision tracking driven by
  `ma-domain::SessionStatus`.
- Append-only event log; `POST /v1/sessions/{id}/events` validates the sendable event union,
  enforces idempotency per event, and applies the settle-only gate when `requires_action` or
  `budget_reached` is set. The server is the single writer of agent and status lifecycle events.
- `GET /v1/sessions/{id}/events` cursor pagination and `GET /v1/sessions/{id}/events/stream` SSE
  delivering only events emitted after open, with the documented resume extension.
- Session threads: list (primary first, then children in spawn order), get, archive (child
  threads), thread events list, thread stream, and the ADR 0045 multiagent coordinator thread
  surface (durable child runs, official thread lifecycle/message events, primary/cross-post
  projection, cross-thread settle routing, targeted/broadcast interrupts, and quotas).
- Session resources: attach, list, get, update, delete for `file`, `memory_store`,
  `github_repository`.
- Session-scoped output artifacts are not exposed (`/v1/sessions/{id}/outputs` or
  `/mnt/session/outputs` capture): this stage uses Files, session resources (file mounts and
  `read_write` memory-store write-back), session events, and dream output in a new memory store holding one memory at `/dream.md`. A future
  sessions-output extension requires a separate ADR and must reuse Files/Blob.
- Idempotency and revision CAS as specified in ADR 0004.

Acceptance: official SDK create-session → open-stream → send-event → receive-events round trip;
session resource CRUD against an existing session; `user.message` in a settle-only state returns
400; duplicate event IDs are stored once; SSE multi-subscriber delivery drops no events;
concurrent publishers preserve per-session order.

## Official Environment Work queue

Implement the official self-hosted work protocol in `ma-server`:

- Work endpoints: list, long-poll (`block_ms`, `reclaim_older_than_ms`), get, update, ack,
  heartbeat, stop, stats. Claim uses `FOR UPDATE SKIP LOCKED`; the work secret is returned only by
  poll; the official state machine is `queued`, `starting`, `active`, `stopping`, `stopped`.
- Environment service keys (`ma_env_...`): environment-scoped bearer keys valid only on that
  environment's `/work/**` routes; issuance, rotation, and revocation through
  `/v1/runtide/admin/environments/{environment_id}/keys` (WorkspaceAdmin key) with a CLI wrapper,
  and audit records.
- Canonical Admin extension routes (see [`admin-api.md`](admin-api.md)) for
  `/v1/runtide/admin/api_keys` (create/revoke) and `/v1/runtide/admin/workspaces`
  (read/PATCH-rename the authenticated workspace), plus the `RequireEnvironmentKey` and
  `RequireSessionToken` extractors (ADR 0010), with admin-key authentication and audit records.
- Claim-bound `sessions_token` capability: scoped to the claimed session's events, declared skills,
  attached files, attached memory stores, and its own work heartbeat/stop. Reclaim rotates the token
  and rejects stale writes with `412 Precondition Failed`.
- Work enqueue rules: a session that needs execution and has no active work item gets one, in the
  same transaction as the input event.

Acceptance: official SDK `EnvironmentWorker` and `ant` CLI poll/claim/heartbeat/stop flows pass
against the local server; the official worker matrix CI job (Python/TS/Go `EnvironmentWorker` and
`ant` CLI) gates every PR and release; concurrent workers never receive the same work item; reclaim
rotates the session token and fences the prior owner; env keys cannot reach session or resource
routes.

## Server-side harness and reference worker

### Native server-side harness (implemented)

- `ma-harness` crate inside the control plane: consumes session input events, calls the configured
  model provider, writes canonical `agent.*` events, and dispatches tool calls through the session
  event stream. Implemented with deterministic context derivation, tool policy, retry
  classification, provider port, and internal `native@1` harness registry.
- Model provider abstraction with an Anthropic Messages API implementation (configurable base URL
  and API key on the server or through an egress gateway), implemented in `ma-provider` over the
  pinned `opencode-ai` crate; `MA_MODEL_PROVIDER` / `MA_ANTHROPIC_*` server configuration.
- Multiagent `multiagent_20261001` execution on `native@1` (ADR 0045 / ADR 0072): layered config
  merge, resolved `subagents.predefined_agents` snapshots, inline subagent threads (`type: "inline"`),
  `workflow_run_id: null` thread parity, server-internal `list_agents` / `send_to_agent` (spawn +
  follow-up resume) / `spawn_inline_agent` tools, layered host web domain filtering, per-thread
  durable runs/leases, mixed-call wait-state
  priority, thread status/usage aggregation, and `MA_MULTIAGENT_MAX_*` quotas.
- Session loop semantics: `requires_action` and custom tools, `user.tool_confirmation`,
  `user.tool_result`, `user.interrupt`, mid-run `user.message` steering, retries, and an execution
  outbox with lease fencing. Implemented with `harness_runs`, `harness_model_attempts`,
  `harness_tool_calls`, lease-epoch fencing, recovery, and live SSE preview frames.

### Reference worker (implemented)

- `ma-worker` crate: official-protocol worker that claims work, fetches the claimed session,
  streams events, executes tools through a `Sandbox` trait (per-thread `always_ask` scheduling and
  optional `session_thread_id` result echo), hydrates files/custom skills (coordinator + roster
  union)/memory stores, renews leases, and stops cleanly. Local sandbox implementation for development and tests:
  bash (process-group timeout/cancellation, sanitized env), read, write, edit, glob, grep with
  workspace-root path confinement.
- End-to-end coverage runs `ma-server` + harness + `ma-worker` with a mock provider; the
  official SDK `EnvironmentWorker`/`ant` matrix runs in CI against a local mock model provider
  (ADR 0007).

Acceptance status: `ma-worker` passes the server-harness turn/interrupt/stop/hydration flows; the official
Python/TypeScript/Go `EnvironmentWorker` and `ant` CLI worker matrix runs in CI with a local mock
provider. Official TypeScript, Python, Go, and Java client SDK smokes, Tier 2 C#/Ruby/PHP client
SDK smokes, the pinned OpenAPI surface and dependency/image pin checks, the real MinIO/S3
integration test, and the weekly/manual upstream drift workflow are wired into CI (ADR 0032).

## Environment worker auto-launch (implemented)

Contract: [ADR 0067](adr/0067-environment-worker-auto-launch.md), executed in
[`design/environment-worker-launch.md`](design/environment-worker-launch.md).

- Server-owned desired state and launch history: migrations `0062`-`0064` add
  `environment_worker_desired_state`, `environment_worker_launches`, `workspace_rate_lane_windows`,
  launch-bound `environment_keys.launch_request_id`, presence attribution/label columns on
  `environment_work_workers`, and `workspace_limits.max_active_workers`, with forced workspace RLS
  plus five narrow launcher-plane policies.
- Workspace extension routes: `PUT /v1/runtide/environments/{id}/worker-desired-state`,
  `GET /v1/runtide/environments/{id}/worker-status`, and
  `POST /v1/runtide/environments/{id}/worker-retry`, plus `capabilities.worker_launch`, the
  per-Workspace churn rate lane, and `max_active_workers` in admin limits. The pinned `/v1/**`
  surface is unchanged.
- Internal non-Workspace launcher API under `/internal/launcher/**` with file-backed `ma_lau_...`
  credential digests, server-issued lease TTLs, closed operations (`claims`, `reports`,
  `credentials`, `snapshot`), `no-store` responses, server metrics, and `doctor` diagnostics.
- `ma-worker-launcher` binary with TOML profiles, `local-process` and `external-spec` providers,
  launch-credential handoff through per-launch `0600` files, reconcile/adoption/lease-renewal/reaper
  loops, work root, and `/healthz`/`/metrics` probes.
- Helm wiring (`server.workerLaunch.*`, `launcher.*`, launcher ConfigMap/Deployment/Secret mount,
  work-root volume, and NetworkPolicy) disabled by default; deployment, upgrade, backup/restore,
  testing, and reference documentation cover the current behavior.
- Remaining follow-up: wire the server-side presence-sweep background loop to
  `sweep_worker_launch_presence` using `MA_WORKER_LAUNCH_SWEEP_SECONDS` and
  `MA_WORKER_LAUNCH_SWEEP_BATCH`, and emit
  `runtide_worker_launch_presence_expired_total`; the storage/RLS layer and its tests exist, but no
  `ma-server` task runs the sweep yet.

Not implemented (ADR 0067 non-goals): profile discovery or listing APIs, per-Workspace profile
definitions, short-TTL worker tokens and renewal, multi-replica desired counts, autoscaling,
heterogeneous launcher pools, profile-affinity routing, worker-type/sandbox attestation, and
`config.type = "cloud"` environments.

## MCP and resource mounting (implemented)

Contract: [ADR 0013](adr/0013-mcp-and-resource-mounting.md).

- MCP Streamable HTTP client in the server harness with vault credential injection; credentials
  never reach the sandbox filesystem or event log.
- Worker adds write-back sync for `read_write` memory stores and clones `github_repository`
  resources at the requested checkout through the session-token credential extension (the worker
  also hydrates skills into `<workdir>/skills/<name>/` and reads attached memory stores into their
  mount paths).

Acceptance: a vault-backed MCP tool call succeeds; skills and memory mounts appear in the sandbox
with correct permissions; memory CAS conflicts surface as conflict errors; a GitHub repository
fixture clones at the requested branch/commit with the token absent from sandbox files, git argv,
and event logs, and archived/rotated credentials follow ADR 0013.

Acceptance status: the server harness discovers and calls Streamable HTTP MCP tools with vault
`static_bearer` injection and records canonical MCP events; the reference worker clones branch
fixtures with a one-shot credential header and writes memory create/update/delete changes back
with CAS preconditions; local unit and Postgres integration tests cover these paths. MCP OAuth
refresh (proactive and 401-triggered single-flight with fenced persistence) and live
`mcp_oauth_validate` probing are implemented (ADR 0030); post-clone sandbox `git push`/`fetch`
credentials remain deferred in `docs/compatibility.md`.

## Hardening and 1.0 release gates

Foundation decisions for the production path are recorded in
[ADR 0015](adr/0015-key-management-and-envelope-format.md) (key management),
[ADR 0016](adr/0016-tenancy-identity-and-isolation.md) (organization, principal, RBAC, RLS),
[ADR 0017](adr/0017-data-lifecycle-retention-and-backup.md) (retention, deletion, backup),
[ADR 0018](adr/0018-region-deployment-and-sandbox-boundary.md) (region, deployment, container
sandbox boundary), and
[ADR 0019](adr/0019-event-log-outbox-and-cursor.md) (canonical event log, outbox, cursor).

Already landed in the core control plane: stateless server state in Postgres/blobs with Postgres
`LISTEN/NOTIFY` SSE fan-out and polling fallback; bounded graceful shutdown; the separate
`ma-server migrate` and `validate-constraints` steps with schema-version readiness in `/readyz`;
bounded idempotency-key expiry pruning; the public sandbox conformance suite
(`crates/ma-worker/tests/sandbox_conformance.rs`) covering path/symlink confinement, cancellation
and process-tree teardown, cleanup ownership, and fail-closed capability declarations;
`production` profile refusal of the local KMS and local sandbox; Tier 1 client/worker compatibility
matrices; release tag gates, `CHANGELOG.md`,
`SECURITY.md`, the release checklist, and the
[backup/restore runbook](backup-restore.md).

Production hardening landed: versioned KMS envelope metadata with Vault Transit and rewrap/rotation;
forced PostgreSQL RLS with workspace context pool hooks and a background database role; OIDC/JWT
authentication, organization, principal, and RBAC roles, service accounts, and audit-log query routes;
retention/tombstone sweeps with workspace policy overrides; transactional event outbox processing
with event metadata and cursor compatibility; the production container sandbox provider with
resource limits, read-only mounts, and egress denial; structured JSON/text logging with redaction;
Prometheus metrics; optional OTLP/HTTP request spans; per-workspace limits/rates, quotas, token
usage/budget accounting, and cost reports; backup/restore/restore-drill scripts plus backup-set,
verification, WAL archiving/basebackup/PITR-restore helpers and `deploy/backup/` templates;
container image, compose app profile, hardened Helm chart (rolling update `maxUnavailable: 0`,
PDB, pre-upgrade migration hook Job, render-time production validation, public base URL and auth
rate-limit wiring), production deployment validation and zero-downtime upgrade/rollback scripts,
the production sandbox validation harness, Tier 2 SDK smokes and scheduled upstream drift (ADR
0032), and internal security-hardening fixes (ADR 0031, [`security-review.md`](security-review.md));
SBOM/checksum/signing automation, semantic versioning/upgrade docs, and coverage ratchet baselines.

Operator pre-production verification (run by each deployment against its own target topology):

- Target deployment validation on production-like compose/Kubernetes with the non-owner RLS
  application role, privileged background and migration roles, Vault Transit, S3, and isolated
  sandbox runtime, plus multi-replica upgrade and rollback rehearsal using
  `scripts/validate-production-deployment.sh` and `scripts/upgrade-runtide.sh`
  ([`production-validation.md`](production-validation.md)).
- Target-topology backup/PITR and restore-drill rehearsal: scheduled backup sets, WAL archiving,
  blob-store and KMS key-material backup, offsite copies, and an exercised restore drill with
  measured RPO/RTO ([`backup-restore.md`](backup-restore.md),
  [`deploy/backup/README.md`](../deploy/backup/README.md)).
- Sandbox isolation validation on the target Kubernetes/runtime topology using
  `scripts/validate-sandbox.sh` ([`production-sandbox-validation.md`](production-sandbox-validation.md));
  the local sandbox remains development-only.
- Organizations subject to external audit or regulatory requirements should pair the internal
  security review ([`security-review.md`](security-review.md)) with an independent assessment on
  their deployed topology.

Acceptance for 1.0 stability: upstream Managed Agents API contract stabilizes beyond beta, and
all automated CI and release gates remain green across supported deployment topologies.

## Performance scaling backlog (planned)

The shared per-session SSE fan-out, local lossy previews, batched event/outbox writes, routed
harness notifications, and bounded expired-worker reaper are implemented (see
[`docs/performance.md`](performance.md) and ADR 0020). Remaining work before targeting very high
active-session concurrency:

- Capacity validation: run the repeatable persistent/multi-process benchmark
  (`scripts/performance-benchmark.py`) against a release build and publish a saturation matrix for
  event append, SSE fan-out/replay, harness concurrency, and worker contention, including a
  multi-replica failure/reconnect run and client-vs-server bottleneck attribution.
- Event-log scale: measure append and replay p99 against a large `session_events` table, verify
  query plans/indexes at scale, and plan retention/partitioning for large event tables.
- Execution capacity: size workers/sandboxes/model-provider concurrency for the target number of
  active sessions; the control plane cannot provide sandbox or model capacity by itself.

Acceptance: published benchmark matrix for event append, SSE fan-out/replay, harness concurrency,
and worker contention; multi-replica load test with no per-connection database polling; documented
capacity and degradation behavior for the target active-session count.

## Extended API surface (implemented)

Contract for deployments and models: [ADR 0029](adr/0029-deployments-and-models-api.md), amended by
[ADR 0057](adr/0057-multi-provider-model-catalog.md) (including its catalog discovery amendment).

- `models` read-only list/get over configured Anthropic-compatible and OpenAI-compatible provider
  profiles (`GET /v1/models`, `GET /v1/models/{model_id}`, `?beta=true`, optional `?provider=<id>`),
  with optional `catalog` blocks decoupled from inference, native Anthropic passthrough, normalized
  OpenAI-compatible catalog discovery, explicit model fallbacks, local pagination, and a bounded
  5-minute per-provider cache with ETag/last-good retention plus a short unsupported-listing
  negative-cache marker.
- `deployments` + `deployment_runs`: create/list/get/update/archive/pause/unpause/run and run
  list/get, with strict pinned-schema validation, encrypted deployment GitHub resource tokens,
  synchronous manual runs that launch sessions, `sessions.deployment_id` linkage/filtering, and a
  restart-safe background scheduler with per-occurrence dedupe, deterministic jitter, stale-run
  sweep, and fatal-failure auto-pause.
- `dreams` (5 operations): create/list/get/cancel/archive with persisted
  `pending`/`running`/`completed`/`failed`/`canceled` lifecycle, validated `memory_store`/`sessions`
  inputs, model/speed and instructions validation, audit records, and workspace RLS (migration
  `0020_extended_resources.sql`). Creation persists a `pending` dream; cancellation and terminal-only
  archival are enforced. The background server executor (ADR 0062, migration
  `0058_dream_executor_leases.sql`) claims and runs dreams with lease/generation fencing, bounded
  inputs, workspace budget checks, model retries, a new workspace memory store with `/dream.md`
  output, usage ledger accounting, and archive cancellation of non-terminal dreams. Dream UI,
  arbitrary output targets, trust grants, new public fields, and cross-workspace Sessions/Dreams
  remain out of scope.
- `tunnels` (10 operations): tunnel create/list/get/archive, reveal/rotate connector token, and
  certificate create/list/get/archive. Connector tokens are encrypted at rest with the workspace
  DEK/AAD and returned only from reveal/rotate with `Cache-Control: no-store`; rotation records an
  audited reason; CA certificate PEMs are validated as a single X.509 certificate without private
  keys, storing the DER SHA-256 fingerprint and expiry with a two-active-certificate cap.
- `user_profiles` (5 operations): create/list/get/update and enrollment URL creation, with
  `external`/`resold`/`internal` relationships, metadata limits, and merge-patch updates. Enrollment
  URLs use a random token stored only as SHA-256, expire after 24 hours, are built from the effective
  enrollment base URL (`MA_ENROLLMENT_BASE_URL`, falling back to the resolved server base URL:
  `MA_SERVER_BASE_URL`, then `MA_BASE_URL` when unset or blank, then `http://127.0.0.1:8080`), and
  return `Cache-Control: no-store`. The issued URL is consumed by public
  `GET /user-profiles/enrollment/{token}` (pending minimal context, read-only) and
  `POST /user-profiles/enrollment/{token}/complete` (single-use atomic completion with audit) routes
  without API key or beta headers; unknown, expired, consumed, and archived-Workspace tokens return
  the same `404 not_found_error`. `trust_grants` remains `{}` with no management API.
- `complete` (1 operation): `POST /v1/complete` validates the pinned legacy completion request and
  proxies the configured provider's `/v1/complete` endpoint; streaming responses are rejected.
- Route beta rules: `mcp-tunnels-2026-06-22` is required for tunnels; `dreaming-2026-04-21` or
  `managed-agents-2026-04-01` for dreams; `user_profiles` and `complete` accept an absent beta
  header for official SDK compatibility. The public enrollment consumption routes are outside
  `/v1` and require no beta header.
- The implemented pinned OpenAPI surface is now 113 operations across 14 resource groups, enforced
  by `python3 scripts/check-spec-surface.py`; the remaining 8 operations are the `v1/messages`
  group.

Remaining in the extended API surface:

- No tunnel data-plane or connector runtime is implemented: tunnels, certificates, and
  connector tokens are control-plane resources and credentials only, and no runtime routes MCP
  traffic through the generated `t-*.tunnels...` domains. This is an explicit scope boundary for
  the current stage; a future connector/runtime requires a separate ADR and deployment unit.
- The stateless `/v1/messages` API (8 operations) remains out of scope. OpenAI Agents API
  compatibility is a separate decision requiring its own ADR.

## Runtime authorization and isolation profiles (planned)

Contract: [ADR 0064](adr/0064-runtime-authorization-core.md),
[ADR 0065](adr/0065-isolation-profiles-and-authorization-audit.md),
[ADR 0066](adr/0066-resource-sharing-transfer-claim-and-execution-authorization.md), and the
[authorization core design](design/authorization-core.md).

- Authorization core: typed subjects, resource ownership for human and service principals, explicit
  grants with built-in resource roles, sharing/revocation/expiry, transfer and claim under
  `/v1/runtide/**`, subresource inheritance, execution authorization and Confused Deputy checks,
  structured authorization audit, and deployment isolation profiles (`workspace_shared` default,
  `owner_scoped`, `owner_scoped_strict`) with a monotonic database marker and fail-closed
  stale-replica gating.
- Edition boundary: the open-source edition owns the complete base authorization loop above,
  including built-in roles, owner/grant lifecycle, execution identity, and the built-in policy
  provider with extension interfaces. Commercial/enterprise editions add Organization
  productization and identity federation (SSO/SCIM/LDAP, IdP groups), custom roles, ABAC and
  conditions, delegation, approval and break-glass governance workflows, external policy decision
  points, compliance audit (WORM/SIEM/legal hold), and managed operations. Commercial providers
  extend `Subject`, `RoleRegistry`, and `PolicyProvider` and do not fork the SQL filtering path or
  build a parallel ACL model.
- Compatibility: the default remains `workspace_shared` with pinned `/v1/**` wire unchanged;
  sharing, transfer, claim, and capability fields are extension routes; the documented two-step
  binary-then-profile rollout is the upgrade path.

## Upstream Managed Agents drift follow-ups (planned)

The 2026-12-25 drift review identified newer upstream additions beyond the pinned OpenAPI snapshot.
The first fail-closed slice (thread status filters, refusal stop reasons, `session.usage`, typed
web-tool config validation, and explicit rejection of cloud-only variants) is implemented and
documented in [`compatibility.md`](compatibility.md). Remaining planned slices:

- `memory_toolset_20261030`: define the memory list/read/search/write/str_replace/append tools,
  expose them dynamically for session-attached memory stores, and execute them server-side.
- Session and deployment list-cost budgets: persist `budget` and `usage.list_cost`, validate
  `model_not_budgetable`, pause on `budget_reached`, and resume idle sessions after budget changes.
- MCP elicitation: persist pending elicitation requests and handle
  `agent.mcp_elicitation` / `user.mcp_elicitation_response` accept/decline/cancel/URL payloads.
- Dynamic workflows (`multiagent_20261001.workflows: enabled`): `workflow_run.*` events,
  workflow run thread lifecycle, server-archived run threads, and open-run idle aggregation.
- Advisor consultations: primary-thread-only `anthropic.advisor`, automatic termination, quota
  exemption, fail-soft behavior, and budget accounting.
- User Profiles follow-ups and other newer upstream operations require a separate contract review
  and snapshot pin update.
