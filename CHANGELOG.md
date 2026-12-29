# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.0] - 2026-12-30

### Changed

- **Breaking (legacy `coordinator` removal, ADR 0074, migration `0080_legacy_coordinator_cleanup.sql`)**:
  the read-only `multiagent.type = "coordinator"` legacy projection is removed. Stored
  coordinator rows in `agent_versions.config` and `sessions.agent_snapshot` are rewritten to
  `multiagent_20261001` with `subagents`, `workflows`, and `advisor` disabled, so the agent keeps
  its model, system prompt, tools, and execution settings but drops the legacy `agents` roster and
  runs single-thread; delegation is configured again with `multiagent.subagents.predefined_agents`
  on a new agent version. Sessions whose snapshot was rewritten admit as single-thread sessions.
  Legacy coordinator rows are rejected everywhere; see `docs/upgrade.md` (0.3.0) for the migration
  steps and the privileged migration-role requirement.

- **Breaking (`multiagent_20261001`, ADR 0072, migration `0067_multiagent_20261001.sql`)**:
  - Replaced legacy `multiagent.type = "coordinator"`, `delegate_to_agent`, and the
    `/agent/multiagent/agents` session snapshot layout with `multiagent_20261001` (`subagents`,
    `workflows`, `advisor`), `session_threads.workflow_run_id`, and three reserved server-internal
    orchestration tools (`list_agents`, `send_to_agent` for predefined spawn and idle-child
    follow-up resume, and `spawn_inline_agent` when `inline_agents` is enabled).
  - `POST /v1/agents` and `POST /v1/agents/{id}` reject `multiagent.type = "coordinator"` with
    `400 invalid_request_error`; historical legacy `coordinator` rows stay readable on
    `GET /v1/agents*` and fail closed on session creation, updates that omit `multiagent`, and
    harness admission (for both primary and child runs).
  - Dynamic `workflows` and `advisor` remain disabled fail-closed: create and transitions from
    `null`/legacy require explicit `workflows: {"type": "disabled"}` (`workflows` omitted, `null`,
    or `enabled` returns `400`); `advisor` defaults to `{"type": "disabled"}` and rejects
    `enabled` with `400`.
  - `web_search` `allowed_domains`/`blocked_domains` path suffixes now fail closed with `400`
    matching `web_fetch` (amending ADR 0068 clause 4) until path-prefix enforcement is implemented;
    child `web_fetch`/`web_search` calls enforce layered host-level filtering against the primary
    agent snapshot, and pre-existing stored path-suffix allowlist entries (including trailing `/`)
    fail closed at runtime.
  - `ma-worker` custom-skill hydration now reads `agent.multiagent.subagents.predefined_agents[].skills`
    instead of `agent.multiagent.agents[].skills`.

### Added

- Tunnel and certificate extension gate: `MA_TUNNELS_ENABLED` (default `false`) keeps the
  tunnels/certificates extension off and makes its routes return `409 tunnels_disabled` until an
  operator enables it.
- Separately sized background database pool (`MA_DATABASE_BACKGROUND_URL`,
  `MA_DATABASE_BACKGROUND_MAX_CONNECTIONS`) plus `MA_HARNESS_CLAIM_BATCH_SIZE` (default 32, bounded
  1-256) for claim and sweep work, and a `runtide_db_pool_acquire_wait_seconds` histogram in
  `/metrics` covering primary and lock pool acquisition.
- Worker-launcher quickstart: the Docker quickstart stack now starts the worker launcher instead
  of a directly configured worker.

- Upstream drift fail-closed wire slice: `list_threads` `statuses[]` filtering, `refusal` session
  and thread stop reasons, `session.usage` budget-pause snapshots, default
  `execution_identity`/`async_tools` response fields with explicit `aws_role`/enabled-async-tools
  `400` rejections, and typed web-tool config validation for matching `type`, domain lists,
  `max_content_tokens`, and `user_location` with runtime domain enforcement. Unsupported newer
  upstream variants (`permission_policy: auto`, `aws_agentcore_gateway`, S3 skills/resources,
  `max_uses`) return named `400 invalid_request_error` responses; the pinned OpenAPI snapshot and
  core `/v1/**` operations are unchanged.

- Environment worker auto-launch (ADR 0067): server-owned desired state and launch history with
  migrations `0062`–`0064`, launch-bound environment credentials, presence attribution, per-Workspace
  active worker caps and churn rate lane; Workspace extension routes
  `PUT /v1/runtide/environments/{id}/worker-desired-state`,
  `GET /v1/runtide/environments/{id}/worker-status`, and
  `POST /v1/runtide/environments/{id}/worker-retry` plus `capabilities.worker_launch`; an internal
  non-Workspace `/internal/launcher/**` API with `ma_lau_...` credential digests, server-issued
  leases, `no-store` responses, and metrics/doctor diagnostics; the `ma-worker-launcher` reconciler
  binary (`runtide-launcher.toml`/`MA_LAUNCHER_*`, `local-process` and `external-spec` profiles,
  per-launch `0600` credential files, work root at `/var/lib/runtide/launcher`, orphan reaper, and
  `/healthz`/`/metrics` probes); and opt-in Helm `server.workerLaunch.*`/`launcher.*` wiring with a
  launcher ConfigMap/Deployment, read-only credential Secret mount, work-root volume, and
  NetworkPolicy. Disabled by default (`MA_WORKER_LAUNCH_ENABLED=false`, `launcher.enabled=false`);
  pinned `/v1/**` shapes and the official worker protocol are unchanged.

- User-profile enrollment consumption (ADR 0061): public `GET /user-profiles/enrollment/{token}`
  returns the pending minimal profile context without consuming the token, and
  `POST /user-profiles/enrollment/{token}/complete` atomically consumes it once with a
  `user_profile.enrollment.complete` audit row while leaving profile fields and `trust_grants`
  unchanged. Tokens remain SHA-256-at-rest with 24-hour expiry; unknown, malformed, expired,
  consumed, or archived-Workspace tokens return a uniform `404 not_found_error`; public responses
  are `no-store` with server-generated request ids. Migration `0057` adds nullable `consumed_at`
  and narrow `SECURITY DEFINER` lookup/completion functions. `MA_ENROLLMENT_BASE_URL` (with
  server-base fallback and production HTTPS validation) separates enrollment links from other
  public server URLs.

- Minimal Dream executor (ADR 0062): background server worker claims pending or lease-expired
  dreams with claim generations, lease renewal, bounded input collection from memory stores and
  sessions, provider routing and timeouts, cancellation/archive fencing, budget checks, and
  usage-ledger accounting. Completion transactionally creates a new memory store with one
  `/dream.md` memory and records outputs/usage; failures are bounded and terminal; migration
  `0058` adds internal lease/attempt columns and a claimable index without changing the pinned
  Dream response shape.

- Bounded PostgreSQL connection timeouts and lifetime (`MA_DATABASE_STATEMENT_TIMEOUT_MS`,
  `MA_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS`, `MA_DATABASE_MAX_LIFETIME_MS`) applied to
  primary, advisory-lock, background, and migration pools with validated defaults and
  server/doctor/Helm configuration. Documentation covers timeout nesting, idempotency transaction
  interactions, migration statement limits, and transaction-pooler startup option forwarding.

- Independent deployment smoke entry points `make smoke-default-stack` and `make smoke-acp` wrap
  the existing post-deploy acceptance scripts; they require a running configured server and are
  documented as deployment/harness verification rather than `local-ci` prerequisites.

- Bounded retention cleanup for queue auxiliary and terminal work data: `sweep_retention` now
  deletes idle `environment_work_workers` rows (default 7 days after last poll), `session_tokens`
  of terminal `stopped` `environment_work` once both the work terminal timestamp and any
  `revoked_at` exceed the token window (default 7 days), and terminal `stopped` work rows
  (default 30 days after stop), with per-workspace `retention_overrides` keys
  `environment_work_worker_days`, `session_token_days`, and `environment_work_days`. Non-terminal
  work (`queued`, `starting`, `active`, `stopping`) and its tokens are never deleted; each sweep
  class is bounded by the retention batch limit, migrations `0059`-`0060` add matching concurrent
  indexes for the worker and terminal-work cuts, and successful cleanup emits structured info logs
  with the deleted counts.

- Identity, workspace membership, invitations, context, and lifecycle (ADR 0060): OIDC human
  identity resolution creates only a global user, Workspace list/create/rename and owner-only
  archive (`POST /v1/runtide/admin/workspaces/archive`, no unarchive/delete), explicit memberships,
  link-token invitations and member removal, owner guards, current-Workspace context, and archived
  Workspace access gate plus worker/session/work/scheduler semantics (environment poll HTTP `200`
  JSON `null`, in-flight claim settlement, denied new work and scheduling). Organization management,
  SAML/SCIM, and owner transfer remain deferred.

- Optional Runtide thinking-content extension (ADR 0059): `MA_THINKING_CONTENT_ENABLED`
  (default `false`) and `MA_THINKING_CONTENT_MAX_BYTES` (default `65536`, range
  `1024..=1048576`) opt in to server-generated `runtide.thinking` canonical events
  (`type`, `id`, `processed_at`, `text`, `truncated`) committed once per completed readable
  reasoning block in successful model steps — ordered after `agent.thinking` and before
  `agent.message`/tool-use events, with UTF-8-safe truncation on copies and exclusion from model
  context, compaction, retry/replay state, and budget accounting — plus best-effort per-block
  `event_start`/`event_delta` previews with `content.type = "thinking"` and the additive
  `event_deltas[]=runtide.thinking` session/thread stream query value. Official `agent.thinking`
  previews remain start-only (ACP content deltas removed), the default wire contract, OpenAPI
  schema, database schema, and worker protocol are unchanged, failed/retried/interrupted attempts
  persist no speculative thinking, public event writes reject the extension type, tracing logs only
  metadata, and the extension remains thread-local with existing RLS/replay/idempotency/retention.

- Worker attachment parking and execution-capacity decoupling (ADR 0058 Phase 1): `ma-worker`
  now runs one shared attachment manager, one global FIFO execution-permit scheduler, and one
  poll/claim loop per process using the process `worker_id`. `MA_WORKER_CONCURRENCY` directly sizes
  concurrent sandbox execution units (permits held only for admission/hydration, replay/tool
  batches, result posting, and memory sync; model/HITL/SSE waits park without a permit), while
  `MA_WORKER_MAX_ATTACHMENTS` bounds live attachments including in-flight poll reservations and
  attachments waiting for admission or a permit (default `max(8, MA_WORKER_CONCURRENCY)`, clamped
  to a finite configured provider session container/Pod cap with a warning; explicit values below
  concurrency or above the provider cap fail startup, as does an unset default whose clamp falls
  below concurrency). Each attachment has a single-consumer actor with bounded canonical-event
  backpressure and a separate priority control/result inbox; cancellation is signaled directly to
  execution tasks, cleanup is single-flight with visible `CleanupFailed` retention and bounded
  exponential retry, and capacity is released only after provider absence is confirmed. Sandbox
  providers capture provider instance identity (container ID, Kubernetes Pod UID plus generation,
  local workdir identity), report idle reclamation as
  `(work_id, claim_generation, session_id, instance_identity)` for exact attachment matching, and
  verify presence/identity plus hydration markers before every execution unit so missing, replaced,
  or partially hydrated sandboxes are fully re-admitted and idempotently rehydrated under the same
  claim (out-of-band deletion included; mid-tool disappearance remains a normal tool error without
  replay). Worker probe metrics add attachment/permit/queue/reaper/cleanup/lease-loss gauges and
  counters. Resource impact: a worker may now hold live sandboxes, SSE connections, and heartbeats
  up to the effective attachment cap instead of only its execution-permit count; Phase 1 has no
  logical idle eviction, so archive/terminate unused Sessions or add worker capacity when capped.
- Multi-provider model catalog (ADR 0057): `MA_MODEL_PROVIDERS_JSON` configures unique typed
  `anthropic` and `openai-compatible` provider profiles (`base_url`, mutually exclusive
  `api_key`/`api_key_env`, `list_models`, explicit `models`) with legacy
  `MA_MODEL_PROVIDER`/`MA_ANTHROPIC_*` single-profile compatibility and default-provider
  validation that fails configuration loading fast when the default is absent from the effective
  profiles. `GET /v1/models` and `GET /v1/models/{model_id}` keep the pinned Anthropic envelope,
  `ModelInfo` required fields, single-segment ids, and `beta=true` behavior, adding an optional
  Runtide `provider=<id>` query extension (`400` for empty/duplicate query values, `404` for
  unknown profiles). Anthropic profiles retain native cursor passthrough; profiles with explicit
  `models` fall back on `list_models=false` or `404`/`405`/`501`; without explicit models those
  statuses return route-specific `not_found_error` messages (`model provider does not support
  listing models` for list, `model not found` for retrieve), intentionally reclassifying upstream
  `405`/`501` from `api_error`. OpenAI-compatible profiles normalize `/models` responses (`data[]`
  preferred when both shapes appear, `models[]`, `models` maps) with sorted/deduplicated local
  pagination, epoch sentinel for missing dates, `null` Anthropic-only metadata, and
  `allowed_fallback_models: null` only under `beta=true`. Successful normalized catalogs use a
  bounded 5-minute per-provider in-process cache that failures never overwrite; list/get requests
  enforce a 10-second timeout, 2 MiB streamed body cap, disabled redirects, and typed errors without
  leaking keys or URLs. Anthropic-protocol profiles route inference by configured id prefix;
  OpenAI-compatible profiles remain catalog-only and reject inference, and `/v1/complete` keeps
  legacy Anthropic default-provider semantics.
- Provider catalog discovery decoupling and layered fallback (ADR 0057 amendment):
  `MA_MODEL_PROVIDERS_JSON` profiles accept an optional `catalog` block (`protocol`
  `anthropic`/`openai-compatible`, optional inherited `base_url`/`api_key`/`api_key_env`/
  `list_models`, optional openai-compatible `path`/`models_path`) so Models API discovery no
  longer has to share the inference protocol; top-level `models` remains the explicit fallback and
  profiles without `catalog` plus legacy environment configuration keep their existing behavior.
  Provider-native discovery tries `<base>/v1/models` then `<base>/models` (or `<base>/models` when
  the base path ends in `/v1`, or an explicit path), continuing only on `404`/`405`/`501`;
  authentication, permission, rate-limit, 5xx, network, timeout, redirect, oversized, and
  malformed failures never fall back. OpenAI-compatible catalogs accept `data[]`, `models[]`, and
  `models` maps with object, string (display name), or `null` values and normalize to the pinned
  `ModelInfo` shape. Successful non-empty catalogs are cached for 5 minutes per provider id with
  bounded entries; expired last-good catalogs are revalidated with ETag/`If-None-Match` (`304`
  refreshes the TTL), failures and empty lists never overwrite last-good, and an empty success
  serves last-good when present without fabricating model ids. Catalog protocol
  `openai-compatible` is discovery-only: inference remains Anthropic-protocol (Anthropic Messages)
  and does not enable OpenAI Responses or Chat Completions; other native provider APIs remain
  unimplemented.
- Bounded MCP tool discovery (ADR 0053 Phase 1): `ma-harness` discovery now uses explicit
  `tools/list` pagination under one overall deadline with deployment-configurable fail-closed
  limits (`MA_MCP_DISCOVERY_TIMEOUT_SECONDS`, `MA_MCP_MAX_LIST_PAGES`, `MA_MCP_MAX_TOOLS`,
  `MA_MCP_MAX_CURSOR_BYTES`, `MA_MCP_MAX_TOOL_NAME_BYTES`, `MA_MCP_MAX_TOOL_SCHEMA_BYTES`,
  `MA_MCP_MAX_CATALOG_BYTES`, `MA_MCP_MAX_PAGE_RESPONSE_BYTES`, `MA_MCP_MAX_DESCRIPTION_CHARS`).
  Discovery enforces the raw JSON/SSE page cap before parsing, sanitizes descriptions (Unicode tag
  and invisible control characters, normalized whitespace, character-count truncation), rejects
  overlong tool names without renaming, and fails with operator-safe
  `mcp_connection_failed_error` messages including the server name, limit, and observed value.
- Safe MCP discovery cache (ADR 0053 Phase 2): `ma-server` caches successful sanitized discovery
  per workspace, canonical server URL, credential binding, and SHA-256 token fingerprint (anonymous
  servers use an explicit anonymous identity) with `MA_MCP_LIST_CACHE_TTL_SECONDS` (default 60,
  `0` disables), global LRU caps `MA_MCP_LIST_CACHE_MAX_BYTES` (default 64 MiB) and
  `MA_MCP_LIST_CACHE_MAX_ENTRIES` (default 256), catalog-plus-structural-overhead weights, and
  invalidation on expiry, authentication failure, and credential refresh/rotation. Failed
  discovery is not cached; eviction only causes rediscovery. Discovery caching does not subscribe
  to `tools/list_changed`; deferred exposure is implemented in Phase 3 below.
- Deferred MCP tool exposure (ADR 0053 Phase 3): per-thread exposure baseline and ordered active
  tool state persisted in `harness_mcp_tool_state` (migration `0051_harness_mcp_tool_state.sql`,
  workspace RLS and cascade), frozen modes (`MA_MCP_LOAD_MODE` default `auto`,
  `MA_MCP_MAX_EAGER_TOOLS` default 24, `MA_MCP_MAX_EAGER_CATALOG_BYTES` default 32768, per-server
  overrides via `MA_MCP_SERVER_POLICIES_JSON`) and a bounded deferred-server system-prompt
  summary. `session.updated` tool/MCP snapshot changes reset state, fingerprint mismatches
  recompute with an empty active set, and compaction clears active deferred tools in the same
  commit. Deferred threads receive internal `search_mcp_tools` (bounded 32 KiB JSON search) and
  `select_mcp_tools` (`append` 1-32 / `replace` 0-32, idempotent, 32-tool active cap) meta-tools
  executed synchronously by the server harness with canonical `agent.tool_use`/`agent.tool_result`
  events (`allow` when executed; `deny` with a fail-closed error for reserved names on threads
  without a deferred exposure plan) and completed `builtin` tool-call rows; successful selections
  persist `active_tools` atomically in the same `HarnessCommit`. Inactive deferred MCP calls fail
  closed with a select-first error, while active/eager MCP tools keep existing behavior. Tool layout uses
  a stable base plus active deferred segment with cache breakpoints unchanged at most four; the
  `mcp_tool_exposure` capability gates deferred exposure to `native@1` (ACP and embedded local
  runner remain eager-only). Meta-tool names are reserved and no new session event types or public
  wire fields are added.
- `session.deleted` lifecycle event for session deletion (ADR 0048): the hard-delete transaction
  records a strict `session.deleted` sentinel in `session_deleted_events`, notifies active streams,
  and keeps post-delete event/stream reconnects at `404 not_found_error`; live session and thread
  SSE streams deliver buffered events, then the canonical three-field deletion frame, and close.
  Sentinels are bounded-purged by retention sweeps and removed by tombstone replay/restore cleanup.
- Session `stats.active_seconds` now reports cumulative `running` time (ADR 0049): status
  transitions settle intervals atomically, multiagent sessions count the session-running union
  rather than summing threads, archive closes the interval without changing status, and historical
  sessions default to `0.0` with no backfill.

### Changed

- Helm chart default Ingress paths tightened from catch-all `/` to explicit `/v1`,
  `/user-profiles`, `/healthz`, and `/readyz`: `/healthz`/`/readyz` stay routed so
  `scripts/validate-production-deployment.sh` and `scripts/upgrade-runtide.sh` probes keep working
  through the ingress host (or use a `kubectl port-forward` loopback URL), while `/metrics` and
  `/internal/launcher/**` are not exposed through the public Ingress. Update custom values that
  relied on `/` before upgrading.
- Environment worker auto-launch Helm deployment: production `launcher.enabled=true` now requires an
  explicit HTTPS `launcher.apiUrl` pointing at a reachable private route/gateway that forwards only
  `/internal/launcher/**` to the server Service (not the public Ingress; the chart does not create
  it). The launcher credential file must contain exactly one plaintext `ma_lau_...` line, so the
  shared default Secret key cannot be rotated with append-then-roll; use separate server/launcher
  keys/Secrets for zero-downtime rotation or accept a brief stop/rotation window. Numeric and
  boolean launcher values are validated at chart render time.

### Security

- Helm chart Ingress validation now rejects any path covering `/internal/launcher/**` or `/metrics`
  (including catch-all `/` and paths normalized by `path.Clean` such as `/v1/../internal/launcher`)
  whenever `ingress.enabled=true`, keeping the internal launcher API and unauthenticated metrics off
  the public Ingress; NetworkPolicy remains L3/L4 only and does not provide path filtering.

### Fixed

- Hardening audit across the workspace: idempotency claims are renewed by token even after lease
  expiry, exhausted unprocessed outbox rows are cleaned after retention, chunked-transfer CRLF
  lines parse across read buffers, non-text ACP agent message chunks emit a visible placeholder,
  orphaned egress CA trust directories are swept with other stale work-root entries, and
  `reclaim_older_than_ms` is clamped to 1000 ms in both server and worker configuration.
- Documented HTTP and wire contracts are enforced: `405` responses carry `Allow`, session
  pagination and cursor behavior match the pinned surface, and document citations, text media
  types, and cron expressions are validated strictly.
- Deployment and scheduler correctness: unpausing a deployment clears its schedule cursor, cron
  occurrences match literal wall-clock time across DST changes, and Kubernetes NetworkPolicies
  are cleaned up when pod start or reconciliation fails.
- Provider, storage, and worker fixes: bounded S3 retries; MCP OAuth rotation keeps a still-future
  `expires_at` when `expires_in` is omitted; provider context-window matching uses catalog-shaped
  200k/1M families; sandbox edits are atomic with idempotent replay headers; and worker shell
  watchdog teardown, path rewrites, and raw-byte handling are hardened.

- Outcome recovery and failed-attempt usage (ADR 0063): execution loss or lease expiry during
  outcome evaluation now re-enters evaluation in the recovered primary run instead of permanently
  ending the outcome with an interrupted span and zero usage; only explicit user interrupts remain
  terminal interrupted. Superseded non-terminal outcome projections converge to `interrupted`
  without synthetic end spans, and `has_open_outcome` no longer stays stuck. Model-attempt usage
  accumulated before failure, timeout, interrupt, or judge retry is carried through driver/judge
  failure surfaces and committed once per attempt while the lease still permits it; lease-loss
  stale owners surface usage on the driver error without writing, and total judge usage includes
  retries in the ledger and session accounting.

- Usage-anchor invalidation and compaction context preservation: persisted attempt manifests now
  include deterministic system/tool fingerprints so adding memory stores, skills/memory tools, or
  changing MCP tool definitions discards stale anchors and falls back to full prompt estimation.
  Compaction transcripts retain `user.define_outcome` and delegated `agent.thread_message_received`
  prompts as first-class records; checkpoint rebuild deterministically re-injects active primary
  outcome definitions (with file rubric pointers) and child task prompts after the boundary.

- Harness wake compensation and stopping reliability: child-run wake failures are retried with
  bounded backoff and propagated instead of silently parking the parent; stopping finalize commits
  terminal state before per-row wake attempts and a row wake failure no longer skips remaining
  rows. A single bounded compensation sweep now covers expired workers, terminal-child threads,
  and custom-result parks with state gating, actionable-workspace selection, and per-workspace
  batch limits, preserving idempotency and isolation across workspaces.

- Malformed tool-input errors no longer echo provider raw arguments; canonical tool-result error
  text is bounded to 2 KiB of valid UTF-8 with deterministic middle truncation and an explicit
  marker across native, local-runner, and server paths (including deferred MCP rejection errors).

- MCP tool-call outcome-unknown handling and same-input retry authorization (ADR 0056): failures
  after `tools/call` is dispatched (timeout, disconnect, transport/service/protocol errors) and
  interrupts or recovery of dispatched MCP calls now close the call with the shared
  `UNKNOWN_TOOL_RESULT` error result instead of an ordinary connection error, while pre-dispatch
  URL/argument/credential/initialize failures and authentication (`401`/`403`) failures keep their
  existing typed error results and refresh behavior. An event-derived gate keyed by
  `(mcp_server_name, raw tool name, canonical input)` escalates a later `always_allow` call with
  the same input to `ask` through the existing confirmation/`requires_action` flow when the latest
  result for that key was outcome-unknown; a known result from an `allow`/`ask` evaluation (including
  explicit user denial) clears the gate while synthetic `deny` results do not, a new `tool_use_id`
  with the same input remains gated, and a second identical allowed call in one model batch is
  escalated to `ask`. No canonical event types or fields, public wire fields, or database
  migrations are added.
- Worker stop and reclaim reliability (ADR 0055): a tool that completes just as stop is requested
  is no longer discarded; `ma-worker` flushes its real result with one bounded best-effort POST
  using the deterministic event id and does not turn a stale-claim `412` into a fatal result, and a
  stop-cancelled memory write-back no longer rewrites the real tool output into a memory error.
  Reclaimed Runtide workers read an internal `claim_generation` hint from the opaque poll secret
  and skip replayed unsettled tool calls from earlier claim generations (closed by server recovery
  as outcome-unknown) so side effects are not re-executed; generation 1 and hint-less secrets keep
  existing behavior, and public Work fields, canonical events, and the database schema are
  unchanged.
- The embedded local runner now settles persisted tool calls whose execution was lost before a
  result was recorded (for example after a process crash between `agent.tool_use` and its result)
  by appending a family-matched `is_error: true` outcome-unknown result instead of failing context
  projection; orphaned tools are never re-run automatically, fully paired logs are unchanged, and
  repeated `run`/`resume` calls stay idempotent.
- Transient MCP discovery failures (connection, transport, DNS, and overall discovery timeout) now
  degrade only the affected server instead of terminating the session: the server harness emits a
  non-terminal `session.error` (`mcp_connection_failed_error`,
  `retry_status: {"type": "retrying"}`, `mcp_server_name`) and continues the current step with the
  remaining servers, retrying discovery on the next step/turn so recovered tools reappear without
  serving stale catalogs. Incomplete discovery never persists a new `harness_mcp_tool_state`
  baseline (a matching existing baseline remains applied; otherwise available eager tools are
  used). Authentication, OAuth definitive refresh, URL/SSRF/credential policy, configuration,
  malformed credential URL, multiple matching credentials, and `MA_MCP_*` discovery limit failures
  remain terminal. No wire fields, session event types, migrations, or configuration are added
  (ADR 0054).
- ACP prompt turns no longer retry after `session/prompt` dispatch: setup (`initialize`,
  `session/new`, optional model selection) and prompt phases use independent `turn_timeout_seconds`
  deadlines (default 300) configured per harness in `MA_ACP_HARNESSES_JSON` instead of the model
  `step_timeout`. Post-dispatch timeouts, HTTP 5xx/429/connect failures, stream errors, and
  unexpected stream ends are terminal with an `ACP prompt outcome unknown` failure after bounded
  best-effort `session/cancel`/close cleanup, preventing duplicate external agent tool side effects;
  setup failures remain retryable and never dispatch a prompt.
- Provider and ACP usage is normalized at the adapter boundary so `model_usage.input_tokens` and
  session/thread `usage.input_tokens` are non-cached input with cache read/write reported
  separately; usage ledger rows, cost reports, and monthly budgets count cached tokens once, and
  context-window usage anchors continue to sum the full prompt.
- Agent and session tool configurations now strictly reject duplicate toolsets, duplicate custom or
  toolset config names, custom names colliding with built-in tools or `delegate_to_agent`, MCP
  configs whose `{server}_{tool}` flattening equals `delegate_to_agent`, and custom names outside
  `[A-Za-z0-9_-]{1,128}` with `400 invalid_request_error` on create/update and session overrides;
  harness snapshot admission fails closed for the same collisions while discovered MCP flatten
  collisions remain fail-closed at registration.
- Builtin and local-runner tool confirmations now revalidate the current snapshot, permission, and
  final tool binding before execution; pending builtin confirmations whose snapshot changed or that
  lack a bound snapshot digest fail closed instead of dispatching.
- Tunnel CA certificate registration now rejects expired, not-yet-valid, and reversed-validity
  X.509 certificates with `400 invalid_request_error`, comparing `notBefore`/`notAfter` as inclusive
  UTC instants.
- Deployment scheduler catch-up no longer skips a pending occurrence when its 0-29 second jitter
  has not elapsed while an earlier occurrence in the same batch is claimed. Catch-up remains
  bounded oldest-first at 20 occurrences per deployment per tick, and occurrences beyond that cap
  are intentionally skipped rather than caught up later.
- `GET /v1/skills?source=anthropic` now returns an empty collection instead of `400`, and the
  reference worker logs skipped `type: anthropic` hydration entries at debug level.

## [0.1.0]

Initial public pre-1.0 preview of Runtide: a self-hosted Rust implementation of the Claude Managed
Agents API (`managed-agents-2026-04-01`), durable append-only event log, pluggable harness
runtime, and official Environment Work queue.

### Control plane & API compatibility

- 113 pinned OpenAPI operations across 14 resource groups: `agents` (immutable versions),
  `environments` (`self_hosted`), `files`, `memory_stores` / `memories` / `versions`, `skills`,
  `vaults` / `credentials`, `sessions` / `events` / `threads` / `resources`, `models` proxy,
  `deployments` / `deployment_runs` (with restart-safe cron scheduler), `dreams`, `tunnels` /
  `certificates`, `user_profiles`, and `complete`.
- Drop-in wire compatibility verified in CI against official Anthropic Tier 1 SDKs (TypeScript,
  Python, Go, Java), Tier 2 SDKs (C#, Ruby, PHP), and official `EnvironmentWorker` / `ant` CLI
  compatibility matrices.
- Shared per-session SSE fan-out backed by PostgreSQL `LISTEN/NOTIFY` with polling fallback,
  `Last-Event-ID` replay/resume, and ephemeral token-level preview frames.
- Declarative `runtide.toml` / `MA_CONFIG_FILE` configuration support with `ma-server config check --explain`
  and `ma-server doctor [--json]` diagnostics.

### Harness runtime & `ma-harness` microkernel

- Built-in durable `native@1` server-loop driver with lease fencing, crash recovery, prompt
  caching, tool-call loop guard, human-in-the-loop `always_ask` confirmations, custom tools,
  turn-scoped `user.interrupt`, and retries.
- Append-only context compaction checkpoints (`agent.thread_context_compacted`, ADR 0039) with
  public wire stripping on REST and SSE, chunked summarization, and usage-ledger / `sessions.usage`
  accounting.
- Embeddable standalone `ma-harness` microkernel (`--no-default-features --features local-runner`)
  providing `InMemoryHost`, `AgentRunner`, `ToolExecutor`, HITL confirmation, and runnable local
  examples (`pi_like_local`, `durable_replay`, `hitl_confirmation`).
- Pluggable standard **Zed ACP v1** driver (`agent-client-protocol-schema` v1.26, ADR 0037) with a
  multiplexed stdio process pool (`PooledStdioAcpTransport`), session binding reuse, idle TTL
  reaping, crash isolation, and model propagation via `session/set_config_option`.
- Server-side Streamable HTTP MCP client with vault credential injection and single-flight OAuth
  token refresh/validation.

### Reference worker & isolated sandboxes

- Official-protocol Environment Work queue (`queued` → `starting` → `active` → `stopping` →
  `stopped`) with environment service keys, claim-bound `sessions_token` fencing, and background
  expired-`stopping` work reaping.
- Reference `ma-worker` with session resource hydration (files, custom skills, memory write-back
  with CAS preconditions, GitHub clone/checkout), HTTP health/readiness/metrics probes
  (`MA_WORKER_PROBE_ADDR`), and pluggable sandboxes:
  - **Session-scoped persistent container sandbox** via Docker API (`bollard`, ADR 0040) with
    managed identity labels, startup orphan reconciliation, idle reclamation, and bounded cleanup.
  - **Credential-injecting egress proxy** (ADR 0040 / ADR 0042) with exact allowlists, pinned DNS,
    SSRF/private-network/metadata blocking, and host-side Git/Vault credential injection.
  - **Kubernetes Pod sandbox provider** (ADR 0043) with dedicated namespace isolation, deny-all
    per-Pod NetworkPolicy, and hardened security contexts.
  - Development-only local subprocess sandbox (refused in `production`).

### Multi-tenancy, security & operations

- Forced PostgreSQL Row-Level Security (RLS) with workspace request scoping, composite tenant
  foreign keys, PgBouncer transaction pooling support, and online index governance (ADR 0038).
- Envelope encryption via Vault Transit KMS with multi-version DEK rotation, workspace-scoped
  OIDC/JWT authentication, RBAC principals/service accounts, audit log queries, pre-authentication
  rate limiting, and per-workspace quotas, token budgets, and cost reports.
- Local `make quickstart` stack, runnable TypeScript/Python-HITL/Zed-ACP starter kits under
  `examples/starter-kits/`, reproducible release benchmarks (`docs/benchmarks.md`),
  backup/PITR/restore-drill tooling
  (`deploy/backup/`), and a hardened Helm chart (`charts/runtide/`).
