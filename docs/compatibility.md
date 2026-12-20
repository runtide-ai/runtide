# Compatibility

Runtide targets the Claude Managed Agents beta API, on both its client and self-hosted worker
surfaces. This document records the compatibility contract that is in force today and points at the
ADRs that define the accepted contract for the planned surfaces.

- HTTP reference: <https://platform.claude.com/docs/en/api/http/beta/agents>
- Beta header: `managed-agents-2026-04-01`
- Accepted `anthropic-version`: `2023-06-01` and the pinned SDK default `2026-10-21`
  ([ADR 0011](adr/0011-session-version-and-event-extensions.md))
- Overview: <https://platform.claude.com/docs/en/managed-agents/overview>
- Self-hosted workers: <https://platform.claude.com/docs/en/managed-agents/self-hosted-sandboxes>
- Pinned upstream snapshot: [`spec/anthropic/openapi.json`](../spec/anthropic/openapi.json),
  [`spec/pins.md`](../spec/pins.md)
- Execution model: [ADR 0001](adr/0001-official-worker-compatibility.md)
- Wire conventions: [ADR 0002](adr/0002-wire-contract-and-conventions.md), amended by
  [ADR 0012](adr/0012-sdk-compatibility-beta-and-skill-aliases.md) (route-specific beta headers
  and official SDK skill field aliases)
- Tenancy and credentials: [ADR 0003](adr/0003-tenancy-and-auth.md), amended by
  [ADR 0008](adr/0008-auth-context-and-workspace-selection.md) and
  [ADR 0010](adr/0010-credential-dispatch-and-idempotency.md)
- Events and work lifecycle: [ADR 0004](adr/0004-events-and-state.md)
- Acceptance matrix and release policy: [ADR 0007](adr/0007-compatibility-acceptance-and-release.md)

## Implemented compatibility scope

SDK compatibility is scoped to the implemented OpenAPI operations in the pinned snapshot: 113
operations across 14 resource groups. The pinned snapshot contains 121 unique path/method
operations; the remaining 8 operations are the `v1/messages` group, which is out of scope.
The surface is enforced by `python3 scripts/check-spec-surface.py` (run as part of
`make spec-check`).

| Resource group | Operations | Implemented | Unimplemented |
| --- | --- | --- | --- |
| `v1/agents` | 6 | yes | — |
| `v1/complete` | 1 | yes | — |
| `v1/deployment_runs` | 2 | yes | — |
| `v1/deployments` | 8 | yes | — |
| `v1/dreams` | 5 | yes | — |
| `v1/environments` | 14 | yes | — |
| `v1/files` | 5 | yes | — |
| `v1/memory_stores` | 14 | yes | — |
| `v1/messages` | 8 | — | 8 operations (out of scope) |
| `v1/models` | 2 | yes | — |
| `v1/sessions` | 19 | yes | — |
| `v1/skills` | 9 | yes | — |
| `v1/tunnels` | 10 | yes | — |
| `v1/user_profiles` | 5 | yes | — |
| `v1/vaults` | 13 | yes | — |

## Implemented surface

| Area | Status |
| --- | --- |
| Agents | Create, list, get, update (immutable versions), archive, list versions. Strict `version` check on update. Coordinator `multiagent` rosters are validated and resolved to versioned agent references at create/update; resolution locks referenced agent rows in deterministic order, rejects missing/archived/nested/duplicate members and unresolved roster snapshots, and preserves the previous resolved roster when an update omits `multiagent`. |
| Environments | Create, list, get, update, delete, archive. Only `config.type = self_hosted` is accepted; `cloud` returns `400`. |
| Files | Multipart upload (`file`), list, metadata, content download, delete. Contents stored via `BlobStore`. |
| Memory stores | Store CRUD + archive; memories CRUD with `content_sha256` precondition and path-conflict errors; memory versions list/get/redact. |
| Skills | Create/list/get/delete skills; version create/list/get/delete; version content returns a zip bundle. Multipart `files`/`files[]` must share a top-level directory containing `SKILL.md`; `display_title` and the SDK alias `display_name` are accepted, and skill responses expose both (`display_title`/`display_name`, `latest_version`/`latest_version_id`). |
| Vaults and credentials | Vault CRUD + archive; credential CRUD + archive; `mcp_oauth_validate` performs a guarded live MCP `initialize` probe and refreshes on 401/403 when refresh metadata exists, returning probe/refresh diagnostics with redacted captures. OAuth refreshes use a database single-flight lease and CAS persistence of rotated tokens. Secret values are encrypted at rest with workspace DEKs wrapped by versioned KMS envelopes (LocalKms development or Vault Transit in production) and never returned. |
| Sessions | Create/list/get/update/delete/archive with title/metadata patches, pinned agent snapshot, initial events/resources, optional `deployment_id` and list filter, revision tracking, and status lifecycle driven by `SessionStatus`. A coordinator snapshot's resolved roster is re-resolved at session creation into full `SessionThreadAgent` definitions (including `agent_with_overrides` for `self`); unresolved legacy rosters, missing/archived/nested members, conflicting roster skill versions, reserved `delegate_to_agent` custom or MCP tool collisions, and mixed-harness rosters fail closed. Session creation requires a driver declaring `subagents: true` (`native@1` supports multiagent execution; ACP and other drivers declaring `subagents: false` remain fail-closed). |
| Session events & SSE | Append-only log with per-session `seq`, sendable-event validation, per-thread and session settle-only gates, per-event idempotency (`id` or `Idempotency-Key`), cursor list filters, and SSE streams (`event:`/`id: <seq>`/`data:`) with `Last-Event-ID` and `?replay=1` resume extensions. Primary/session reads and SSE project rows with `primary_visible = true`, injecting `session_thread_id` on cross-posted child tool-use events while omitting it on child thread streams. `user.tool_confirmation`, `user.tool_result`, and `user.custom_tool_result` accept an optional `session_thread_id` and route by `harness_tool_calls.thread_id` when omitted (matching official write-side SDK schemas and unmodified workers), populating `session_thread_id` on read projections and primary visibility for child settle events. Multi-instance wakeups use Postgres `LISTEN/NOTIFY` with a polling fallback. Native context compaction appends server-generated `agent.thread_context_compacted` checkpoints (ADR 0039) that list and SSE streams render with only the official `type`, `id`, and `processed_at` fields. |
| Session threads | List (primary first, then children in ascending `spawn_seq` with opaque cursor pagination), get, archive (child threads only—cancelling active runs, emitting `session.thread_status_terminated`, freezing stats, waking waiting parents, and rejecting primary-thread archive with `409`), thread event listing, and thread SSE stream. Primary and child thread responses carry live `status`, `usage` (null until the first idle transition), and `stats` (null until the first status transition); `stats.startup_seconds` is the elapsed time from thread creation to the primary thread's first `running` transition and `0` for child threads, which start immediately, while archived or terminated child stats freeze `duration_seconds` and `active_seconds`. Archiving or terminating a session cancels active runs and terminates every non-terminated child thread—including idle and `requires_action` children—emitting one `session.thread_status_terminated` per child; archived children are already terminated and receive no second event. |
| Session resources | Attach/list/get/update/delete `file`, `memory_store`, and `github_repository` resources; GitHub tokens are encrypted at rest and never returned. The worker-only `POST /v1/runtide/session-resources/{resource_id}/git-credential` extension returns one active resource credential to the claiming session token with `Cache-Control: no-store`. |
| Environment work | List, long-poll (`block_ms`, `reclaim_older_than_ms` default 5000), stats, retrieve/update metadata, ack, heartbeat with optimistic `expected_last_heartbeat`, and graceful/forced stop over `queued → starting → active → stopping → stopped`. `FOR UPDATE SKIP LOCKED` claims; poll-only base64url JSON `secret` carrying `sessions_token`; claim generation rotation fences stale tokens with `412`. Abandoned `stopping` work is finalized to `stopped` by the background maintenance reaper (5-second cadence) after a 300s grace period and is never reclaimed to a new worker; expired `stopping` rows no longer block subsequent work or session updates while awaiting reaper settlement. Archiving an environment rejects all work endpoints with `404`. |
| Credentials & admin | Workspace API keys (work retrieve/update and client routes), environment service keys (`ma_env_...`, Bearer-only and path-scoped to one environment's work list/poll/stats/ack/heartbeat/stop), claim-bound session tokens (`ma_st_...`, allowed on worker-reachable session routes, attached files/declared skills/attached memory stores, and own heartbeat/stop), and `/v1/runtide/admin/**` management routes with CLI wrappers. Session tokens are fenced inside write transactions and streams; archiving/terminating a session stops work and revokes tokens. |
| Server harness | Pluggable Lane A `HarnessDriver` contract and `HarnessRegistry` (ADR 0036) with built-in `native@1` driver (`subagents: true`, ADR 0045) plus `/v1/runtide/admin/harnesses`, `/v1/runtide/admin/workspaces/harness`, and `/v1/runtide/admin/agents/{agent_id}/harness` management endpoints (zero intrusion on `/v1/agents`). `HarnessRegistry::register` enforces descriptor identity and Lane A `server_loop` invariants; agent creation, update, and Admin harness binding validate `HarnessCapabilities` atomically inside `FOR UPDATE` / `FOR KEY SHARE` transactions; `HarnessRuntime` builds the authoritative `ToolCatalog` itself (drivers never supply tool policies), guards driver steps with a bounded outer timeout, and enforces `validate_session_execution` fail-closed at runtime (including rejecting `multiagent` execution when `subagents` is `false`, while preserving Anthropic `/v1/agents` CRUD storage of `multiagent`). On multiagent `native@1` sessions, coordinators delegate to pinned roster members via the server-internal `delegate_to_agent` tool (depth limit 1, bounded by `MA_MULTIAGENT_MAX_CONCURRENT_THREADS` and `MA_MULTIAGENT_MAX_THREADS_PER_SESSION`), spawning durable per-thread `session_threads` and `harness_runs` with atomic mixed-call commits, wait-state priority (`waiting_confirmation` > `waiting_custom_tool` > `waiting_worker` > `waiting_thread`), thread-scoped context projection and per-thread/aggregate status and usage accounting, targeted vs broadcast interrupts, and shared session `environment_work` lifecycle. Provides durable runs, lease-epoch fencing, recovery, tool confirmation/custom tools, `requires_action`, interrupt, retries with `retrying`/`exhausted`/`terminal` statuses, deterministic provider context/replay metadata, and SSE live `event_start`/`event_delta` preview frames. MCP servers use Streamable HTTP; active `mcp_toolset` tools are discovered and exposed as `{server}_{tool}`, permissions follow the toolset config, vault `static_bearer` and `mcp_oauth` credentials inject Bearer auth (proactively refreshing near expiry and refreshing once after a 401/403 initialize failure), and calls emit canonical `agent.mcp_tool_use`/`agent.mcp_tool_result` events. Configured `AcpBridgeDriver` drivers (`MA_ACP_HARNESSES_JSON`, ADR 0037) are standard Zed ACP v1 JSON-RPC 2.0 clients: `initialize` (integer protocolVersion 1) → `session/new` (absolute `cwd`, `mcpServers: []`) → `session/prompt` (camelCase `sessionId`, text content blocks). Stdio sessions use a full-duplex pump for forward-compatible `session/update` notifications, answer `session/request_permission` with `deny` (default) or explicit `allow_once` and return JSON-RPC `-32601` for unsupported reverse methods such as `fs/*`/`terminal/*`; normal completion sends no `session/cancel`, while cancellation sends standard camelCase `sessionId`. Default capabilities advertise only `server_loop` and `interrupt` (worker tool dispatch, custom/MCP tools, confirmation, subagents, steering, and compaction are false), so agents requiring Runtide-managed tools fail closed on admission. Production requires absolute stdio `cwd`/command plus `MA_ACP_ALLOW_STDIO_IN_PRODUCTION=true`, or public HTTPS HTTP endpoints. |
| Built-in web tools | `agent_toolset_20260401` `web_fetch` and `web_search` are validated/enabled per toolset configs and executed server-side by the harness (ADR 0044); canonical `agent.tool_use`/`agent.tool_result` events and `harness_tool_calls` family `web` (never worker-dispatched). `web_fetch` enforces SSRF/DNS pinning, redirect, timeout, size, and text content-type limits; `web_search` uses the configured Tavily-compatible backend and fails closed when unconfigured. |
| Reference worker | `ma-worker` official-protocol worker: poll/ack/heartbeat/stop, claim-bound session token, resumable session event stream, per-thread `SessionToolState` scheduling (unconfirmed `always_ask` calls block only their own thread), optional `session_thread_id` echo on `user.tool_result`, deterministic `user.tool_result` submission, hydration of attached files, deduplicated union of coordinator and resolved multiagent roster custom skills (failing closed on version/directory conflicts; unmodified official SDK/CLI workers hydrate only top-level `session.agent.skills`), memory stores, and `github_repository` clones, read-write memory write-back with CAS preconditions, and sandbox tools (bash with process-group timeout/cancellation, read/write/edit/glob/grep with path confinement). Production uses the container sandbox provider or the Kubernetes Pod sandbox provider (ADR 0043): each claimed work item runs a persistent session container/Pod reused across `bash` tool calls with CPU/memory/PID/disk limits, read-only mounts, and either `none` egress (default, no network) or, for the container provider only, `proxied` egress (per-session internal network with DNS pinned to `127.0.0.1` plus a fixed-port per-session host-side HTTP(S) proxy listener), driven through the Docker API (`bollard`) for the default `docker` runtime and through the runtime CLI for `podman` or absolute-path runtimes. In `proxied` mode the proxy intercepts TLS with an ephemeral per-session CA whose public certificate is mounted read-only via `SSL_CERT_FILE`/`GIT_SSL_CAINFO`, enforces the exact host/port allowlist with strict DNS/global-IP checks and pinned addresses, rejects ambiguous request paths and chunked trailers, strips hop-by-hop and client credential headers, and injects host-side credentials resolved from the existing session Git credential endpoint only after destination and SNI/Host validation; redirects are not followed and non-HTTP egress is blocked. Docker internal networking still exposes the host bridge gateway, so `proxied` mode requires the deployment-enforced host/network firewall prerequisite in [ADR 0042](adr/0042-proxied-egress-host-firewall-prerequisite.md), a fixed proxy port (`MA_SANDBOX_CONTAINER_EGRESS_PROXY_PORT`, default `3128`), and `MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED=true`; worker startup and Helm rendering fail closed without them. Containers carry `runtide.managed`, `runtide.worker_id`, `runtide.work_id`, and `runtide.claim_generation` labels, reuse only an exact active claim, and are reconciled/reclaimed on startup, idle timeout, quota, work completion, stop, lease loss, and shutdown; timeouts/cancellation kill only the in-container process tree; the local subprocess sandbox stays development-only. |
| Deployments | Create/list/get/update/archive/pause/unpause/run deployments and list/get deployment runs. Strict wire validation (including cron expression/IANA timezone and reject-unknown-fields), synchronous manual run session creation, encrypted deployment GitHub resource tokens, workspace RLS, and a restart-safe background scheduler with per-occurrence dedupe, deterministic 0-29s jitter, stale-run sweep, and auto-pause on fatal scheduled failures. |
| Models | Read-only `GET /v1/models` and `GET /v1/models/{model_id}` proxy the configured Anthropic-compatible provider, forwarding cursor/limit/`beta=true` parameters and returning the provider's cursor envelope unchanged. |
| Dreams | Create/list/get/cancel/archive persisted dreams (`pending`, `running`, `completed`, `failed`, `canceled`) with strict input/model/instruction validation, `memory_store` and `sessions` reference checks, workspace RLS, and audit records. Creation stores a `pending` dream with empty outputs and zero usage; cancel is idempotent for `canceled` and rejects terminal dreams; archive requires a terminal status. Dream execution is not performed by a background worker in this repository. |
| Tunnels and certificates | Control-plane resources and credentials only: tunnel create/list/get/archive, reveal/rotate connector token, and certificate create/list/get/archive. Connector tokens are encrypted at rest with the workspace DEK and AAD and returned only by reveal/rotate with `Cache-Control: no-store`; rotation audit records the optional reason. CA certificates must be a single PEM X.509 certificate without private-key material; the server stores the DER SHA-256 fingerprint and expiry, enforces at most two non-archived certificates, and archiving a tunnel archives its certificates. No tunnel data-plane or connector runtime is implemented: generated `t-*.tunnels...` domain values are stored identifiers and do not route MCP traffic. |
| User profiles | Create/list/get/update profiles and create enrollment URLs. Relationships are `external`, `resold` (requires `name`), or `internal`; metadata enforces 16 pairs/64-character keys/512-character values on create and merge-patch update. Enrollment URLs use a 256-bit random token stored only as SHA-256, expire after 24 hours, are built from `MA_SERVER_BASE_URL` under `/user-profiles/enrollment/{token}`, and return `Cache-Control: no-store`. |
| Legacy completions | `POST /v1/complete` validates the pinned legacy completion request shape (`model`, `prompt`, `max_tokens_to_sample`, sampling parameters, metadata, optional `stream: false`) and proxies the configured provider's `/v1/complete` endpoint. Streaming and invalid/unknown fields return `400`. |
| Operations & enterprise | Structured JSON/text logs with sensitive-field redaction, Prometheus `/metrics`, optional OTLP/HTTP request-span export, per-workspace rate limits, active-session quotas, token usage/cost ledger and budget enforcement, OIDC/JWT auth, RBAC roles, principals and service accounts, audit-log query routes, and forced PostgreSQL RLS under non-owner application roles. Pre-authentication per-TCP-peer-IP rate limiting for `/v1/**` routes (`/healthz`, `/readyz`, `/metrics` exempt; bounded per-entry bucket eviction; buckets are per server replica and ignore `X-Forwarded-For`) and a global concurrent-auth budget run before credential extraction (`MA_AUTH_RATE_LIMIT_PER_MINUTE`, `MA_AUTH_MAX_CONCURRENT`). |
| Request pipeline | Route-specific `anthropic-beta` validation: `managed-agents-2026-04-01` on Managed Agents routes; `managed-agents-2026-04-01` or `agent-memory-2026-07-22` on memory-store routes; `mcp-tunnels-2026-06-22` required on tunnel routes; `dreaming-2026-04-21` or `managed-agents-2026-04-01` on dream routes; optional on Files, Skills, Models, User profiles, and Complete for the official SDK defaults. `anthropic-version` validation (`2023-06-01`/`2026-10-21`), body size cap, route-family credential dispatch, `anthropic-workspace-id` binding, `Idempotency-Key` replay/conflict handling, and centralized `Cache-Control: no-store` / `Pragma: no-cache` on `/v1` responses. |
| Probes | `GET /healthz`, `GET /readyz` (database ping + full migration set, order, and checksum check). |

Not implemented: only the 8 `v1/messages` operations remain outside the implemented surface (see
[`docs/roadmap.md`](roadmap.md) and `python3 scripts/check-spec-surface.py`); OpenAI Agents API
compatibility is a separate decision. The `production` deployment profile is accepted when Vault
Transit KMS + S3 blobs (server) and the container sandbox + https server URL (worker) are
configured, with https required for the server public base URL, OIDC issuer/JWKS, Vault, S3,
OTLP, and `MA_WEB_SEARCH_ENDPOINT` endpoints; the local KMS, local blob directory, and local subprocess sandbox remain
development-only. The `production` profile also requires a separate privileged
`MA_DATABASE_BACKGROUND_URL` and rejects `MA_AUTO_MIGRATE=true`.

## Release checks

Tag pushes matching `v*` run the full CI workflow plus a `release-check` job that verifies the tag
matches the workspace version in `Cargo.toml` and that the required release documents exist and are
non-empty (`SECURITY.md`, `CHANGELOG.md`, `LICENSE`, `README.md`, `docs/compatibility.md`,
`docs/architecture.md`, `docs/release-checklist.md`, `docs/upgrade.md`, `docs/versioning.md`,
`docs/helm.md`, `charts/runtide/Chart.yaml`). A `release-gate` job requires every CI job and
`release-check` to pass, including the Tier 1 official TypeScript, Python, Go, and Java client SDK
smokes, the Tier 2 official C# (`Anthropic` 13.22.0), Ruby (`anthropic` 2.22.0), and PHP
(`anthropic-ai/sdk` 1.22.0) client SDK smokes in the `sdk-compat-tier2` matrix, the official worker
matrix (Python/TypeScript/Go `EnvironmentWorker` and `ant` CLI), the pinned OpenAPI surface and
pin consistency checks, the real MinIO/S3 integration test, and the container sandbox Docker API
end-to-end test (ADR 0032). The weekly and manually dispatched `upstream-drift` workflow runs
`scripts/check-upstream-drift.py` against live SDK registries, the latest
`anthropics/anthropic-cli` GitHub release, and a configured upstream OpenAPI URL
(`RUNTIDE_UPSTREAM_OPENAPI_URL`); missing or unreachable upstream sources fail the run, and the live
report currently shows upstream Tier 1 version drift (TypeScript, Python, Java) and the pinned
`ant` CLI release behind the latest GitHub release rather than all pins being current. The
automated tag workflow builds and publishes container images, SBOM,
checksums, and conditional signatures; `release-publish` adds development-preview release notes
for `0.x` versions and marks `0.x`/prerelease versions as GitHub pre-releases, while stable releases
receive normal release notes and no pre-release flag. The production deployment profile guards are
implemented and accept Vault/S3/container and Kubernetes sandbox topologies; operators should run
the bundled target verification scripts in [`docs/release-checklist.md`](release-checklist.md)
against their own cluster before cutting over production traffic.

## Error envelope

Every non-2xx response uses
`{"type":"error","error":{"type":"<kind>","message":"<text>"}}` with the status mapping in
`ma_api::ApiError`: `400 invalid_request_error`, `401 authentication_error`,
`403 permission_error`, `404 not_found_error`, `405 invalid_request_error`,
`409 conflict_error`, `409 memory_precondition_failed_error`, `409 memory_path_conflict_error`,
`412 conflict_error`, `413 request_too_large`, `429 rate_limit_error`, `500 api_error`,
`503 api_error`, `529 overloaded_error`. Heartbeat precondition failures include
`error.details.error_code = "heartbeat_precondition_failed"` on the `412` response.

## Contract notes

The contract references for planned surfaces and acceptance are defined by the ADRs, not by this
page:

- SSE streams support the resume extension (`?replay=1` and `Last-Event-ID: <seq>`) on session and
  thread event streams; without either, the default stream delivers only events emitted after open.
  A session event stream closes after delivering `session.status_terminated`; a stream opened for an
  already-terminated session closes after replaying any backlog.
- Acceptance matrix ([ADR 0007](adr/0007-compatibility-acceptance-and-release.md),
  [ADR 0010](adr/0010-credential-dispatch-and-idempotency.md),
  [ADR 0032](adr/0032-tier2-compatibility-and-upstream-drift.md), superseding the deferral clauses
  of [ADR 0014](adr/0014-pre-1.0-release-policy.md)): Tier 1 official SDKs (Python, TypeScript, Go,
  Java) and official worker helpers are required on every PR and release; Tier 2 official SDKs
  (C#, Ruby, PHP) run in `sdk-compat-tier2` and are required by `release-gate`; the scheduled
  upstream drift workflow reports SDK/CLI/OpenAPI drift and fails on missing/unreachable upstream
  sources.

## Known deltas

- Built-in web tools (ADR 0044): `web_fetch` and `web_search` are executed by the server harness
  (`harness_tool_calls.family = "web"`), not by workers; worker result fencing still accepts only
  `builtin` `user.tool_result` events, and workers ignore web tool names on the event stream.
  `web_fetch` returns a text block with final URL/status/content-type/truncation metadata plus the
  (possibly truncated) body; `web_search` returns canonical `search_result` blocks capped at five
  results. Tool failures are ordinary `agent.tool_result` errors (`is_error: true`) whose text is
  `web_fetch_error: <code>: <message>` or `web_search_error: <code>: <message>` using official
  error-code spellings. `web_search` requires `MA_WEB_SEARCH_ENDPOINT` (Tavily-compatible JSON
  `results` contract; optional bearer `MA_WEB_SEARCH_API_KEY`) and fails closed with `unavailable`
  when unset; production requires HTTPS and non-global destinations are rejected unless named in
  `MA_WEB_ALLOWED_HOSTS`. Managed Agents usage has no web-request counters, so none are reported.

- ACP Lane A harness behavior (ADR 0037): stdio uses a persistent multiplexed process pool with
  workspace/config-isolated keys by default (`max_processes=1`, `max_sessions_per_process=16`,
  `idle_ttl_seconds=300`); a successful turn retains a session binding and the next turn sends only
  the trailing `user.message` delta, while any abnormal finish or process loss falls back to a fresh
  `session/new` with full stateless replay. Ephemeral mode is selected with `ephemeral: true` or
  `max_sessions_per_process: 0`. Standard model propagation uses `session/set_config_option` only
  when `session/new` advertises a `Model`-category (or id `model`) select option containing the
  requested model, and degrades gracefully on `-32601` or missing options. Standard ACP
  `usage_update.used`/`size` are context-window occupancy diagnostics (`AcpContextUsage`), never
  billable `input_tokens` or usage-ledger entries. Optional `session/prompt` result `usage`
  extensions (`inputTokens`/`outputTokens` and optional cached counts) are mapped into normal
  attempt, session, and usage-ledger accounting; absent usage remains `None`.
  Observed external `tool_call`/`tool_call_update` updates are acp-scoped structured diagnostics
  (`AcpToolCallObservation`) and are never projected into canonical `agent.tool_use` /
  `agent.tool_result` events, preserving SDK event pairing and avoiding `MissingToolResult`.

- Models proxy: an upstream `404` on `GET /v1/models` is returned as `not_found_error` with
  message `model provider does not support listing models`; an upstream `404` on
  `GET /v1/models/{model_id}` remains `model not found`.
- Workspace API keys are issued by `ma-server bootstrap` or `/v1/runtide/admin/api_keys`; there is no hosted Console.
- Pagination envelopes follow per-resource upstream shapes: some lists omit `next_page`, some
  return `next_page: null`, and skills list also returns `has_more`.
- Metadata patches use shared `merge_metadata` semantics across resources: a string value
  (including an empty string) upserts the key and only `null` deletes it; omitted keys are
  preserved. This deliberately differs from the upstream environment-metadata prose that
  describes empty-string deletion.
- Session `stats.active_seconds` is currently a placeholder `0.0`; `stats.duration_seconds`
  stops at `archived_at` once archived.
- Work metadata patches accept at most 16 keys with key length ≤64 and string values ≤512 characters; `null` deletes a key.
- `mcp_oauth_validate` is probe-first: a 2xx MCP initialize probe returns `valid` without calling
  the token endpoint; 401/403 triggers refresh when configured, and transport/429/5xx/redirect
  outcomes report `unknown` with scrubbed captures. OAuth refresh persists rotated tokens through a
  database lease and CAS before use; see ADR 0030.
- Deployment schedules use a strict 5-field POSIX cron parser with IANA timezones. Archived
  deployments render `status: "active"` with `archived_at` set and empty `upcoming_runs_at`.
  Scheduled fires apply a deterministic 0-29 second per-occurrence jitter; dedupe uses the
  unjittered scheduled time. `POST /v1/deployments/{id}/run` executes synchronously and returns a
  completed or failed run with HTTP 200. Deployment params reject `budget` because it is absent from
  the pinned schema.
- `/v1/models` proxies the configured provider; its exact model catalog is whatever that provider
  returns, and an unconfigured provider returns a typed server error. `anthropic-beta` is optional
  on Models routes for official SDK compatibility.
- Dreams persist the full lifecycle shape, but no background dream-execution/synthesis worker is
  implemented: created dreams stay `pending` until canceled or archived; `running`,
  `completed`, and `failed` are accepted stored states in responses. `POST /v1/complete` proxies
  the configured provider's legacy completion endpoint and rejects streaming.
- Tunnel create ignores caller-supplied domains (the request has no domain field) and assigns a
  globally unique generated domain; revealing or rotating a token on an archived tunnel returns a
  conflict error, and archiving a tunnel also archives its certificates. Tunnel support is
  control-plane only: no connector or data-plane runtime serves MCP traffic through the generated
  `t-*.tunnels...` domains. User-profile enrollment
  URL creation stores only the token hash and expiry; there is no enrollment-token consumption
  endpoint in the pinned surface.
- Production HTTPS guards reject non-https server public base URL (`MA_SERVER_BASE_URL`, falling
  back to `MA_BASE_URL`), OIDC issuer/JWKS, Vault address, S3 endpoint, and OTLP endpoint; S3
  plaintext `http` is accepted only for loopback development endpoints. Admin CLI credentials come
  only from `MA_API_KEY`/`--api-key` (no `ANTHROPIC_*` fallback), redirects are disabled, and
  plaintext `http` is accepted only for loopback `MA_BASE_URL` values.
- OIDC subject mappings are workspace-scoped (migration `0021_oidc_principal_workspace_scope.sql`);
  an identity mapping in one workspace never blocks or resolves a login in another workspace.
- GitHub repository hydration is clone/checkout only: branch and commit checkouts are validated
  during worker hydration, and an active token is resolved through the session-token-only
  `/v1/runtide` extension. Authenticated `git push`/`fetch` from inside the sandbox after clone is
  not supported; repository URLs must use HTTPS (the development profile permits HTTP loopback for
  local fixtures).
- `read_write` memory-store write-back happens after each completed tool call and on clean session
  end or graceful work stop. A CAS/path conflict blocks further sync for that mount and is surfaced
  as a tool or final-sync error; read-only mounts reject write/edit tools but are not enforced as an
  OS-level read-only filesystem in the local sandbox.
- Memory `view=basic|full` is supported; memory get/create/update default to `full` while the
  pinned spec defaults list to `basic` and caps `full` list reads at 20. Memory list `depth` and
  memory-version `session_id`/`api_key_id`/`operation` filters are rejected with `400`.
- Skills content download returns the stored zip built from the uploaded files; files must share a
  top-level directory containing `SKILL.md`.
- Skill responses carry both the pinned-spec field names and the official TypeScript SDK aliases
  (`display_title`/`display_name`, `latest_version`/`latest_version_id`) while the pinned spec and
  SDK versions carry different names (ADR 0012).
- Cloud environments are rejected; only `self_hosted` is supported.
- Official TypeScript, Python, Go, and Java client SDK smokes, Tier 2 C#, Ruby, and PHP client SDK
  smokes, and the official Python, TypeScript, Go `EnvironmentWorker` + `ant` CLI worker smokes run
  in CI against a local mock model provider, along with the pinned OpenAPI surface and
  dependency/image pin checks (`make spec-check`) and a real MinIO/S3 integration test against the
  MinIO digest pinned in `spec/pins.md`; `v*` tag pushes run the release checks above. The weekly
  and manually dispatched upstream drift workflow reports live SDK/CLI/OpenAPI drift (ADR 0032);
  the live report currently shows upstream Tier 1 version drift (TypeScript, Python, Java) and the
  pinned `ant` CLI release behind the latest GitHub release, so pins are not claimed current.
- The local subprocess sandbox and local KMS implementation are development-only; the `production`
  deployment profile requires Vault Transit KMS + S3 blobs on the server and `container` or
  `kubernetes` sandbox + an https server URL on the worker, and rejects local providers. The `ma-worker` local sandbox
  confines built-in file tools with descriptor-relative no-follow walks (symlink and path-swap
  escapes are rejected) and executes `bash` with process-group timeouts, but it is not a hardened
  OS sandbox (`LocalProcess` isolation, no read-only mount, resource-limit, or egress enforcement).
  The container provider runs one persistent session container per claimed work item and reuses
  it across `bash` tool calls; containers carry `runtide.managed`, `runtide.worker_id`,
  `runtide.work_id`, and `runtide.claim_generation` labels and are reused only for an exact active
  claim (stale generations are removed, never adopted). Containers run with CPU/memory/PID limits,
  a runtime storage quota (`--storage-opt size=<disk_mb>m`, failing closed if the runtime rejects
  it), read-only mounts, and `none` egress by default (file tools keep the confined host-side
  workspace that is bind-mounted into the container). `proxied` egress adds a per-session internal
  network with DNS pinned to `127.0.0.1`, a host-side ephemeral-CA credential-injecting HTTP(S)
  proxy bound to the network gateway at a fixed port, exact allowlist/SSRF/path checks, and the
  ADR 0042 host firewall acknowledgement; real upstream credentials stay host-side. Tool commands
  execute through `docker exec` or the Docker
  API exec endpoint; timeout or cancellation terminates only the in-container process tree and
  keeps the healthy container, while work completion, stop, lease loss, idle reclamation,
  per-worker container caps, and worker shutdown force-remove containers within the bounded
  cleanup timeout. Startup reconciliation removes only this worker's stale labeled containers and
  leaves foreign or unmanaged containers untouched; runtime-unavailable admission and
  reconciliation fail closed with no local-sandbox or unproxied fallback. Registered read-only
  resources are copied to a sealed mirror outside the writable workdir and bind-mounted `ro`, so
  the writable workspace bind never contains sealed inodes. For the default `docker` runtime,
  commands go through the Docker daemon HTTP API via `bollard`, so the worker host needs a
  reachable Docker socket and no CLI; `podman` and absolute-path runtimes invoke that runtime CLI.
  Its capability report and conformance tests cover path confinement, cancellation, persistent
  reuse, orphan/idle/quota cleanup, resource limits, and egress denial. Session containers are
  owned by the worker identity (`MA_WORKER_ID` / `--worker-id`; `--worker-id` wins over env).
  Concurrent live workers must use distinct identities; a stable identity reused by a restarted
  worker lets startup reconciliation remove that worker's stale labeled containers, whereas the
  default random per-process identity (used when unset) is unique live but cannot reconcile
  containers left by a crashed previous process. The Helm chart defaults `MA_WORKER_ID` to the
  pod name via the Downward API and rejects a fixed `worker.workerId` when multiple live replicas
  could share it. Production operators must provide a reachable Docker daemon socket or the
  configured runtime as described in `docs/helm.md`.
  The Kubernetes Pod sandbox provider (`MA_SANDBOX_PROVIDER=kubernetes`) runs one persistent Pod
  per claimed work item in a dedicated namespace with the same claim labels, reuse, orphan/idle/
  quota cleanup, and bounded removal, executing `bash` through the Kubernetes `pods/exec`
  subresource and mounting only that sandbox's workdir and sealed read-only mirrors by `subPath`
  from a shared PVC or node `hostPath` volume. Pods run as the worker workdir UID/GID with a
  read-only root filesystem, capabilities dropped, `allowPrivilegeEscalation: false`,
  `seccompProfile: RuntimeDefault`, no ServiceAccount token or service links, and a fixed
  environment; each Pod has a matching deny-all `NetworkPolicy`. The provider supports `none`
  egress only (`proxied` is rejected fail-closed), reads the worker ServiceAccount token per
  request from a mounted file, and requires the ADR 0043 deployment acknowledgement for per-Pod
  PID/disk quota and NetworkPolicy enforcement. Offline conformance tests cover the contract,
  lifecycle, Pod/NetworkPolicy hardening, exec framing, timeout/cancellation, and fail-closed
  paths against a fake runtime and local HTTP/WebSocket API double; live target-cluster validation
  (including CNI NetworkPolicy denial and PID/disk quota enforcement) remains the ignored manual
  gate and is not claimed as passed here.
- Workspace-owned tables enforce `workspace_id` and composite parent-child foreign keys via
  migration `0011_workspace_referential_integrity.sql`; legacy rows are accepted through `NOT VALID`
  constraints while new writes are checked. Migrations `0014_rls_and_identity.sql` and
  `0015_operations.sql` enable and force PostgreSQL row-level security on workspace-owned tables
  using `app.workspace_id` set by the server pool hooks. Production deployments must use a
  non-owner, non-BYPASSRLS database role for `MA_DATABASE_URL`; background workers use
  `MA_DATABASE_BACKGROUND_URL` (or the primary URL in development) and must run with a
  privileged/BYPASSRLS role for cross-workspace sweeps. Workspace filters remain required in
  application queries as defense in depth. Deleting a mounted file or memory store clears the
  attachment's parent reference and leaves the resource row so hydration reports the missing mount,
  and deleting an environment referenced by a session returns `409`.
