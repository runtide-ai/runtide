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
| Agents | Create, list, get, update (immutable versions), archive, list versions. Strict `version` check on update. `multiagent_20261001` configurations (ADR 0072) are validated, defaulted, merged layer by layer on update (omitted preserves, explicit `null` resets or clears, arrays replace wholesale), and resolved to versioned agent references in `subagents.predefined_agents`; resolution locks referenced agent rows in deterministic order, rejects missing/archived/nested/duplicate members, rejects legacy `coordinator`, and enforces strict fail-closed gates for `workflows` (must be `{"type": "disabled"}`; omitted/`null`/`enabled` on create or `null`/`enabled` on update return `400`) and `advisor` (defaults to `disabled`; `enabled` returns `400`). Historical legacy `coordinator` agent versions stay readable on `GET /v1/agents*` and fail closed on session creation or any update that omits `multiagent` (must replace with `multiagent_20261001` or `null`). Agent `model` accepts a bare id or `{id, effort, speed}`; `effort` (`low`, `medium`, `high`, `xhigh`, `max`) accepts a bare level string or `{"type": level}` and normalizes to the object form, and `speed` accepts `standard` or `fast`; `native@1` provider calls (including outcome judge and compaction) forward stored options to Anthropic Messages (`output_config.effort` and `speed`), while absent options leave the request unchanged (see Known deltas). Tool configuration strictly rejects duplicate `agent_toolset_20260401`/`mcp_toolset` entries (including duplicate `mcp_server_name`), duplicate custom names or toolset config names, custom names colliding with the eight built-in tools or reserved orchestration tools (`list_agents`, `send_to_agent`, `spawn_inline_agent`), MCP configs whose raw or `{server}_{tool}` flattened name equals any reserved orchestration tool, and custom names outside `[A-Za-z0-9_-]{1,128}` with `400 invalid_request_error` on agent create/update and session overrides/updates; harness snapshot admission validates the same snapshot-decidable collisions fail-closed before catalog construction. |
| Environments | Create, list, get, update, delete, archive. Only `config.type = self_hosted` is accepted; `cloud` returns `400`. |
| Files | Multipart upload (`file`), list, metadata, content download, delete. Contents stored via `BlobStore`. |
| Memory stores | Store CRUD + archive; memories CRUD with `content_sha256` precondition and path-conflict errors; memory versions list/get/redact. |
| Skills | Create/list/get/delete skills; version create/list/get/delete; version content returns a zip bundle. Only custom skills are stored: list accepts `source=custom` (workspace skills) and `source=anthropic` (always an empty collection with `has_more: false` and `next_page: null`, without querying storage), rejects other `source` values with `400 invalid_request_error`, and normalizes/validates pagination parameters for every accepted source (`limit` is clamped to 1..=100, malformed `page` cursors return `400`). Multipart `files`/`files[]` must share a top-level directory containing `SKILL.md`; `display_title` and the SDK alias `display_name` are accepted, and skill responses expose both (`display_title`/`display_name`, `latest_version`/`latest_version_id`). |
| Vaults and credentials | Vault CRUD + archive; credential CRUD + archive; `mcp_oauth_validate` performs a guarded live MCP `initialize` probe and refreshes on 401/403 when refresh metadata exists, returning probe/refresh diagnostics with redacted captures. OAuth refreshes use a database single-flight lease and CAS persistence of rotated tokens. Secret values are encrypted at rest with workspace DEKs wrapped by versioned KMS envelopes (LocalKms development or Vault Transit in production) and never returned. |
| Sessions | Create/list/get/update/delete/archive with title/metadata patches, pinned agent snapshot, initial events/resources, optional `deployment_id` and list filter, revision tracking, and status lifecycle driven by `SessionStatus`. UpdateSession emits one `session.updated` event atomically with any actual change to `title`, `metadata`, or agent `tools`/`mcp_servers`: the payload carries only changed fields (`title` including explicit `null`, non-empty full `metadata`, and the full materialized `agent` snapshot when tools or MCP servers change), while no-op, rejected, unauthorized, conflicting, and archived-session updates emit no event and append no outbox row. A `multiagent_20261001` snapshot's resolved `subagents.predefined_agents` is re-resolved at session creation into full `SessionThreadAgent` definitions (including `agent_with_overrides` for `self`); legacy `coordinator` snapshots, unresolved rosters, missing/archived/nested members, conflicting roster skill versions, reserved orchestration (`list_agents`, `send_to_agent`, `spawn_inline_agent`) custom or MCP tool collisions, and mixed-harness rosters fail closed. Session creation requires a driver declaring `subagents: true` (`native@1` supports multiagent execution; ACP and other drivers declaring `subagents: false` remain fail-closed). Session responses include `stats.duration_seconds` (elapsed from creation to `archived_at` once archived, otherwise now) and `stats.active_seconds`, which accumulates only time in `running` status—`idle`, `requires_action`, `rescheduling`, and terminated intervals are excluded. Multiagent sessions count the session-level union of thread-running intervals once rather than summing per-thread active time; archiving closes a running interval without changing `status`, and archive or termination freezes the value. Sessions created before migration `0050_session_active_seconds.sql` start at `0.0` with no historical backfill. |
| Session events & SSE | Append-only log with per-session `seq`, sendable-event validation, per-thread and session settle-only gates, per-event idempotency (`id` or `Idempotency-Key`), cursor list filters, and SSE streams (`event:`/`id: <seq>`/`data:`) with `Last-Event-ID` and `?replay=1` resume extensions. Primary/session reads and SSE project rows with `primary_visible = true`, injecting `session_thread_id` on cross-posted child tool-use events while omitting it on child thread streams. `user.tool_confirmation`, `user.tool_result`, and `user.custom_tool_result` accept an optional `session_thread_id` and route by `harness_tool_calls.thread_id` when omitted (matching official write-side SDK schemas and unmodified workers), populating `session_thread_id` on read projections and primary visibility for child settle events. Multi-instance wakeups use Postgres `LISTEN/NOTIFY` with a polling fallback. Native context compaction appends server-generated `agent.thread_context_compacted` checkpoints (ADR 0039) that list and SSE streams render with only the official `type`, `id`, and `processed_at` fields. `session.updated` events are stored on the primary thread, visible in session and primary-thread list/replay, mirrored to `event_outbox`, and delivered over live SSE with the event type and sequence id. Deleting a session hard-deletes the session cascade and records one strict `session.deleted` sentinel (`type`, `id`, `processed_at`; no other fields) that is merged into live session and thread stream reads (never client-sendable, not stored in `session_events` or `event_outbox`); active session and thread SSE streams deliver buffered events, then the canonical `session.deleted` frame, and close. Event listing and stream reconnects after deletion (default, `?replay=1`, and `Last-Event-ID`) still return `404 not_found_error`. |
| Outcome evaluation | `user.define_outcome` is actionable and wakes the primary harness run (initial events included). At the primary end-of-turn the server harness runs the rubric judge in the same claimed run while the session stays `running`, emitting strict `span.outcome_evaluation_start` → one immediate `span.outcome_evaluation_ongoing` → `span.outcome_evaluation_end` events with the agent snapshot model, canonical redacted primary-visible evidence (including cross-posted child clues), 50k-character evidence budget, incomplete/failed-evidence non-satisfaction, retry/usage merging, and workspace-scoped file rubric resolution. `sessions.outcome_evaluations` is projected in the same transaction as canonical events (`pending` after definition, `running` when a primary model request starts while the active outcome is `pending`/`needs_revision`, `evaluating` on start/ongoing spans, then the end verdict; terminal `satisfied`/`max_iterations_reached`/`failed`/`interrupted` set `completed_at`, `needs_revision` stays non-terminal), `max_iterations` defaults to 3 and clamps to 20, and `needs_revision` injects a server-written `<outcome_feedback iteration="N">...</outcome_feedback>` `user.message` before the revision turn. New client `user.message` or `user.interrupt` before a start span supersedes the active outcome without a span; `user.interrupt` leaves the old aggregate row at its last value while a non-feedback `user.message` (or a newer `user.define_outcome` for older rows) converges non-terminal aggregate rows to terminal `interrupted`. Judge usage is recorded in `usage_ledger` under a deterministic synthetic `attempt_id` and on the end span; `sessions.usage`/thread usage keep aggregating harness model attempts only. Workspace budget exhaustion stops evaluation/revision with idle `budget_reached`; primary interrupts before start emit no span and during judging emit `interrupted` with accumulated usage. Execution loss during evaluation does not write an `interrupted` end or complete the run: the recovered primary run re-enters evaluation with a new start/ongoing cycle and normal verdict, while an explicit pending `user.interrupt` closes the newest lost start as terminal `interrupted` with zero usage (ADR 0047, ADR 0063). Failed, timed-out, and interrupted model attempts retain provider-reported usage once per attempt in the attempt row, `span.model_request_end`, session usage, and ledger (ADR 0063). A superseded outcome emits no end span, but its non-terminal `outcome_evaluations` row converges to terminal `interrupted` (explanation `outcome evaluation superseded by newer user input`, `completed_at` at the superseding `user.message`/`user.define_outcome`) so it is not left open; a new `user.define_outcome` converges prior rows but keeps the new row pending. |
| Session threads | List (primary first, then children in ascending `spawn_seq` with opaque cursor pagination), get, archive (child threads only—cancelling active runs, emitting `session.thread_status_terminated`, freezing stats, waking waiting parents, and rejecting primary-thread archive with `409`), thread event listing, and thread SSE stream. Primary and child thread responses carry `workflow_run_id` (`null` while dynamic workflows are disabled), `agent` union (`agent` or `inline` without `id`/`version`/`multiagent`), live `status`, `usage` (null until the first idle transition), and `stats` (null until the first status transition); `stats.startup_seconds` is the elapsed time from thread creation to the primary thread's first `running` transition and `0` for child threads, which start immediately, while archived or terminated child stats freeze `duration_seconds` and `active_seconds`. Archiving or terminating a session cancels active runs and terminates every non-terminated child thread—including idle and `requires_action` children—emitting one `session.thread_status_terminated` per child; archived children are already terminated and receive no second event. |
| Session resources | Attach/list/get/update/delete `file`, `memory_store`, and `github_repository` resources; GitHub tokens are encrypted at rest and never returned. The worker-only `POST /v1/runtide/session-resources/{resource_id}/git-credential` extension returns one active resource credential to the claiming session token with `Cache-Control: no-store`. |
| Environment work | List, long-poll (`block_ms`, `reclaim_older_than_ms` default 5000), stats, retrieve/update metadata, ack, heartbeat with optimistic `expected_last_heartbeat`, and graceful/forced stop over `queued → starting → active → stopping → stopped`. `FOR UPDATE SKIP LOCKED` claims; poll-only base64url JSON `secret` carrying `sessions_token` plus an internal `claim_generation` hint (opaque payload; public Work shape unchanged, ADR 0055); claim generation rotation fences stale tokens with `412`. Abandoned `stopping` work is finalized to `stopped` by the background maintenance reaper (5-second cadence) after a 300s grace period and is never reclaimed to a new worker; expired `stopping` rows no longer block subsequent work or session updates while awaiting reaper settlement. Archiving an environment rejects all work endpoints with `404`. Read-only admin visibility is available at `GET /v1/runtide/admin/environments/{id}/work` and `GET .../work/stats` for workspace admin credentials: list pagination/limit matches the worker list, stats use the existing `work_queue_stats` shape, and neither response exposes the poll-only `secret`; worker poll/ack/heartbeat/stop remain environment-service-key (or claim-bound session-token for heartbeat/stop) only. |
| Credentials & admin | Workspace API keys (work retrieve/update and client routes), environment service keys (`ma_env_...`, Bearer-only and path-scoped to one environment's work list/poll/stats/ack/heartbeat/stop), claim-bound session tokens (`ma_st_...`, allowed on worker-reachable session routes, attached files/declared skills/attached memory stores, and own heartbeat/stop), and canonical `/v1/runtide/admin/**` management routes with CLI wrappers (contract in [`admin-api.md`](admin-api.md); the current workspace is implicit with no `{workspace_id}` paths and removed aliases return `404`/`405`). Workspace admin credentials can also read environment work lists and queue stats through `/v1/runtide/admin/environments/{id}/work` and `/work/stats` (read-only, without worker secrets or poll/ack/heartbeat/stop control). Session tokens are fenced inside write transactions and streams; archiving/terminating a session stops work and revokes tokens. |
| Server harness | Pluggable Lane A `HarnessDriver` contract and `HarnessRegistry` (ADR 0036) with built-in `native@1` driver (`subagents: true`, ADR 0045) plus `/v1/runtide/admin/harnesses`, `/v1/runtide/admin/workspaces/harness`, and `/v1/runtide/admin/agents/{agent_id}/harness` management endpoints (zero intrusion on `/v1/agents`). `HarnessRegistry::register` enforces descriptor identity and Lane A `server_loop` invariants and rejects duplicate `(id, version)` registrations; agent creation, update, and Admin harness binding validate `HarnessCapabilities` atomically inside `FOR UPDATE` / `FOR KEY SHARE` transactions; `HarnessRuntime` builds the authoritative `ToolCatalog` itself (drivers never supply tool policies), guards driver steps with a bounded outer timeout, and enforces `validate_session_execution` fail-closed at runtime (including rejecting `multiagent` execution when `subagents` is `false`, while preserving Anthropic `/v1/agents` CRUD storage of `multiagent`). On `multiagent_20261001` `native@1` sessions with `subagents` enabled (ADR 0072), primary threads receive the server-internal `list_agents` (synchronous, bounded to 100 threads / 64 KiB JSON), `send_to_agent` (predefined `agent_id` spawn or existing idle child `session_thread_id` follow-up resume, with round-scoped settlement and bounded JSON results), and—when `inline_agents` is enabled—`spawn_inline_agent` (creating `type: "inline"` child threads inheriting primary model/system/tools/MCP/skills/execution_identity) tools (depth limit 1, bounded by `MA_MULTIAGENT_MAX_CONCURRENT_THREADS` and `MA_MULTIAGENT_MAX_THREADS_PER_SESSION`, with `Resume` counting only against concurrent threads), while `subagents: disabled` sessions run single-thread without orchestration tools. Child `web_fetch`/`web_search` calls enforce layered host-level domain allow/block filters against the primary agent snapshot. Harness admission validates `session.agent_snapshot` for both primary and child runs plus child `ThreadAgent` shape, failing closed on legacy/malformed snapshots. Spawning/resuming uses durable per-thread `session_threads` and `harness_runs` with atomic mixed-call commits, wait-state priority (`waiting_confirmation` > `waiting_custom_tool` > `waiting_worker` > `waiting_thread`), thread-scoped context projection and per-thread/aggregate status and usage accounting, targeted vs broadcast interrupts, and shared session `environment_work` lifecycle. Provides durable runs, lease-epoch fencing, recovery, tool confirmation/custom tools, `requires_action`, interrupt (including waking idle `requires_action` turns to close open calls and settle idle `end_turn`, while normal-idle interrupts are no-ops), retries with `retrying`/`exhausted`/`terminal` statuses, deterministic provider context/replay metadata, and SSE live `event_start`/`event_delta` preview frames. For `native@1`, each step's system prompt appends a deterministic `<available_skills>` catalog for the executing thread's own declared custom skills, resolved per thread to name, description, and the worker-aligned `skills/<sanitized-directory>/SKILL.md` location (built-in/unresolvable/conflicting entries skipped, descriptions normalized, XML-escaped, and bounded to 1024 characters, sorted by name/location/description, with no empty section); ACP drivers keep their own context assembly and receive no injected skills catalog. MCP servers use Streamable HTTP; active `mcp_toolset` tools are discovered and exposed as `{server}_{tool}`, permissions follow the toolset config, vault `static_bearer` and `mcp_oauth` credentials inject Bearer auth (proactively refreshing near expiry and refreshing once after a 401/403 initialize failure), and calls emit canonical `agent.mcp_tool_use`/`agent.mcp_tool_result` events. MCP tool discovery uses explicit paginated `tools/list` under one overall deadline and fails closed on deployment-configured limits (`MA_MCP_DISCOVERY_TIMEOUT_SECONDS=30`, `MA_MCP_MAX_LIST_PAGES=64`, `MA_MCP_MAX_TOOLS=2048`, `MA_MCP_MAX_CURSOR_BYTES=65536`, `MA_MCP_MAX_TOOL_NAME_BYTES=256`, `MA_MCP_MAX_TOOL_SCHEMA_BYTES=65536`, `MA_MCP_MAX_CATALOG_BYTES=4194304`, `MA_MCP_MAX_PAGE_RESPONSE_BYTES=8388608`, `MA_MCP_MAX_DESCRIPTION_CHARS=2048`); successful discovery is cached in memory per workspace, canonical server URL, credential binding, and token fingerprint for `MA_MCP_LIST_CACHE_TTL_SECONDS=60` (`0` disables caching), with global LRU caps `MA_MCP_LIST_CACHE_MAX_BYTES=67108864` and `MA_MCP_LIST_CACHE_MAX_ENTRIES=256`; failed discovery is not cached, entries expire or invalidate on authentication failure and credential refresh/rotation, and the cache does not subscribe to `tools/list_changed`; raw JSON/SSE pages are capped before parsing at `max(MA_MCP_MAX_PAGE_RESPONSE_BYTES, 2 * MA_MCP_MAX_CATALOG_BYTES)`, descriptions strip Unicode tag and invisible control characters, normalize whitespace, and truncate by Unicode scalar value, and overlong tool names are rejected rather than renamed. Discovery violations return no partial catalog and surface `mcp_connection_failed_error` with the server name, limit name, and observed value or cap. Configured `AcpBridgeDriver` drivers (`MA_ACP_HARNESSES_JSON`, ADR 0037) are standard Zed ACP v1 JSON-RPC 2.0 clients: `initialize` (integer protocolVersion 1) → `session/new` (absolute `cwd`, `mcpServers: []`) → `session/prompt` (camelCase `sessionId`, text content blocks). Stdio sessions use a full-duplex pump for forward-compatible `session/update` notifications, answer `session/request_permission` with `deny` (default) or explicit `allow_once` and return JSON-RPC `-32601` for unsupported reverse methods such as `fs/*`/`terminal/*`; normal completion sends no `session/cancel`, while cancellation sends standard camelCase `sessionId`. Default capabilities advertise only `server_loop` and `interrupt` (worker tool dispatch, custom/MCP tools, confirmation, subagents, steering, and compaction are false), so agents requiring Runtide-managed tools fail closed on admission. Production requires absolute stdio `cwd`/command plus `MA_ACP_ALLOW_STDIO_IN_PRODUCTION=true`, or public HTTPS HTTP endpoints. |
| Built-in web tools | `agent_toolset_20260401` `web_fetch` and `web_search` are validated/enabled per toolset configs and executed server-side by the harness (ADR 0044); canonical `agent.tool_use`/`agent.tool_result` events and `harness_tool_calls` family `web` (never worker-dispatched). `web_fetch` enforces SSRF/DNS pinning, redirect, timeout, size, and text content-type limits; `web_search` uses the configured Tavily-compatible backend and fails closed when unconfigured. |
| Reference worker | `ma-worker` official-protocol worker: poll/ack/heartbeat/stop, claim-bound session token, resumable session event stream, per-thread `SessionToolState` scheduling (unconfirmed `always_ask` calls block only their own thread), optional `session_thread_id` echo on `user.tool_result`, deterministic `user.tool_result` submission with bounded best-effort stop-time result flush (ADR 0055), reclaim replay suppression of unsettled calls from earlier claim generations (ADR 0055), hydration of attached files, deduplicated union of primary agent and resolved `multiagent_20261001` predefined roster custom skills (custom-only hydration: `type: anthropic` entries are skipped with a debug log carrying only `skill_id` and never fetched, malformed entries without `skill_id` are skipped, and version/directory conflicts fail closed; unmodified official SDK/CLI workers hydrate only top-level `session.agent.skills`), memory stores, and `github_repository` clones, read-write memory write-back with CAS preconditions, and sandbox tools (bash in a persistent per-claim shell with cwd/env/background-job state across calls, per-call timeout/cancellation, `restart`, and Gone-until-restart semantics per ADR 0050; read/write/edit/glob/grep with path confinement and newest-first glob ordering). Production uses the container sandbox provider or the Kubernetes Pod sandbox provider (ADR 0043): each claimed work item runs a persistent session container/Pod reused across `bash` tool calls, with the persistent shell bounded to that claim with CPU/memory/PID/disk limits, read-only mounts, and either `none` egress (default, no network) or, for the container provider only, `proxied` egress (per-session internal network with DNS pinned to `127.0.0.1` plus a fixed-port per-session host-side HTTP(S) proxy listener), driven through the Docker API (`bollard`) for the default `docker` runtime and through the runtime CLI for `podman` or absolute-path runtimes. In `proxied` mode the proxy intercepts TLS with an ephemeral per-session CA whose public certificate is mounted read-only at `/run/runtide/ca.pem` and exposed through the standard CA trust variables `SSL_CERT_FILE`, `GIT_SSL_CAINFO`, `NODE_EXTRA_CA_CERTS`, `REQUESTS_CA_BUNDLE`, `CURL_CA_BUNDLE`, and `PIP_CERT` (system trust store unchanged; ADR 0051), enforces the exact host/port allowlist with strict DNS/global-IP checks and pinned addresses, rejects ambiguous request paths and chunked trailers, strips hop-by-hop and client credential headers, and injects host-side credentials resolved from the existing session Git credential endpoint only after destination and SNI/Host validation; redirects are not followed and non-HTTP egress is blocked. Docker internal networking still exposes the host bridge gateway, so `proxied` mode requires the deployment-enforced host/network firewall prerequisite in [ADR 0042](adr/0042-proxied-egress-host-firewall-prerequisite.md), a fixed proxy port (`MA_SANDBOX_CONTAINER_EGRESS_PROXY_PORT`, default `3128`), and `MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED=true`; worker startup and Helm rendering fail closed without them. Containers carry `runtide.managed`, `runtide.worker_id`, `runtide.work_id`, and `runtide.claim_generation` labels, reuse only an exact active claim, and are reconciled/reclaimed on startup, idle timeout, quota, work completion, stop, lease loss, and shutdown; timeouts/cancellation/exit/transport loss kill the persistent shell and its background jobs while keeping the healthy container/Pod, and further calls are refused until `restart: true`; claim cleanup kills the shell; the local subprocess sandbox stays development-only. |
| Deployments | Create/list/get/update/archive/pause/unpause/run deployments and list/get deployment runs. Strict wire validation (including cron expression/IANA timezone and reject-unknown-fields), synchronous manual run session creation (the run session inherits the deployment's owner pair and recorded creator), encrypted deployment GitHub resource tokens, workspace RLS, and a restart-safe background scheduler with bounded oldest-first catch-up (at most 20 occurrences per deployment per tick), per-occurrence dedupe, deterministic 0-29s jitter, stale-run sweep, and auto-pause on fatal scheduled failures. |
| Models | Read-only `GET /v1/models` and `GET /v1/models/{model_id}` serve the configured provider profiles (ADR 0057, including its catalog discovery amendment; `MA_MODEL_PROVIDERS_JSON` or legacy Anthropic configuration) with the pinned envelope and `ModelInfo` shape. Optional profile `catalog` blocks (`protocol`, inherited `base_url`/`api_key`/`api_key_env`/`list_models`, openai-compatible `path`) decouple discovery from the inference protocol. Anthropic catalog profiles forward cursor/limit/`beta=true` and return native envelopes unchanged when listing is enabled; OpenAI-compatible catalog profiles query `<base>/v1/models` then `<base>/models` (or an explicit path), continuing only on `404`/`405`/`501`, and normalize `data[]` (preferred), `models[]`, and `models` maps (object, string, or `null` values; string values are display names) to pinned `ModelInfo` objects. Successful catalogs use a 5-minute per-provider cache with ETag revalidation and last-good retention; failures and empty lists never overwrite last-good. Explicit `models` serve as operator fallbacks only on `list_models=false` or when all native endpoints return `404`/`405`/`501`; after all native candidates return those statuses, discovery is negatively cached for a bounded 60-second TTL and repeated list/get requests skip upstream, while without explicit models those statuses return `404 not_found_error` with route-specific messages (`model provider does not support listing models` for list, `model not found` for retrieve), and other failures return typed errors. The optional Runtide `provider=<id>` query selects a profile; model ids stay provider-local single segments. |
| Dreams | Create/list/get/cancel/archive persisted dreams (`pending`, `running`, `completed`, `failed`, `canceled`) with strict input/model/instruction validation, `view` input authorization on every referenced `memory_store` and `sessions` input before persisting (invisible `404`, no Dream row on failure), workspace RLS, and audit records. Creation stores a `pending` dream with empty outputs and zero usage; cancel is idempotent for `canceled` and rejects terminal dreams; archive requires a terminal status. A background server executor (ADR 0062, migration `0058_dream_executor_leases.sql`) claims pending or lease-expired running dreams with generation fencing and bounded claim attempts, re-checks the recorded creator's access to every input after claim and before any input read or model call (`dream_authorization_failed` with zero usage and an `authorization_revoked` `dream_executor` audit on denial), re-validates and bounds inputs, checks the workspace token budget, calls the configured model without tools, and atomically stores successful output in a new workspace memory store (`/dream.md`) with usage, ledger accounting, and audit; the output memory store inherits the Dream's owner pair and recorded creator; failures record stable bounded dream error types and leave no outputs. Workspace archive cancels non-terminal dreams. The pinned response shape and null `session_id` are unchanged. |
| Tunnels and certificates | Control-plane resources and credentials only: tunnel create/list/get/archive, reveal/rotate connector token, and certificate create/list/get/archive. Connector tokens are encrypted at rest with the workspace DEK and AAD and returned only by reveal/rotate with `Cache-Control: no-store`; rotation audit records the optional reason. CA certificates must be a single PEM X.509 certificate without private-key material and must be within their inclusive UTC `notBefore`..`notAfter` validity window at registration time (expired, not-yet-valid, or reversed-window certificates return `400 invalid_request_error`); the server stores the DER SHA-256 fingerprint and expiry, enforces at most two non-archived certificates, and archiving a tunnel archives its certificates. No tunnel data-plane or connector runtime is implemented: generated `t-*.tunnels...` domain values are stored identifiers and do not route MCP traffic. |
| User profiles | Create/list/get/update profiles, create enrollment URLs, and consume enrollment links. Relationships are `external`, `resold` (requires `name`), or `internal`; metadata enforces 16 pairs/64-character keys/512-character values on create and merge-patch update. Enrollment URLs use a 256-bit random token stored only as SHA-256, expire after 24 hours, are built from the effective enrollment base URL under `/user-profiles/enrollment/{token}`, and return `Cache-Control: no-store`. The effective enrollment base URL comes from `MA_ENROLLMENT_BASE_URL`, falling back to the resolved server base URL (`MA_SERVER_BASE_URL`, falling back to `MA_BASE_URL` when unset or blank, then `http://127.0.0.1:8080`); config loading rejects non-http(s) URLs, credentials, query, and fragment, and the production profile requires https. Issuance revalidates the in-memory base URL as a runtime guard before generating a token or storing a row, returning `500 api_error` for an empty or invalid state value without inserting an enrollment row. Public `GET /user-profiles/enrollment/{token}` returns pending minimal profile context (no workspace id, token hash, profile timestamps, or stored trust grants; `trust_grants` is `{}`) with `expires_at`, without consuming or auditing. Public `POST /user-profiles/enrollment/{token}/complete` atomically sets `consumed_at`, appends audit action `user_profile.enrollment.complete` with actor `public_enrollment`, and returns `{"type":"user_profile_enrollment","status":"completed","user_profile_id","completed_at"}` without modifying profile fields or trust grants. Both public routes require no API key or `anthropic-beta` header, use the shared pre-authentication limiter, return `Cache-Control: no-store`, and map unknown, malformed, expired, consumed, and archived-Workspace tokens to the uniform `404 not_found_error`. Enrollment rows are single-use and expired rows are not pruned automatically. `trust_grants` is a response-only pinned schema field (`BetaUserProfile` requires it; the pinned create/update request bodies have no setter): Runtide stores `{}` at creation and has no path to populate it (no trust-grant issuance, update, or state transitions), so responses return `{}`. |
| Legacy completions | `POST /v1/complete` validates the pinned legacy completion request shape (`model`, `prompt`, `max_tokens_to_sample`, sampling parameters, metadata, optional `stream: false`) and proxies the configured provider's `/v1/complete` endpoint. Streaming and invalid/unknown fields return `400`. After request validation it checks the workspace monthly token budget and returns `429 rate_limit_error` without calling the provider when the budget is already reached. After a successful provider response it records one `usage_ledger` row priced from workspace `model_prices`, using `session_id` `sys:v1/complete` and attempt id `compl_<workspace id>_<upstream completion id>`; the response shape is unchanged and never includes usage. |
| Operations & enterprise | Structured JSON/text logs with sensitive-field redaction, Prometheus `/metrics`, optional OTLP/HTTP request-span export, per-workspace rate limits, active-session quotas, token usage/cost ledger and budget enforcement (harness model attempts and legacy `/v1/complete`), OIDC/JWT auth, RBAC roles, principals and service accounts, canonical Admin API (`admin-api.md`) with audit-log query routes, and forced PostgreSQL RLS under non-owner application roles. Pre-authentication per-TCP-peer-IP rate limiting for `/v1/**` routes and public user-profile enrollment routes (`/healthz`, `/readyz`, `/metrics` exempt; bounded per-entry bucket eviction; buckets are per server replica and ignore `X-Forwarded-For`) and a global concurrent-auth budget run before credential extraction (`MA_AUTH_RATE_LIMIT_PER_MINUTE`, `MA_AUTH_MAX_CONCURRENT`). |
| Request pipeline | Route-specific `anthropic-beta` validation: `managed-agents-2026-04-01` on Managed Agents routes; `managed-agents-2026-04-01` or `agent-memory-2026-07-22` on memory-store routes; `mcp-tunnels-2026-06-22` required on tunnel routes; `dreaming-2026-04-21` or `managed-agents-2026-04-01` on dream routes; optional on Files, Skills, Models, User profiles, and Complete for the official SDK defaults. `anthropic-version` validation (`2023-06-01`/`2026-10-21`), body size cap, route-family credential dispatch, `anthropic-workspace-id` binding, workspace selector/membership resolution for human OIDC, `Idempotency-Key` replay/conflict handling, and centralized `Cache-Control: no-store` / `Pragma: no-cache` on `/v1` responses. |
| Probes | `GET /healthz`, `GET /readyz` (database ping + full migration set, order, and checksum check). |
| Harness wake recovery | Post-commit work-stop and reaper wakes run after the terminal work transition commits; a failed per-session wake logs a warning without rolling back the finalized work or aborting remaining rows. A background compensation sweep discovers only workspaces with at least one actionable non-runnable parked run and sweeps each in its own scoped transaction with bounded oldest-first batches (`WAKE_RUN_BATCH_LIMIT` = 100 runs per batch, up to `WAKE_RUN_MAX_BATCHES_PER_WORKSPACE` = 10 batches per tick). Durable-state predicates: `waiting_worker` calls whose claim is stopped, generation-mismatched, or heartbeat-expired (live heartbeats are never woken), `waiting_thread` parents whose delegated children are all terminal with no active child run (child `idle` `requires_action` waits stay parked), and `waiting_custom_tool`/`waiting_confirmation` runs whose `waiting_custom_result` call already has its canonical `user.custom_tool_result` event (the custom branch never wakes or relabels `waiting_worker`/`waiting_thread` runs). The sweep is idempotent, woken runs settle through normal idempotent harness recovery, and one workspace failing does not block other workspaces. During parent recovery, child-run wake updates are retried a bounded three times with warnings; if the child still cannot be woken, the recovery pass fails and stays lease-reclaimable instead of parking the parent on an unclaimable child. |

## Upstream drift fail-closed additions

The pinned OpenAPI snapshot remains `spec/anthropic/openapi.json`; the following additive fields
are accepted ahead of the next snapshot pin, while unsupported newer upstream variants fail closed
with `400 invalid_request_error` instead of being silently ignored:

- `GET /v1/sessions/{session_id}/threads` accepts repeated `statuses[]` filters (`running`, `idle`,
  `rescheduling`, `terminated`); unknown filters or query parameters return `400`.
- Session and thread idle events may carry `stop_reason: {"type": "refusal"}` when a model turn
  ends with a content-filter or explicit refusal finish. Budget-pause commits emit `session.usage`
  with the cumulative usage snapshot before `session.status_idle`.
- Agent responses expose `execution_identity: {"type": "service_account"}`, and session/deployment
  expose `async_tools: {"type": "disabled"}`. Requests accept `service_account` execution identity
  and disabled async tools; `aws_role` execution identity and enabled async tools return a named
  `400 invalid_request_error`.
- `agent_toolset_20260401` per-tool configs validate the typed web fields: optional matching
  `type`, `allowed_domains` / `blocked_domains` (1-64 plain hostnames without path suffixes, IPs,
  wildcards, or ports for both `web_fetch` and `web_search` per ADR 0072; path suffixes return
  `400 invalid_request_error` until path-prefix runtime enforcement is implemented),
  `web_fetch.max_content_tokens`, and `web_search.user_location` (`type: "approximate"`, uppercase
  country code, at least one location field). Web fetches and search results enforce host-level
  domain lists (including redirects and primary+child layering; pre-existing stored path-suffix
  allowlist entries fail closed and blocklist entries block the full host). Unsupported upstream
  variants (`permission_policy.type = "auto"`, `aws_agentcore_gateway`, S3 skills/resources,
  `max_uses`) return a named `400 invalid_request_error`.

Not implemented relative to the pinned snapshot: only the 8 `v1/messages` operations remain outside
the implemented pinned surface (see [`docs/roadmap.md`](roadmap.md) and
`python3 scripts/check-spec-surface.py`); newer upstream additions beyond `multiagent_20261001`
subagents/inline threads and the fail-closed subset above (for example dynamic workflow runs,
advisor consultations, session/deployment list-cost budgets, `memory_toolset_20261030`, MCP
elicitation) remain planned. OpenAI Agents
API compatibility is a separate decision. The `production` deployment profile is accepted when Vault
Transit KMS + S3 blobs (server) and the container sandbox + https server URL (worker) are
configured, with https required for the server public base URL, OIDC issuer/JWKS, Vault, S3,
OTLP, and `MA_WEB_SEARCH_ENDPOINT` endpoints; the local KMS, local blob directory, and local subprocess sandbox remain
development-only. The `production` profile also requires a separate privileged
`MA_DATABASE_BACKGROUND_URL` and rejects `MA_AUTO_MIGRATE=true`.

Webhook subscriptions and delivery are out of scope. The pinned snapshot declares no webhook
subscription or delivery operation under `paths`; its top-level `webhooks` section defines 43
webhook delivery payload operations (`webhooks[<event>].post`, for example
`BetaSessionCreatedWebhook`), and its components define 45 `BetaWebhook*` schemas (44 event-data
schemas plus `BetaWebhookEvent`). Those payload operations and schemas do not mean Runtide delivers
webhooks: Runtide implements no webhook subscription API, outbound webhook deliverer, or
retry/signing machinery, so none of the 43 pinned webhook events is delivered. Event delivery in
Runtide is limited to the session and thread event log, cursor listing, and SSE streams
(`GET /v1/sessions/{id}/events`, `GET /v1/sessions/{id}/events/stream`, and the thread `/events` and
`/stream` equivalents); those implemented event surfaces are separate from webhooks and emit
nothing to external webhook endpoints.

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
`scripts/check-upstream-drift.py` against live SDK registries and the latest
`anthropics/anthropic-cli` GitHub release, and compares the pinned OpenAPI digest against a
configured upstream URL (`RUNTIDE_UPSTREAM_OPENAPI_URL`). When that URL is unset, the workflow runs
the script with `--skip-openapi` and records OpenAPI as skipped rather than failing; a configured
but unreachable OpenAPI URL, an unreachable SDK/CLI source, or reported drift exits non-zero. Live
drift status is reported by the latest `upstream-drift` workflow run/job summary; `spec/pins.md`
records the pinned versions, which must not be assumed current without checking that report. The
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
`error.details.error_code = "heartbeat_precondition_failed"` on the `412` response. New Runtide
identity/workspace/membership routes may add `error.details.error_code` (for example `workspace_selection_required`,
`workspace_not_accessible`, `workspace_archived`, `invitation_unavailable`,
`idempotency_not_supported`, `owner_role_immutable`, `use_member_removal`,
`human_identity_required`, `context_credential_required`, and `user_rate_limited`) without changing
the envelope or pinned `/v1/**` wire shapes.

The resource sharing, transfer, and claim extension routes add these codes on the same envelope:
`403 permission_error` + `resource_not_shared` (a visible resource where the caller lacks the
`share` action for grant management or transfer) and `403 permission_error` + `claim_not_allowed`
(an ordinary member claiming an owner-null resource); `400 invalid_request_error` +
`invalid_grantee`, `invalid_role_ref`, `invalid_expires_at`, `grant_limit_exceeded`,
`workspace_members_grant_forbidden`, and `invalid_transfer_target`; `409 conflict_error` +
`resource_not_owned` (grant create, grant revoke, or transfer on an owner-null resource) and
`resource_already_owned` (claim on an owned or orphaned resource). Invisible and cross-Workspace
resources keep the existing uncoded `404 not_found_error`, and the existing
`workspace_archived`/role envelopes keep their priority.

The deployment isolation profile guard adds two `503 api_error` codes on the existing envelope:
`error.details.error_code = "isolation_profile_stale"` when a live process observes a database
marker stricter than its configured profile, and
`error.details.error_code = "isolation_profile_unavailable"` when marker reads cannot confirm a
match (two consecutive read failures or 15 seconds without a successful matching read, whichever
comes first, or a confirmed marker weaker than the startup profile). Protected human and Workspace
API-key `/v1/**` requests fail closed with these codes; worker environment-key routes,
session-token routes, public enrollment routes, `/healthz`, and `/metrics` are exempt from the
additional guard, while `/readyz` reflects the guard and returns 503 when stale or unavailable.
Authentication failures keep their existing errors.

## Contract notes

The contract references for planned surfaces and acceptance are defined by the ADRs, not by this
page:

- Deployment isolation profile (Runtide extension): `MA_ISOLATION_PROFILE` accepts
  `workspace_shared` (default), `owner_scoped`, or `owner_scoped_strict` in every deployment
  profile; invalid values fail configuration loading/startup, `config check` and `doctor` print the
  effective value, and no API or Workspace runtime setting can change it. Startup reconciles the
  value with the deployment-global `deployment_isolation_profile` marker and refuses a weaker
  profile without `--allow-isolation-profile-relaxation` (recorded in marker
  `previous_profile`/`relaxed_at` and operational logs, not `audit_log`). A background heartbeat
  gates protected `/v1/**` human and Workspace API-key requests and `/readyz` with the
  `isolation_profile_stale`/`isolation_profile_unavailable` `503` codes above, and `/metrics`
  exposes `runtide_isolation_profile{profile="..."} 1` and
  `runtide_isolation_profile_matches_db_marker`; `/healthz` stays `{"status":"ok"}` without profile
  disclosure. `/readyz` includes `isolation_profile` when ready. `GET /v1/runtide/context`
  capabilities add `isolation_profile` (string), `isolation_read_path_enforced` (`true`),
  `sees_others_resources` (`true` for `workspace_shared`, `false` for `owner_scoped` and
  `owner_scoped_strict`), and `sharing` (shareable resource types, grantee types, built-in resource
  roles, `workspace_members_grants`, and the active-grant limits; see the sharing/transfer/claim
  note below). The heartbeat reads the marker with the background database role: if
  that role is unavailable, `/readyz` drains after the grace window and protected
  human/Workspace-key requests fail closed with `isolation_profile_unavailable`, while exempt
  environment-key/session-token data-plane traffic, public enrollment, and operational probes keep
  their own capability/claim and database-failure semantics without the additional guard error.
  Dream create input validation, Dream executor creator re-checks, Dream output / deployment
  run-session ownership inheritance, session and deployment mount target validation,
  shared-session attachment isolation, and session artifact ownership inheritance are enforced as
  documented below. Owner-scoped authorization covers the five privacy resource families:
  sessions (including events, SSE, threads, and session resources), files, memory stores and their
  memories/versions, dreams, and deployments plus deployment runs (which inherit the parent
  deployment predicate).
- Owner-scoped resource authorization (Runtide extension): no pinned `/v1/**` response, request,
  or SSE shape changes. In `owner_scoped` and `owner_scoped_strict`, the existing session, file,
  memory store/memory/version, dream, and deployment/deployment-run routes apply ownership, grant,
  implicit admin override, and break-glass visibility while keeping Workspace RBAC as the upper
  bound: list results are filtered before the existing cursor or limit+1 pagination logic, and
  invisible or cross-Workspace resources return the existing `404 not_found_error`. Visible
  resources lacking an action return `403 permission_error` (`resource_not_shared` for share and
  transfer refusals, `claim_not_allowed` for ordinary-member claims; see the sharing note below).
  `owner_scoped_strict` accepts the
  Runtide headers `x-runtide-break-glass: true` and
  `x-runtide-break-glass-reason` (trimmed non-empty, at most 256 bytes); missing or invalid values
  are ignored without a `400`. Structured authorization audit uses `outcome` `allow`/`deny`,
  `isolation_action` `owner_view`/`break_glass`/`access_denied` (for visible denials), and `reason`
  `owner`/`grant`/`admin_override`/`break_glass`; owner self-access, owner-null normal Workspace
  access, and invisible `404` probes are not audited. Grant revocation and member removal apply at
  request granularity: already open SSE streams are not proactively terminated in this release.
  Worker environment-key, session-token, and claim-bound routes keep their existing raw store and
  capability semantics. `POST /v1/dreams` validates `view` on every referenced input memory store
  and session under the current profile and facts before persisting the Dream: invisible or
  cross-Workspace inputs return `404 not_found_error` with no Dream row or execution work, a
  visible input lacking the action returns `403 permission_error`, and a visible archived memory
  store keeps its existing `400 invalid_request_error` after visibility is settled. After claiming
  a lease and before reading input content or calling the model, the Dream executor re-checks the
  recorded creator (active non-disabled human member, non-disabled service account, or null creator
  only over owner-null inputs) with `view` on every input under the current profile; a failure
  marks the Dream `failed` with error type `dream_authorization_failed`, zero usage, no output, and
  an `authorization_revoked` `dream_executor` denial audit in the same fence, and a passed re-check
  lets the in-flight job complete under normal lease/cancel rules. A completed Dream's output
  memory store inherits the Dream's owner pair and `created_by_principal_id`; a deployment run
  session inherits the deployment's owner pair and `created_by_principal_id` instead of the
  scheduler or invoking actor; owner-null parents produce owner-null children, and executors,
  schedulers, and workers never become owners. `POST /v1/sessions` resource entries and
  `POST /v1/sessions/{id}/resources` validate the caller's action on each file or memory-store
  target inside the mutation transaction before any row is written: file and `read_only` memory
  mounts require `view`, `read_write` and default memory mounts require `use`, invisible or
  cross-Workspace targets return `404 not_found_error`, visible targets lacking the action return
  `403 permission_error`, and rejected requests create no session or resource row; GitHub
  repository resources have no target privacy ACL. Deployment resource configuration validates the
  same target actions on create and resource replacement. Grant, admin override, and break-glass
  allows on mount targets write structured target audit rows in the mutation transaction while
  owner self and owner-null access are not audited. In owner-scoped profiles, session resource
  lists, point reads, and embedded session `resources` arrays require the caller's independent
  `view` on each attached file or memory store: hidden attachments are omitted from filtered
  pagination and point reads return `404 not_found_error`, GitHub attachments follow session
  visibility, target grants take effect immediately, and session grants never cascade. Files and
  memory stores created through a session or worker context inherit the session's owner pair and
  recorded creator (`Store::session_artifact_attribution`); owner-null sessions produce owner-null
  artifacts and workers, executors, and schedulers never become owners. The pinned wire adds no
  session-token or worker file/memory-store creation route; session tokens keep their existing
  attached-file read and mounted memory read/write allowlist. Writing into an existing
  shared memory store with `use` keeps the store's owner pair and creator unchanged. Worker
  environment-key queue routes and claim-bound session-token allowlists, fencing, and raw
  hydration keep their existing semantics in every profile, including full attachment hydration.
  Accepted boundaries: already-open SSE streams are not proactively terminated on grant revocation
  or member removal (revocation is request-granularity for new requests, reconnects, and
  list/get); there is no session-scoped output artifact route; sharing a session does not cascade
  grants to attached resources; background execution re-checks use the recorded principal without
  key-level provenance; and existing attachments remain claim-bound for worker hydration until
  removed. `workspace_shared` keeps its existing behavior and wire output unchanged.
- Resource sharing, transfer, and claim (Runtide extension): every route is a literal path under
  `/v1/runtide/**` for the five privacy families —
  `GET`/`PUT /v1/runtide/{sessions,files,memory_stores,dreams,deployments}/{id}/shares`,
  `DELETE .../{id}/shares/{grant_id}`, `POST .../{id}/transfer`, and `POST .../{id}/claim`. No
  pinned `/v1/**` route, response body, event, or SSE shape changes. Request bodies are strict
  (`deny_unknown_fields`): `PUT` accepts `grantee_type` (`principal` or `workspace_members`),
  `grantee_id`, `role_ref` (`builtin:viewer`/`builtin:operator`/`builtin:editor`/`builtin:manager`),
  and an optional RFC 3339 `expires_at`; `transfer` accepts `target_principal_id`; `claim` accepts
  `{}`. `GET` returns `resource_type`, `resource_id`, the typed `owner` pair or `null`, the caller's
  `capabilities` (`view`, `use`, `edit`, `delete`, `share`, `transfer`, `claim`), and the active
  grants ordered by creation time; revoked and expired grants are not listed. `PUT` returns the
  active grant view and is idempotent for an identical active grant; a role change revokes the old
  row and inserts a new one in one transaction. `DELETE` returns `204 No Content` and is idempotent,
  preserving the first revocation metadata; a later grant to the same grantee always gets a new grant
  id. `transfer` changes only the owner pair (the recorded creator and grants are untouched) and
  requires an active `user`/`service_account` principal in the same Workspace. `claim` only applies
  to an owner-null resource and is allowed for the recorded active creator or a Workspace
  owner/admin. Grant management and transfer require the `share` action (owner, a `share`-granting
  role grantee, or an audited admin override/`owner_scoped_strict` break-glass); the share view on an
  owner-null resource falls back to ordinary resource visibility so eligible callers can see
  `capabilities.claim`. Active grants are capped at 64 per resource and 256 per grantee in a
  Workspace, counted before insert with no side effects on refusal; `workspace_members` grantees are
  limited to `builtin:viewer`/`builtin:operator` and are rejected on owned resources in
  `owner_scoped_strict`. Grant creation/role change/revocation, transfer, and claim each write
  structured audit in the same transaction (`grant.created`, `grant.revoked`, `owner.transferred`,
  `owner.claimed`, with `reason` `owner`/`grant`/`admin_override`/`break_glass`). Member removal and
  principal disablement revoke, in the same transaction and in the documented lock order, the active
  grants on the principal's owned resources and the grants the principal holds; the resources keep
  their original owner pair and become orphaned (invisible to ordinary members, still
  viewable/archivable/deletable/transferable by an audited admin, never claimable).
- Session effective tools (Runtide extension): `GET
  /v1/runtide/sessions/{session_id}/effective-tools` is an additive literal route outside the
  pinned OpenAPI surface that adds no pinned `/v1/**` request, response, event, or SSE changes. It
  follows the standard `/v1` authentication and `managed-agents-2026-04-01` beta-header rules,
  requires `workspace_read`/`ResourceRead`, and rejects environment keys and claim-bound session
  tokens. Owner-scoped visibility applies: unknown, cross-Workspace, and invisible sessions return
  `404 not_found_error`. The response is `{"type": "session_effective_tools", "session_id":
  "...", "tools": [{"name": "<tool>", "kind": "builtin"|"custom"}], "mcp_servers": [...],
  "latest_manifest": null | {...}}`. `tools` lists only enabled built-in and custom tools from the
  session agent snapshot sorted by name (MCP tools are runtime-discovered and summarized by
  `latest_manifest.tool_count`); `mcp_servers` is the deduplicated sorted snapshot declaration;
  `latest_manifest` maps the newest `harness_model_attempts` row and its request manifest to
  `provider_id`, `wire_model`, `message_count`, `tool_count`, `tools_sha256`, `system_sha256`,
  `state`, and `started_at` (missing manifest fields are `null`) and never returns provider state,
  usage, or error details.
- SSE streams support the resume extension (`?replay=1` and `Last-Event-ID: <seq>`) on session and
  thread event streams; without either, the default stream delivers only events emitted after open.
  A session event stream closes after delivering `session.status_terminated`; a stream opened for an
  already-terminated session closes after replaying any backlog. Session deletion emits
  `session.deleted` and terminates active session and thread streams after any earlier buffered
  events; streams opened after deletion return `404 not_found_error` (ADR 0048).
- Unified workspace runtime settings (Runtide extension): deployment defaults come from the
  documented `MA_*` variables and workspaces can override 21 keys at runtime through
  `GET /v1/runtide/runtime-settings` (`workspace_read`) and `PATCH
  /v1/runtide/runtime-settings` (`workspace_write`). GET/PATCH return
  `{"type":"workspace_runtime_settings","values":{...},"defaults":{...},"overrides":{...}}` with
  all 21 keys; `values` are effective merged values, `defaults` are deployment configuration
  values, and `overrides` contains only explicit workspace overrides. PATCH accepts a JSON object
  containing any subset of keys: omitted keys stay unchanged, `null` clears the override to the
  deployment default, and correctly typed values set overrides; unknown keys, wrong types,
  out-of-range values, invalid enums, and merged cross-field violations
  (`mcp_max_page_response_bytes` must be at least `mcp_max_catalog_bytes`) return the standard
  `400 invalid_request_error` envelope, while `{}` is an allowed no-op. Updates persist in the
  RLS-protected `workspace_runtime_settings` table with an audit record and apply to the next
  harness model step or server-executed tool/multiagent operation, while an in-flight attempt keeps
  its snapshot. The keys are `thinking_content_enabled`, `thinking_content_max_bytes`,
  `harness_max_model_attempts`, `harness_model_timeout_seconds`,
  `multiagent_max_concurrent_threads`, `multiagent_max_threads_per_session`,
  `mcp_discovery_timeout_seconds`, `mcp_max_list_pages`, `mcp_max_tools`, `mcp_max_cursor_bytes`,
  `mcp_max_tool_name_bytes`, `mcp_max_tool_schema_bytes`, `mcp_max_catalog_bytes`,
  `mcp_max_page_response_bytes`, `mcp_max_description_chars`, `mcp_load_mode`,
  `mcp_max_eager_tools`, `mcp_max_eager_catalog_bytes`, `web_timeout_seconds`,
  `web_fetch_max_bytes`, and `web_fetch_max_redirects`. Global `web_allowed_hosts`/search
  endpoint/key, `mcp_allowed_hosts`, `mcp_server_policies_json` (which keeps precedence per
  server), and MCP list-cache settings remain deployment-only. Numeric bounds are inclusive:
  `thinking_content_max_bytes` 1024-1048576, `harness_max_model_attempts` 1-10,
  `harness_model_timeout_seconds` 1-3600, `multiagent_max_concurrent_threads` 1-25,
  `multiagent_max_threads_per_session` 1-1000, `mcp_discovery_timeout_seconds` 1-300,
  `mcp_max_list_pages` 1-1024, `mcp_max_tools` 1-65536, `mcp_max_cursor_bytes` 1-1048576,
  `mcp_max_tool_name_bytes` 1-4096, `mcp_max_tool_schema_bytes` 1-16777216,
  `mcp_max_catalog_bytes` 1-33554432, `mcp_max_page_response_bytes` 1-67108864,
  `mcp_max_description_chars` 1-65536, `mcp_max_eager_tools` 1-1024,
  `mcp_max_eager_catalog_bytes` 1-16777216, `web_timeout_seconds` 1-300,
  `web_fetch_max_bytes` 1-16777216, and `web_fetch_max_redirects` 0-10; `mcp_load_mode` is
  `auto`, `essential`, or `discoverable`. The same bounds apply to the deployment `MA_*`
  configuration, and stored out-of-range overrides fail closed instead of being applied. Each
  harness model step or server-executed tool/multiagent operation reads the workspace override row
  from Postgres once (an indexed primary-key lookup, not cached across steps), so updates apply to
  the next step. Workspace `harness_model_timeout_seconds` overrides apply to harness model
  attempts, harness MCP tool calls, and harness-side MCP OAuth refreshes (clamped to the 10-second
  OAuth outbound ceiling); the HTTP
  `POST /v1/vaults/{vault_id}/credentials/{credential_id}/mcp_oauth_validate` route keeps the
  deployment-default OAuth timeout. The endpoint is outside the pinned
  Claude Managed Agents OpenAPI surface and worker protocol, follows the normal `/v1` beta-header
  rule, accepts workspace API keys/OIDC, and denies session and environment keys.
- Environment worker auto-launch (Runtide extension, ADR 0067): `PUT
  /v1/runtide/environments/{environment_id}/worker-desired-state` (`workspace_write` +
  `ResourceWrite`), `GET /v1/runtide/environments/{environment_id}/worker-status`
  (`ResourceRead`), and `POST /v1/runtide/environments/{environment_id}/worker-retry`
  (`ResourceWrite`) are additive literal routes outside the pinned OpenAPI surface; pinned
  `/v1/**` environment, worker, and work protocol shapes are unchanged. Workspace API keys and
  OIDC members with the required permission reach these routes under the normal `/v1` beta-header
  rule; environment keys, session tokens, and invalid launcher-family credentials are rejected
  (`403 permission_error` or `401 authentication_error`), and unknown or cross-Workspace
  Environments return `404 not_found_error`. `PUT` accepts `{"desired_state": "running"|"stopped",
  "profile": "<opaque>"}` where `profile` is optional/`null` (defaults to
  `MA_WORKER_LAUNCH_DEFAULT_PROFILE`) and must match `^[a-z0-9][a-z0-9._-]{0,63}$`; it returns
  `environment_id`, `desired_state`, `profile`, and a monotonic `revision`. An equivalent `PUT`
  does not increment the revision, create a launch row, or emit audit; a profile or desired-state
  change increments the revision once and supersedes the prior launch in the same transaction.
  `POST .../worker-retry` accepts `{}` and returns the same shape as `worker-status`; it is
  idempotent while a launch is `requested`/`provisioning`/`online`, conflicts when desired state is
  `stopped` or absent (`409 conflict_error` + `worker_desired_stopped`), and otherwise creates a new
  launch request at the unchanged revision with cleared counters/errors. `GET .../worker-status`
  returns `environment_id`, `desired_state`, `effective_state`, `state_gate`, `profile`, `revision`,
  `launch` (`null` when no launch exists, otherwise launch lifecycle identifiers, state, revision,
  profile, attempts/failures/backoff, lease owner/expiry, worker/provider attribution,
  credential-active and presence freshness flags, bounded last error, cleanup/blocking fields, and
  terminal reason), and `workers` (`total`/`active` from the existing Environment Work stats
  windows, launch-scoped `auto_online`, and observed worker rows with `source`
  `auto`/`manual`, `launch_request_id`, and display-only `worker_type`, `sandbox_provider`, and
  `runtime_version` labels). No field exposes credential material, lease tokens, launcher
  configuration, or provider payloads longer than 512 bytes. When
  `MA_WORKER_LAUNCH_ENABLED=false` (default), both write routes return `409 conflict_error` +
  `worker_launch_disabled`, while `worker-status` and `GET /v1/runtide/context` keep working;
  `capabilities.worker_launch` is `{"enabled": <bool>}` with no profile list. Additional coded
  errors on the existing envelope: `400 invalid_request_error` + `worker_desired_state_invalid` /
  `worker_profile_invalid`, `409 conflict_error` + `environment_archived` /
  `worker_launch_contended` (with `Retry-After: 1`), `429 rate_limit_error` +
  `worker_active_quota_exceeded` / `worker_launch_queue_full` (with `Retry-After: 1`) /
  `worker_launch_rate_limited` (with `Retry-After` from the fixed 60-second window), and
  `worker_desired_stopped` / `worker_launch_disabled` as above. The per-Workspace churn lane
  (`MA_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE`, default 20, independent of `requests_per_minute`)
  counts `POST /v1/environments`, `DELETE /v1/environments/{id}`, desired-state `PUT`, and
  `worker-retry` after authentication and before mutation (including equivalent `PUT`s and
  idempotent retries); exceeding it on the two pinned Environment lifecycle routes is a deliberate
  Runtide behavior difference returning the same `429` envelope plus `Retry-After` and
  `worker_launch_rate_limited`, while `GET .../worker-status` is not counted. Environment `work.poll`
  keeps its pinned shape while accepting optional `x-runtide-launch-request-id`,
  `x-runtide-worker-type`, `x-runtide-sandbox-provider`, and `x-runtide-runtime-version` headers:
  launch attribution still comes from the authenticated environment credential metadata, a
  mismatching launch header is ignored for attribution and logged without failing the request, and
  over-long or non-printable label values are dropped. `GET/PUT /v1/runtide/admin/limits` adds
  `max_active_workers` (`null` or a non-negative integer) to the existing workspace limits
  contract, and the three extension writes emit `worker_launch.desired_state_update`,
  `worker_launch.requested`, `worker_launch.retry`, and `worker_launch.superseded` audit rows with
  no credential material.
- Internal launcher API (non-Workspace backend surface, ADR 0067): `POST
  /internal/launcher/claims`, `POST /internal/launcher/launches/{launch_request_id}/reports`,
  `POST /internal/launcher/launches/{launch_request_id}/credentials`, and `GET
  /internal/launcher/snapshot` are served outside `/v1` and are neither part of the pinned
  Anthropic OpenAPI surface nor Workspace extension routes. They require no beta or
  `anthropic-version` header and accept only `Authorization: Bearer ma_lau_...`, compared at
  startup-loaded SHA-256 digests (`MA_WORKER_LAUNCH_CREDENTIAL_FILE` preferred: regular,
  non-symlink, mode `0600` or stricter, one plaintext `ma_lau_...` or `sha256:<64 hex>` value per
  line; or development-only `MA_WORKER_LAUNCH_CREDENTIAL`, rejected in the production deployment
  profile). Plaintext launcher credentials are never logged, stored, audited, or returned; each
  credential line maps to a stable `launcher_id` (`default`, `credential-2`, ...) used for the
  launcher-lane RLS GUC and audit actor, and every digest is compared without early exit.
  Workspace API keys, environment keys, session tokens, and malformed/missing bearers return `401
  authentication_error` + `details.error_code = "launcher_unauthorized"`; a `ma_lau_...` credential
  is likewise rejected on `/v1/**`. Unknown method/path pairs return `404 not_found_error` without
  an error code; POST routes require `Content-Type: application/json`; every response (including
  credential issuance and errors) carries `Cache-Control: no-store` and `Pragma: no-cache`; and
  `MA_WORKER_LAUNCH_ENABLED=false` returns `409 conflict_error` + `launch_disabled` after
  authentication. `POST .../claims` accepts optional `limit` (clamped `1..=8`) and optional
  `lease_owner` (also accepted as `x-launcher-id`, defaulting to the accepted credential label)
  and returns launched lease projections
  with server-issued `lease_ttl_seconds`/`lease_expires_at`, one-time `ltr_...` lease tokens, labels,
  persisted attempt/backoff/last-error state, and cleanup-only claims over terminal `stopped` and
  `failed` rows. `POST .../reports` accepts `lease_token`, `event` (`worker_started`, `adopted`,
  `progress`, `worker_failed`, `release`, `stopped`), and optional `worker_id`, `provider_ref`,
  `error_code`, and `error_message`; invalid events, label-unsafe ids, or malformed bodies return
  `400 invalid_request_error` + `launch_event_invalid`, while unknown launches return `404
  not_found_error` + `launch_not_found`, stale/wrong/expired leases return `409 conflict_error` +
  `launch_lease_lost`, and disallowed states return `409 conflict_error` +
  `launch_not_claimable`. `POST .../credentials` executes revoke-then-issue for one claimed launch
  (a plaintext `ma_env_...` key appears exactly once in that response, never in the database, logs,
  or audit) and maps a lost unique-index race to `409 conflict_error` + `launch_state_conflict`.
  `GET .../snapshot` returns launch and launch-adjacent rows (including desired/effective state,
  archive gate, cleanup blocker, credential-active flag, derived provider labels, and last
  attributed presence timestamp) with an opaque keyset `cursor`, `limit` clamped `1..=500`,
  `next_cursor`, and `server_time`; it exposes no Workspace content, credential rows, or
  cross-Workspace counts. The internal lane reaches only its five narrow launcher-plane RLS
  policies: launch rows for claims/reports, read-only desired state, launch-bound `environment_keys`
  (manual keys are invisible), read-only `environment_work_workers` presence, and insert-only
  `audit_log`.
- Identity, workspace membership, invitations, and context (Runtide extension):
  `GET/POST /v1/runtide/workspaces`, `POST /v1/runtide/invitations/lookup`,
  `POST /v1/runtide/invitations/accept`, and `GET /v1/runtide/context` are additive routes outside
  the pinned OpenAPI surface. User-level Workspace and invitation routes accept only verified human
  OIDC bearers (`403 permission_error` + `details.error_code = "human_identity_required"` for
  Workspace API keys/environment/session tokens), require the `managed-agents-2026-04-01` beta
  header and validate `anthropic-version` when present, reject `Idempotency-Key` with
  `idempotency_not_supported`, and apply a per-replica in-memory per-global-user bucket (capacity
  120, refill 2/second, 4096 tracked users; exhaustion returns `429 rate_limit_error` with
  `Retry-After` and `user_rate_limited`). No selector or GUC is used for user-level writes; accept
  and Workspace creation derive the Workspace id on the server and use scoped transactions.
  OIDC `GET /v1/runtide/context` resolves the global user without creating a Workspace/principal,
  accepts the non-authorizing `x-runtide-workspace-id` selector with active-membership validation
  (`workspace_not_accessible`), returns `workspace`/`principal` as `null` without a selector, and
  keeps archived active members readable with capabilities false; Workspace API key
  context returns `403 workspace_archived` for archived Workspaces and intersects key scopes with
  principal roles. Environment/session credentials on context return
  `context_credential_required`. Admin `GET/DELETE /v1/runtide/admin/members` and
  `GET/POST/DELETE /v1/runtide/admin/invitations` manage the current Workspace; invitation creation
  is secret issuance (`Cache-Control: no-store`, SHA-256 token hash only, 7-day expiry, single
  use, `idempotency_not_supported` on `Idempotency-Key`). Low-level `POST /admin/principals` with
  `kind=user` returns `human_principal_via_invitation_required`, low-level human/member-linked
  disable returns `use_member_removal`, and human owner role/removal changes return
  `owner_role_immutable`. Human OIDC workspace-selected routes on the pinned `/v1/**` surface no
  longer provision JIT viewer principals: a verified bearer resolves one global user, selects the
  Workspace from the non-authorizing `x-runtide-workspace-id` selector or verified workspace claim
  default, and requires an active membership (unknown/non-member/removed/disabled returns
  `403 permission_error` + `workspace_not_accessible`; missing selection returns `400
  invalid_request_error` + `workspace_selection_required`; `anthropic-workspace-id` is an assertion
  only and mismatch returns `403 workspace_not_accessible`, while Workspace API key mismatch stays
  `404 not_found_error`). Membership roles from `principal_roles` authorize requests; OIDC role
  claims never grant roles. Workspace lifecycle: the owner-only
  `POST /v1/runtide/admin/workspaces/archive` route sets `archived_at`, writes a `workspace.archive`
  audit record, and returns the `workspace` projection; repeated archive returns `403 permission_error`
  + `workspace_archived` without a second transition. There is no unarchive or delete endpoint.
  Archived Workspaces deny human OIDC and Workspace API key data/admin requests with
  `403 permission_error` + `workspace_archived` after membership/credential checks (Workspace list
  and active-member context remain read-only readable with capabilities false; Workspace API key
  context returns `403 workspace_archived`; non-members still receive `workspace_not_accessible`).
  Invitation lookup reports state `workspace_archived` and accept returns `409 conflict_error` +
  `workspace_archived` for a valid token, with expired/revoked/used taking precedence.
  Environment-key `poll` for an archived Workspace returns HTTP `200` with JSON `null` immediately,
  never `204` or a long-poll; `ack`, `heartbeat`, `stop`, existing-work lookup, and session-token
  SSE/event/tool-result routes remain available for already-claimed work until terminal state or
  lease expiry, while new sessions, user turns, new work, retries, harness claims, and scheduled
  deployment runs are denied or skipped under the Workspace row lock. In-flight settlement,
  lease/stopping reaper, outbox/SSE delivery, audit, and retention/cleanup continue; archived data
  remains retained for operator export or backup/PITR recovery. Migration
  `0056_identity_workspace_m3.sql` reconciles
  post-0054 JIT-created mapped principals and drops `runtide_oidc_principal`; the
  migration/server cutover is coordinated, mixed-version old server binaries are unsupported, and
  old OIDC JIT provisioning mixed with the new membership schema is unsupported. Deploy it
  together with a matching client that supports the Workspace selector contract, not
  independently ahead of that client.
- Legacy thinking-content override API removal: `GET/PUT /v1/runtide/thinking-content` and the
  `thinking_content_setting` response shape are removed with no compatibility shim; clients use
  `GET/PATCH /v1/runtide/runtime-settings` with `thinking_content_enabled` and
  `thinking_content_max_bytes`. Migration `0053_workspace_runtime_settings.sql` copies every
  existing `workspace_thinking_content` row into `workspace_runtime_settings` and validates each
  copied workspace; the migration role must be able to read the forced-RLS legacy table (table
  owner/member, superuser, or `BYPASSRLS`) and otherwise the migration fails with an error rather
  than silently copying zero rows. The legacy `workspace_thinking_content` table is retained for
  one release for rolling-upgrade safety and is removed in a later release; no legacy handler,
  route, or shim remains in this release.
- Optional Runtide thinking-content extension (ADR 0059): deployment default disabled
  (`MA_THINKING_CONTENT_ENABLED=false`); the `thinking_content_enabled` and
  `thinking_content_max_bytes` workspace runtime-settings overrides control the extension for the
  next model step. Official `agent.thinking` canonical events and start-only previews are
  unchanged, and no worker-protocol change is required. When effectively enabled, the server
  commits one server-generated `runtide.thinking` event per completed readable reasoning block in
  successful model steps (`type`, `id`, `processed_at`, `text`, `truncated`, bounded by the
  effective `thinking_content_max_bytes`, deployment default 65536, range `1024..=1048576`),
  ordered after official `agent.thinking` and before `agent.message`/tool-use events; retries,
  failures, and interrupted attempts persist none. The additive `event_deltas[]=runtide.thinking`
  stream query value is accepted on session and thread streams regardless of the switch (unknown
  values still return `400 invalid_request_error`), and extension previews use the existing
  `event_start`/`event_delta` frames with `content.type = "thinking"` and per-block canonical ids
  only while enabled. Official `agent.thinking` previews are start-only for every driver (including
  ACP). `runtide.thinking` is excluded from model-context projection, compaction summaries,
  retry/replay provider state, and token/budget accounting; it follows normal workspace RLS,
  thread-local visibility, replay, idempotency, and retention rules, public event writes reject it,
  and tracing never logs readable thinking text. Strict consumers that request only official event
  types see no change.
- Usage accounting normalizes cache-inclusive provider/ACP input totals into non-cached
  `input_tokens` with separate `cache_creation_input_tokens` and `cache_read_input_tokens`.
  `span.model_request_end.model_usage`, session/thread usage, usage ledger rows, cost reports, and
  monthly budgets count each token once; context-window usage anchors sum all input components.
  Historical rows written before this normalization retain their original cache-inclusive
  `input_tokens` and are not backfilled: a pre-upgrade session's context-window anchor can
  overestimate its prompt until the next model call records normalized usage, and historical
  session/thread usage aggregates, usage-ledger rows, and cost values remain unchanged.
- Context-window usage anchors are reused only while the anchored attempt's request manifest
  matches the current rendered request: the system-prompt SHA-256, exposed tool count, and a
  deterministic tools SHA-256 over name, description, and canonically ordered `input_schema`.
  Attaching a memory store or skill, adding/removing MCP tools, or changing a tool schema between
  requests invalidates the anchor; the next budget decision falls back to the full local prompt
  estimate instead of under-counting the prompt. Unchanged system/tools keep reusing the anchor,
  and anchors whose span started before the latest compaction checkpoint remain ignored. The
  manifest fingerprint is internal to `harness_model_attempts.request_manifest`; canonical events,
  public wire fields, and migrations are unchanged. Attempt rows written before the tools
  fingerprint existed are treated as mismatched until a new model call records usage.
- Compaction transcript summaries preserve `user.define_outcome` descriptions with their rubric
  semantics (`text` content inline; `file` rubrics as the `[rubric file: <file_id>]` pointer only)
  under an `Outcome` section, and child `agent.thread_message_received` delegation prompts under a
  `Delegated Task` section instead of treating them as user instructions. Checkpoint projection
  deterministically re-injects the latest active primary-thread outcome definition (superseded,
  interrupted, and terminal outcomes are not re-injected) and any child-thread delegated task
  prompt summarized before the boundary, placed after the summary and before the kept suffix so
  anchor prefix accounting includes them. The checkpoint event shape, safe-boundary pairing rules,
  and ADR 0039 persist/compaction contract are unchanged; `user.define_outcome` is also a valid
  safe-boundary start event.
- Acceptance matrix ([ADR 0007](adr/0007-compatibility-acceptance-and-release.md),
  [ADR 0010](adr/0010-credential-dispatch-and-idempotency.md),
  [ADR 0032](adr/0032-tier2-compatibility-and-upstream-drift.md), superseding the deferral clauses
  of [ADR 0014](adr/0014-pre-1.0-release-policy.md)): Tier 1 official SDKs (Python, TypeScript, Go,
  Java) and official worker helpers are required on every PR and release; Tier 2 official SDKs
  (C#, Ruby, PHP) run in `sdk-compat-tier2` and are required by `release-gate`; the scheduled
  upstream drift workflow reports SDK/CLI drift and configured OpenAPI digest drift, records the
  OpenAPI check as skipped when `RUNTIDE_UPSTREAM_OPENAPI_URL` is unconfigured, and fails on
  configured unreachable sources or reported drift.

## Known deltas

- Persistent bash shell and `restart` (ADR 0050): the `agent_toolset_20260401` bash tool schema
  advertises a persistent shell and optional `restart: boolean`; an upgraded `ma-worker` keeps
  cwd/env/background jobs within one claim and refuses commands after the shell is gone until
  `restart: true`, while a healthy container/Pod stays. Older Runtide worker binaries remain
  wire-compatible but predate this behavior: they run one-shot commands, ignore `restart` when a
  command is also present, and reject restart-only calls as a missing command. The official
  SDK/CLI workers implement the pinned persistent-shell and `restart` semantics. No worker protocol
  event shape or database schema changes.
- Worker stop-time result flush and reclaim replay suppression (ADR 0055): the Runtide poll-only
  `secret` opaque payload additionally carries an internal numeric `claim_generation` hint; the
  public Work object, canonical session events, and database schema are unchanged. Official
  `EnvironmentWorker` helpers read only `sessions_token` and ignore unknown secret keys, so they
  remain wire-compatible; a missing, non-integer, non-positive, or legacy secret decodes to no
  hint. A worker that stops after completing a tool flushes the genuine result with one bounded
  best-effort POST under the deterministic result event id and treats a stale-claim `412`
  rejection as a warning rather than a fatal result. A reclaimed Runtide worker (claim generation
  greater than 1) does not re-execute open unsettled calls replayed from the earlier claim and
  leaves them to server recovery (`UNKNOWN_TOOL_RESULT`); generation 1 and hint-less claims keep
  the existing replay behavior. Official workers that do not read the hint keep the previous
  behavior and still rely on the server's claim-generation recovery and their own result posting.
- MCP outcome-unknown retry authorization (ADR 0056): MCP call failures after `tools/call` is
  dispatched (timeout, transport, service, protocol, interrupt, lease loss) are recorded as an error
  `agent.mcp_tool_result` whose text is exactly `Tool outcome unknown: operation may have committed;
  another attempt requires explicit authorization.`; pre-dispatch URL/argument/credential/initialize
  failures and authentication (`401`/`403`) failures keep their existing typed error results and
  refresh behavior. A later MCP call with the same server, raw tool name, and canonical input
  (object key order insensitive, array order sensitive) whose latest result was outcome-unknown is
  evaluated as `ask` even under an `always_allow` toolset and uses the existing
  `pending_confirmation`/`requires_action` confirmation flow; a known result from an `allow`
  evaluation, or an `ask` evaluation with a matching `user.tool_confirmation` decision (including
  explicit user denial), clears the gate, while synthetic `deny` results (policy denial,
  deferred/inactive tool, invalid input) and an interrupted unconfirmed parked ask do not because
  the server tool never ran. A second identical allowed call in one model batch is also escalated to
  `ask`. Canonical event types/fields, public wire fields, tool-call states, and the database schema
  are unchanged.
- Agent model options: agent create/update and session model overrides validate and normalize
  `model.effort` (`low`, `medium`, `high`, `xhigh`, `max`; bare string or `{"type": level}`) and
  `model.speed` (`standard`, `fast`). Every Anthropic Messages request made by the built-in
  `native@1` harness through `ma-provider` (normal steps, compaction, retries, and the outcome
  judge, which resolves the same agent snapshot model) forwards stored options through pinned
  `opencode-ai` 0.1.1 `AnthropicOptions`: `effort` becomes `output_config.effort`, and `speed`
  becomes the Messages `speed` field while the SDK adds the `fast-mode-2026-02-01`
  `anthropic-beta` value (including when `speed` is explicitly `standard`). When both fields are
  absent (or given as `null` at the API boundary and omitted from the stored model), no
  `provider_options` are attached, so the provider request body and headers stay unchanged (no
  `output_config`, `speed`, or fast-mode beta entry). Omitting `model.effort` does not resolve to
  a per-model default at save time as the upstream spec prose describes; it stays absent and the
  provider default applies. Runtide does not pre-validate per-model effort/speed capability;
  unsupported combinations pass through and are rejected by the upstream provider as request
  errors. Malformed stored option values fail route resolution with a non-retryable
  `model_request_failed_error` before any request is sent rather than being dropped. ACP Lane A
  harnesses receive only the model id through `session/set_config_option` and do not forward
  `effort` or `speed`.
- Outcome evaluation (ADR 0047): `user.define_outcome` starts work and evaluation spans/aggregates
  follow the pinned event schemas without new wire fields or migrations. Current deviations from
  spec prose/reference details: `max_iterations_reached` settles idle `end_turn` directly without
  a final acknowledgment model turn; each start span is followed by one immediate
  `span.outcome_evaluation_ongoing` heartbeat (no periodic additional heartbeats); file rubrics are
  resolved lazily on each evaluation iteration (not cached across iterations or restarts; files
  over 1 MiB or 262,144 characters fail) and a rubric-resolution failure emits a `failed` end span
  linked to its start span instead of an unlinked verdict; `needs_revision` followed by budget
  exhaustion leaves a non-terminal `needs_revision` aggregate row while the turn settles idle
  (supersession instead converges it to interrupted); interrupt or budget stop before a start span
  leaves the aggregate at its last non-terminal state (`pending`, `running`, `evaluating`, or
  `needs_revision`) with `completed_at = null`, and
  `running` retains the latest verdict explanation while revising; the judge reuses the primary thread's agent snapshot model through the existing
  provider route (no auxiliary judge model configuration) and its usage appears on the end span
  and in `usage_ledger` under a synthetic `matt_outcome_` attempt id but not in `sessions.usage`
  or thread usage. Server feedback `user.message` events are written only by the harness with the
  exact `<outcome_feedback iteration="N">...</outcome_feedback>` envelope; a client `user.message`
  or `user.interrupt` before a start span supersedes the active outcome without a span;
  `user.interrupt` leaves the aggregate row at its last value while a non-feedback `user.message`
  or a newer `user.define_outcome` converges older non-terminal rows to terminal `interrupted`
  (see the superseded-outcome projection note below). Because `user.message` has no server-marker field, a
  client-authored `user.message` matching that exact envelope is indistinguishable from server
  feedback for outcome derivation (clients must not author it). Judge explanations are trimmed and
  capped at 4,096 characters on end spans, aggregates, and feedback. Evidence redaction treats
  secret/token/password/authorization/authentication/credential/cookie/api-key keys (including
  `auth` segments and camelCase auth headers) and bearer/key-prefixed values as sensitive while
  leaving unrelated names such as `author` and bare `key` fields unredacted; any historical tool
  error, `session.error`, or non-zero `exit_code` in the session trajectory is sticky and prevents
  `satisfied` even if a later retry succeeds. The judge runs up to the workspace's effective
  `harness_max_model_attempts` attempts (default 3 total attempts; previously a fixed 1 initial
  attempt plus 3 retries = 4 attempts) and uses the effective `harness_model_timeout_seconds` per
  attempt. Execution loss during judging does not synthesize an `interrupted` end: the recovered
  primary run re-enters evaluation with a new start/ongoing cycle and normal verdict, while an
  explicit pending `user.interrupt` closes the newest lost start as terminal `interrupted` with
  zero usage; lease epoch fencing rejects stale-owner commits (ADR 0063). Outcome evaluation skips
  while any session tool call
  is open (including parked children) and resumes after the settling result; multiagent evaluation
  is primary-thread/session scoped and judges primary-visible evidence with child thread ids.
- Failed-attempt usage (ADR 0063): provider usage accumulated before a model stream error, missing
  terminal finish, per-attempt timeout, interrupt, or lease loss is carried by the driver outcome.
  Each attempt settles that usage once in its fenced commit (attempt row, `span.model_request_end`,
  session `usage_delta`, and `usage_ledger`); retries bill each attempt separately and successful
  attempts keep the existing single-billing path. Judge attempts carry accumulated usage on
  failure and interrupt and sum across retries into the end span, synthetic ledger entry, and
  report. Crash recovery of an in-flight attempt keeps zero usage because the process-local
  accumulator cannot be recovered, and a lease-lost owner cannot bill due to lease fencing. The
  per-attempt timeout bounds provider connect/stream waits; applying a received event is bounded
  by host I/O with the outer driver-step watchdog as fallback, and multi-chunk compaction summary
  failures are a carve-out that does not retain partial chunk usage.
- Superseded outcome projection (ADR 0063): a non-feedback `user.message` or a newer
  `user.define_outcome` converges every older non-terminal `outcome_evaluations` row (`pending`,
  `running`, `evaluating`, `needs_revision`) to terminal `interrupted` with explanation
  `outcome evaluation superseded by newer user input` and `completed_at` from the superseding
  event's `processed_at`; no canonical end span is synthesized. A new `user.define_outcome` keeps
  its own new `pending` row open, and a feedback `user.message` never supersedes. The terminal
  check matches `has_open_outcome`, so superseded orphan starts no longer keep the session open.
- Multimodal content projection (ADR 0046): `user.message` and tool-result `image`/`document`
  blocks are preserved verbatim in canonical events and SSE and projected to providers in original
  order. API validation rejects empty or malformed base64 (including mixed standard/URL-safe
  alphabets and non-canonical trailing bits), image MIME types outside `image/png`, `image/jpeg`
  (`image/jpg` normalizes to `image/jpeg`), `image/gif`, `image/webp`, document base64 MIME types
  outside `application/pdf`/`text/plain`, non-`text/plain` document text sources, non-`http(s)` or
  credential-bearing URLs, and media limits (5 MiB per image, 32 MiB per document or per content
  array, 100 media blocks per content array, URLs ≤4096 bytes, file ids ≤128 bytes). The 100-block
  and 32 MiB platform limits apply per content array and do not bound media accumulated across
  multi-turn history or MCP-generated media outside a single MCP result's budget; aggregate
  requests exceeding provider limits may be explicitly rejected by the provider.
  Unknown/malformed stored blocks, redacted markers, unavailable files, and unsupported provider
  media become deterministic text placeholders rather than JSON dumps or silent drops; media-only
  messages get `(see attached image)`, `(see attached document)`, or `(see attached content)`.
  Workspace `file` sources are resolved per native driver step for `native@1` from active
  post-checkpoint thread events through workspace-scoped file metadata plus blob storage and
  inlined as base64 (no cross-step cache);
  missing, unreadable, oversized, or cross-workspace files become
  `[image: file <id> unavailable]` / `[document: file <id> unavailable]`. URL sources are validated
  but not fetched by Runtide; user-message and tool-result URL media are forwarded to the
  configured provider. Client-side invalid or oversized URLs degrade to placeholders, while
  upstream acceptance of valid URL media (especially inside tool results) depends on provider/API
  support, is not verified against a live Anthropic API offline, and upstream rejection surfaces
  as an explicit request error rather than silent degradation. Document `title`/`context`/
  `citations` pass through Anthropic native metadata for user messages; tool-result documents pass
  `title` as the SDK filename and render `context`/`citations` as explicit text annotations because
  the pinned SDK tool-result file part has no native metadata field. Error tool results degrade
  media to text placeholders while preserving `is_error`. MCP image blocks and embedded image
  resources become canonical image blocks subject to a per-result budget of 100 image blocks and
  32 MiB decoded bytes, with over-budget images replaced by
  `[MCP image omitted: media limit exceeded]`; audio, resource links, non-image binary resources,
  and unknown MCP blocks become short text placeholders while `structured_content` keeps its JSON
  fallback. Budgeting uses fixed per-media token estimates (1600 image, 2000 document), not
  estimates derived from base64 byte size; truncation applies only to text, and compaction/ACP
  output use deterministic `[image omitted: <media_type>]` /
  `[document omitted: <media_type>]` placeholders without base64.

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

- `native@1` system-prompt skill exposure lists custom skills declared by the executing thread's
  agent snapshot; it does not inline `SKILL.md` bodies, does not expose Anthropic built-in skill
  entries, and omits unresolved or conflicting skill references. Worker hydration is custom-only:
  `type: anthropic` entries are skipped and logged at debug level (with the `skill_id` only; their
  contents are not fetched or logged), while custom skills load as the deduplicated union across
  coordinator and roster threads. Both the worker and prompt exposure sanitize skill directories
  identically. ACP drivers keep their own skill handling.

- Malformed tool-call arguments: when a provider stream reports tool input that is not valid JSON,
  the model step records canonical `agent.tool_use` (empty `{}` input, `evaluated_permission:
  "deny"`) paired with an error `agent.tool_result` (`is_error: true`). The error text names the
  tool and includes only a parser summary such as the serde error location; provider raw argument
  bytes are never echoed into the error text, canonical events, or subsequent model requests.
  Malformed-argument error text is bounded to 2048 UTF-8 bytes with deterministic middle
  truncation and an explicit `[... truncated N of M bytes ...]` marker before the canonical error
  event is written; the server harness and embedded local runner apply the same bound to
  driver-supplied error text. Normal tool calls, successful results, canonical event schemas, and
  the existing 64 KiB model-projection tool-result budget are unchanged.

- ACP Lane A harness behavior (ADR 0037): stdio uses a persistent multiplexed process pool with
  workspace/config-isolated keys by default (`max_processes=1`, `max_sessions_per_process=16`,
  `idle_ttl_seconds=300`); a successful turn retains a session binding and the next turn sends only
  the trailing `user.message` delta, while any abnormal finish or process loss falls back to a fresh
  `session/new` with full stateless replay. Ephemeral mode is selected with `ephemeral: true` or
  `max_sessions_per_process: 0`. Setup and prompt phases have independent hard deadlines from
  `MA_ACP_HARNESSES_JSON`'s top-level `turn_timeout_seconds` (default 300, range
  1..=315360000), not the model `step_timeout`. Setup failures (including setup timeouts and
  retryable transport errors) may be
  retried without sending a prompt, but a failure after `session/prompt` dispatch (timeout,
  transport/stream error, unexpected stream end, or 5xx/429/connect failure) is terminal, reports
  `ACP prompt outcome unknown`, performs only bounded best-effort `session/cancel` and close
  cleanup, and never automatically opens a new session or replays the prompt. Standard model
  propagation uses `session/set_config_option` only
  when `session/new` advertises a `Model`-category (or id `model`) select option containing the
  requested model, and degrades gracefully on `-32601` or missing options. Standard ACP
  `usage_update.used`/`size` are context-window occupancy diagnostics (`AcpContextUsage`), never
  billable `input_tokens` or usage-ledger entries. Optional `session/prompt` result `usage`
  extensions (`inputTokens`/`outputTokens` and optional cached counts) are mapped into normal
  attempt, session, and usage-ledger accounting after removing the cached counts from the
  cache-inclusive `inputTokens` value; absent usage remains `None`.
  Observed external `tool_call`/`tool_call_update` updates are acp-scoped structured diagnostics
  (`AcpToolCallObservation`) and are never projected into canonical `agent.tool_use` /
  `agent.tool_result` events, preserving SDK event pairing and avoiding `MissingToolResult`.

- Loop guard: the built-in `native@1` driver runs with fixed `LoopGuardConfig::default()`
  thresholds—a soft corrective hint at 3 consecutive identical tool calls or 5 consecutive
  all-error tool rounds, and a hard step stop at 5 repeats or 7 error rounds. Evaluation scans only
  the trailing model-request rounds bounded by the effective hard thresholds (see
  [`crates/ma-harness/README.md`](../crates/ma-harness/README.md#loop-guard) and
  `crates/ma-harness/src/loop_guard.rs`). There is no per-agent, per-session, or server
  configuration path for these thresholds: `MA_*` environment variables and the admin harness
  binding endpoints do not change them, and the server registry constructs `native@1` with the
  default `NativeHarnessDriver`.
- Models provider profiles and normalization (ADR 0057):
  - `MA_MODEL_PROVIDERS_JSON` configures `anthropic` and `openai-compatible` profiles; the legacy
    `MA_MODEL_PROVIDER`/`MA_ANTHROPIC_API_KEY`/`MA_ANTHROPIC_BASE_URL` variables still produce one
    `anthropic` profile when unset. `MA_MODEL_PROVIDER` must name a profile in the effective set
    or configuration loading fails fast. Profile `api_key`/`api_key_env` are mutually exclusive;
    anonymous profiles send no auth header. Each profile may also set an optional `catalog` block:
    `protocol` (`anthropic` or `openai-compatible`), optional `base_url` (inherits the profile),
    optional mutually exclusive `api_key`/`api_key_env` (inherits the profile key when omitted),
    optional `list_models` (inherits the profile flag), and optional openai-compatible `path`
    (`/`-prefixed, no query/fragment/whitespace/empty or dot segments). When `catalog.base_url`
    targets a different host than the inference profile, set `catalog.api_key` or
    `catalog.api_key_env` explicitly so the inference key is not sent to a third-party host.
    Top-level `models` remains the explicit fallback catalog; profiles without `catalog` behave
    exactly as before.
  - Runtide extension: `provider=<id>` on both Models routes selects a configured profile and adds no
    public JSON field or path. Empty or duplicate `provider` values return `400`; unknown profile
    ids return `404 not_found_error` with `model provider not found`; omitted uses the default
    provider; other unknown query parameters remain `400`.
  - Anthropic catalog adapters with `list_models=true` proxy `/v1/models` and
    `/v1/models/{model_id}` with the existing cursor/limit/`beta=true` forwarding and unchanged
    envelopes/model objects. The effective `list_models=false`, or native `404`/`405`/`501` with a
    non-empty explicit `models` list, serves the normalized explicit catalog. Without explicit
    models those statuses return `not_found_error`: `model provider does not support listing
    models` for list and `model not found` for retrieve; this intentionally reclassifies upstream
    `405`/`501` from the previous `api_error` alongside the existing `404` behavior. Authentication,
    permission, rate limit, 5xx, network, timeout, redirect, oversized, and malformed responses
    never fall back.
  - OpenAI-compatible catalog adapters normalize the base URL (trimming trailing `/`) and query an
    explicit `catalog.path` when set, `<base>/models` when the base path ends in `/v1`, and
    otherwise try `<base>/v1/models` then `<base>/models`, continuing to the next candidate only on
    `404`/`405`/`501`. They send `Accept: application/json` and `Authorization: Bearer <key>` only
    when a key is configured, and accept standard `data[]` (preferred when a response contains both
    `data` and `models`), `models[]`, and `models` maps (object, string, or `null` values; string
    values are display names, with blank strings and `null` falling back to the id). Without
    explicit models, unsupported endpoints return route-specific `not_found_error` messages (`model
    provider does not support listing models` for list, `model not found` for retrieve). Malformed
    entries or ids fail with `model provider returned an invalid model list` rather than returning
    an empty or partial list.
  - Normalized models contain exactly the pinned required `ModelInfo` fields: `id` (provider-local,
    no `/`), `type: "model"`, `display_name` (provider `display_name` or `name`, otherwise the id),
    `created_at` (valid RFC3339 preserved; otherwise epoch sentinel `1970-01-01T00:00:00Z`),
    `max_input_tokens: null`, `max_tokens: null`, and `capabilities: null`. With `beta=true`,
    `allowed_fallback_models: null` is also present; non-beta responses omit that field.
  - Normalized catalogs sort and deduplicate by id and paginate locally with
    `before_id`/`after_id`/`limit` (`1..=1000`, default `20`); empty pages use `first_id: null`,
    `last_id: null`, `has_more: false`; unknown cursors return `400 invalid_request_error`.
    Catalog resolution order is live provider-native discovery, fresh in-process cache (5 minutes
    per provider id, bounded 64 entries), ETag revalidation of the retained last-good catalog
    (`304 Not Modified` refreshes the TTL), then explicit `models`. Native Anthropic passthrough is
    not cached. Failures and empty lists never overwrite last-good; an empty successful response
    serves last-good when present and otherwise returns an empty envelope without fabricating ids.
    Explicit fallback does not overwrite a discovered last-good cache entry. When native list
    discovery returns `404`/`405`/`501` for every candidate, the provider is marked unsupported for
    a bounded 60-second TTL in a separate bounded 64-entry table; single-resource retrieve requests
    never set this marker (an Anthropic retrieve `404`/`405`/`501`, such as a missing model, and an
    OpenAI-compatible candidate chain triggered by retrieve follow retrieve fallback rules without
    marking the provider). Within that TTL list and get skip upstream discovery and serve explicit
    `models` directly (or the route-specific `not_found_error` without explicit models). The marker
    is cleared by successful list discovery/revalidation and is never set for authentication,
    permission, rate-limit, 5xx, network, timeout, redirect, oversized, or malformed-response
    failures.
  - Each upstream Models request has a 10-second per-request timeout (each candidate is bounded
    independently, so the automatic two-candidate OpenAI-compatible chain can take up to about
    20 seconds in the worst case), a 2 MiB streamed response body limit, and redirects disabled.
    Errors use fixed phrases without keys, provider URLs, or upstream bodies.
  - Scope: OpenAI-compatible inference (`/v1/messages`/streaming) is not supported; configured
    `openai-compatible` profiles are catalog-only and reject inference as a non-retryable provider
    configuration failure. Catalog protocol `openai-compatible` only describes model-list discovery
    and does not imply OpenAI inference (Responses or Chat Completions). Anthropic-protocol
    profiles can route inference by configured id prefix. `POST /v1/complete` keeps legacy
    Anthropic default-provider semantics.
- Workspace API keys are issued by `ma-server bootstrap` or canonical `POST /v1/runtide/admin/api_keys` (see [`admin-api.md`](admin-api.md)); there is no hosted Console.
- Pagination envelopes follow per-resource upstream shapes: some lists omit `next_page`, some
  return `next_page: null`, and skills list also returns `has_more`.
- Metadata patches use shared `merge_metadata` semantics across resources: a string value
  (including an empty string) upserts the key and only `null` deletes it; omitted keys are
  preserved. This deliberately differs from the upstream environment-metadata prose that
  describes empty-string deletion.
- Work metadata patches accept at most 16 keys with key length ≤64 and string values ≤512 characters; `null` deletes a key.
- `mcp_oauth_validate` is probe-first: a 2xx MCP initialize probe returns `valid` without calling
  the token endpoint; 401/403 triggers refresh when configured, and transport/429/5xx/redirect
  outcomes report `unknown` with scrubbed captures. OAuth refresh persists rotated tokens through a
  database lease and CAS before use; see ADR 0030.
- MCP tool discovery and deferred exposure are bounded and fail-closed (ADR 0053 Phases 1-3):
  unusually large but legitimate MCP servers may be rejected unless deployment limits are raised,
  exceeding limits fails discovery and terminates the session through
  `mcp_connection_failed_error` rather than truncating the catalog or returning an empty list,
  and descriptions are Unicode-sanitized and truncated while tool names are never renamed.
  Transient discovery failures (connection, DNS, transport, and overall discovery timeout) do not
  terminate the session (ADR 0054): the harness emits a non-terminal `session.error` with
  `mcp_connection_failed_error`, `retry_status: {"type": "retrying"}`, and `mcp_server_name` for
  each degraded server, continues the step with the remaining servers, and retries discovery on
  the next step/turn. Incomplete discovery does not persist a new internal exposure baseline
  (a matching existing baseline remains applied; otherwise available eager tools are used).
  Authentication, OAuth definitive refresh, URL/SSRF/credential policy, configuration, malformed
  credential URL, multiple matching credentials, and `MA_MCP_*` discovery limit failures remain
  terminal. No public wire fields or session event types are added.
  Discovery runs from the harness step path on cache misses. Successful discovery is cached per
  workspace/canonical URL/credential binding/token fingerprint with
  `MA_MCP_LIST_CACHE_TTL_SECONDS` (default 60, `0` disables) and global LRU caps
  `MA_MCP_LIST_CACHE_MAX_BYTES` (64 MiB) and `MA_MCP_LIST_CACHE_MAX_ENTRIES` (256); failed
  discovery is not cached, eviction only causes rediscovery, and `tools/list_changed`
  notifications are not subscribed. MCP exposure mode and thresholds are deployment configuration
  only (`MA_MCP_LOAD_MODE`, `MA_MCP_MAX_EAGER_TOOLS`, `MA_MCP_MAX_EAGER_CATALOG_BYTES`,
  `MA_MCP_SERVER_POLICIES_JSON`) and add no fields to the public agents, sessions, tools, or
  events schemas. Under the default `auto` mode, large catalogs are deferred per thread; when any
  server is deferred, the model request and canonical session event stream can contain Runtide's
  internal `search_mcp_tools` and `select_mcp_tools` tools (reserved names, no new session event
  types, only in deferred mode) recorded as canonical `agent.tool_use`/`agent.tool_result` with
  `evaluated_permission: "allow"` when executed and completed `builtin` tool-call rows. A reserved
  meta-tool name invoked on a thread without a deferred exposure plan is recorded with
  `evaluated_permission: "deny"` and returns a fail-closed error result. Active deferred tool
  selection is persisted internally in `harness_mcp_tool_state` in the same commit; agent
  tool/MCP snapshot updates reset it and compaction clears the active set. Calls to inactive
  deferred MCP tools fail closed with an error result instructing the model to call
  `select_mcp_tools` first; active and eager MCP tools keep the existing canonical MCP event and
  permission behavior. Clients consuming session events should tolerate these reserved internal
  tool names.
- Deployment schedules use a strict 5-field POSIX cron parser with IANA timezones. Archived
  deployments render `status: "active"` with `archived_at` set and empty `upcoming_runs_at`.
  Background ticks run per server replica and each active scheduled deployment considers at most
  20 occurrences per tick, oldest-first, between its last run (or schedule anchor, else creation
  time) and the tick time. Recovery after downtime is bounded catch-up: due occurrences fire
  oldest-first, and a claim advances `schedule_last_run_at` to the tick time, so when more than 20
  occurrences are pending, the oldest 20 fire in that tick and the remaining pending occurrences
  from that backlog are skipped rather than retried on later ticks. A batch that includes a
  candidate whose deterministic 0-29 second per-occurrence jitter has not elapsed is deferred to a
  later tick instead of advancing past it. Each occurrence is claimed atomically and deduplicated
  on its unjittered scheduled time across replicas and restarts; pending runs older than 300
  seconds are swept to `unknown_error` and their occurrence is not retried. Failed scheduled runs
  record their error and later occurrences in the batch continue, except errors other than
  `session_rate_limited_error` and `session_creation_rejected_error` auto-pause the deployment and
  stop the batch, while those two leave it active. `POST /v1/deployments/{id}/run` executes
  synchronously and returns a completed or failed run with HTTP 200. Deployment params reject
  `budget` because it is absent from the pinned schema.
- `/v1/models` serves the configured provider profiles (ADR 0057, including its catalog discovery
  amendment): optional per-profile `catalog` blocks decouple discovery from the inference protocol;
  Anthropic catalog passthrough or normalized OpenAI-compatible catalog discovery with candidate
  endpoints, explicit model fallbacks, local pagination, a 5-minute per-provider cache with
  ETag/last-good retention, and a 60-second unsupported-listing marker, selected by default
  provider or the Runtide `provider=<id>` query extension; an unconfigured provider returns a typed
  server error and failures never fabricate an empty list. `anthropic-beta` is optional on Models
  routes for official SDK compatibility.
- Dreams execute through the server background executor (ADR 0062): each tick claims pending or
  lease-expired running dreams in unarchived workspaces with `FOR UPDATE SKIP LOCKED`, a
  `claim_generation` fence, and at most 3 claim attempts (`dream_execution_exhausted` thereafter).
  After claiming a lease and before reading inputs or calling the model, the executor re-checks the
  recorded creator's `view` access to every input under the current isolation profile (an active,
  non-disabled human member, a non-disabled service account, or a null creator over owner-null
  inputs only); a denial fails the dream with `dream_authorization_failed`, zero usage, no output,
  and an `authorization_revoked` `dream_executor` audit in the same fenced transaction. Once the
  check passes, in-flight model work completes under normal lease and cancellation rules. Dream
  executor ticks skip claiming and already claimed work abandons without input reads, model calls,
  or results while the process isolation guard does not confirm a matching database marker; Dreams
  remain pending/running until the guard matches again.
  Inputs are re-validated at execution and read deterministically with bounded truncation
  (missing/archived inputs fail with `dream_input_missing`/`dream_input_archived`). The workspace
  token budget is checked before input reading or model calls (`dream_budget_exceeded`). The model
  is resolved from the dream `model` JSON and called with no tools and 4096 max tokens under the
  existing harness lease TTL, model timeout, and attempt settings; cancellation and lease loss stop
  execution without writing results. Completion creates one new workspace memory store named
  `Dream <dream_id>` (owner pair and `created_by_principal_id` inherited from the Dream, never the
  executor) with a single `/dream.md` memory and version in the same transaction as the
  fenced dream update, then records usage on the dream and in `usage_ledger` (`session_id`
  `sys:v1/dreams`, attempt id `dream_<dream_id>_<claim_generation>`). Empty or >102400-byte output
  fails with `dream_output_empty`/`dream_output_too_large`; provider failure or retry exhaustion
  fails with `dream_model_error` and sanitized bounded messages. `POST /v1/complete` proxies the
  configured provider's legacy completion endpoint and rejects streaming.
- `POST /v1/complete` accounting is an operational extension layered on the provider proxy:
  - Usage comes from the provider response's top-level `usage` object when it has at least one
    valid non-negative integer token count (including nested `cache_creation` buckets). Omitted
    recognized fields are recorded as `0` with the same `TokenUsage::from_json` semantics as the
    harness; the server does not infer or fabricate missing fields. When `usage` is absent or
    malformed, the server estimates `input_tokens` from the request `prompt` and `output_tokens`
    from the response `completion` with the shared text-token estimator, logs a warning containing
    only the fallback status and response key names, and records the estimate. The ledger row has
    no estimated/measured marker; admin cost reports cannot distinguish the two.
  - Rows are written only after the provider response validates and use provider id `anthropic`,
    the response `model` for pricing, the fixed sentinel `session_id` `sys:v1/complete`, and
    `attempt_id` `compl_<workspace id>_<upstream completion id>`. The workspace id keeps identical
    upstream completion ids from different workspaces from colliding under the global
    `usage_ledger.attempt_id` unique constraint. The sentinel is not a real session: it appears as
    its own row in admin `GET /v1/runtide/admin/usage` `by_session`, while `sessions.usage` and
    thread usage remain harness-model-attempt only. Reusing the same upstream completion id within
    one workspace is a no-op via the `usage_ledger.attempt_id` unique constraint. An
    `Idempotency-Key` replay returns the stored response without calling the provider or writing
    another ledger row.
  - The workspace monthly token budget is checked after request validation and before the provider
    call; a reached budget returns `429 rate_limit_error` and skips the provider. Like the harness
    path, enforcement is check-before-call and record-after-response, so concurrent requests can
    slightly overshoot the configured budget. The shared request pipeline stores every non-5xx
    response for 24 hours under an `Idempotency-Key`, so a budget `429` is replayed for that key
    until the record expires; retrying after the budget is raised requires a new key.
  - A ledger write failure is logged at error level and the already-produced `200` completion
    response is still returned; the response wire shape is unchanged and never exposes usage.
- Tunnel create ignores caller-supplied domains (the request has no domain field) and assigns a
  globally unique generated domain; revealing or rotating a token on an archived tunnel returns a
  conflict error, archiving a tunnel also archives its certificates, and registering a CA
  certificate checks its X.509 validity window against the server's current UTC time. Tunnel
  support is control-plane only: no connector or data-plane runtime serves MCP traffic through the
  generated `t-*.tunnels...` domains. User-profile enrollment URL creation stores only the token hash and
  24-hour expiry and returns `{base}/user-profiles/enrollment/{token}` using the effective enrollment
  base URL (`MA_ENROLLMENT_BASE_URL`, falling back to the resolved server base URL:
  `MA_SERVER_BASE_URL`, then `MA_BASE_URL` when unset or blank, then the `http://127.0.0.1:8080`
  default). Config loading validates that base URL at startup (rejecting non-http(s) URLs,
  credentials, query, and fragment; the production profile requires https), while the issuance
  handler revalidates the in-memory value as a defense-in-depth guard and returns `500 api_error`
  before generating a token or inserting a row if it is empty or invalid. Runtide serves the
  matching public `GET /user-profiles/enrollment/{token}` (read-only pending context) and
  `POST /user-profiles/enrollment/{token}/complete` (single-use atomic completion with audit). Both
  routes are outside `/v1`, require no API key or beta header, use the shared pre-authentication
  limiter, return `Cache-Control: no-store`, and return the same `404 not_found_error` for unknown,
  malformed, expired, consumed, or archived-Workspace tokens. Completion never mutates profile
  fields or trust grants. Expired or consumed enrollment rows are not pruned automatically by the
  retention job; rows remain until the owning user profile or workspace is deleted (cascade).
- Session-scoped output artifacts are not exposed: there is no `/v1/sessions/{id}/outputs` route,
  no `/mnt/session/outputs` capture/index path, and no such operation in the pinned OpenAPI. Current
  file/artifact surfaces are Files (direct client upload/download), session resources (file mounts
  `/mnt/session/uploads/*` and `read_write` memory mounts whose agent-generated files write back to
  the memory store), session events (content blocks referencing Files via `BlobStore`), and dream
  completion writing a new memory store holding one memory at `/dream.md`.
- Production HTTPS guards reject non-https server public base URL (`MA_SERVER_BASE_URL`),
  enrollment base URL (`MA_ENROLLMENT_BASE_URL`, falling back to the server base URL), OIDC
  issuer/JWKS, Vault address, S3 endpoint, and OTLP endpoint; S3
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
- Proxied container egress trusts the ephemeral per-session CA through the standard client CA
  environment variables `SSL_CERT_FILE`, `GIT_SSL_CAINFO`, `NODE_EXTRA_CA_CERTS`,
  `REQUESTS_CA_BUNDLE`, `CURL_CA_BUNDLE`, and `PIP_CERT` pointing at the read-only
  `/run/runtide/ca.pem`; the container root filesystem is read-only, so the system trust store is
  not modified and clients that ignore these variables still fail TLS verification (ADR 0051).
- Skills content download returns the stored zip built from the uploaded files; files must share a
  top-level directory containing `SKILL.md`.
- Skills list accepts `source=custom` and `source=anthropic`; `source=anthropic` always returns an
  empty collection because Runtide stores only custom skills, and other source values return
  `400 invalid_request_error`.
- Skill responses carry both the pinned-spec field names and the official TypeScript SDK aliases
  (`display_title`/`display_name`, `latest_version`/`latest_version_id`) while the pinned spec and
  SDK versions carry different names (ADR 0012).
- Cloud environments are rejected; only `self_hosted` is supported.
- Official TypeScript, Python, Go, and Java client SDK smokes, Tier 2 C#, Ruby, and PHP client SDK
  smokes, and the official Python, TypeScript, Go `EnvironmentWorker` + `ant` CLI worker smokes run
  in CI against a local mock model provider, along with the pinned OpenAPI surface and
  dependency/image pin checks (`make spec-check`) and a real MinIO/S3 integration test against the
  MinIO digest pinned in `spec/pins.md`; `v*` tag pushes run the release checks above. The weekly
  and manually dispatched upstream drift workflow reports live SDK/CLI drift and configured
  OpenAPI digest drift (ADR 0032), recording the OpenAPI check as skipped when
  `RUNTIDE_UPSTREAM_OPENAPI_URL` is unconfigured; check the latest workflow run/job summary for
  current drift status rather than assuming pins are current.
- The local subprocess sandbox and local KMS implementation are development-only; the `production`
  deployment profile requires Vault Transit KMS + S3 blobs on the server and `container` or
  `kubernetes` sandbox + an https server URL on the worker, and rejects local providers. The `ma-worker` local sandbox
  confines built-in file tools with descriptor-relative no-follow walks (symlink and path-swap
  escapes are rejected) and executes `bash` in a persistent per-claim shell with process-group
  timeout/cancellation, `restart`, and Gone-until-restart semantics (ADR 0050; sanitized baseline
  environment including `PS1`/`PS2`/`TERM`/`HISTFILE`), but it is not a hardened OS sandbox
  (`LocalProcess` isolation, no read-only mount, resource-limit, or egress enforcement).
  The container provider runs one persistent session container per claimed work item and reuses
  it across `bash` tool calls; containers carry `runtide.managed`, `runtide.worker_id`,
  `runtide.work_id`, and `runtide.claim_generation` labels and are reused only for an exact active
  claim (stale generations are removed, never adopted). Containers run with CPU/memory/PID limits,
  a runtime storage quota (`--storage-opt size=<disk_mb>m`, failing closed if the runtime rejects
  it), read-only mounts, and `none` egress by default (file tools keep the confined host-side
  workspace that is bind-mounted into the container). `proxied` egress adds a per-session internal
  network with DNS pinned to `127.0.0.1`, a host-side ephemeral-CA credential-injecting HTTP(S)
  proxy bound to the network gateway at a fixed port, exact allowlist/SSRF/path checks, and the
  ADR 0042 host firewall acknowledgement; the container receives the proxy URL variables and the
  read-only public CA path through `SSL_CERT_FILE`, `GIT_SSL_CAINFO`, `NODE_EXTRA_CA_CERTS`,
  `REQUESTS_CA_BUNDLE`, `CURL_CA_BUNDLE`, and `PIP_CERT` (ADR 0051), while the root filesystem
  stays read-only and the system trust store is not modified; real upstream credentials stay
  host-side. Bash runs in one long-lived interactive shell process through `docker exec -i` or the
  Docker API exec endpoint with attached stdin (`attach_stdin: true`); each shell records its pid file, and
  timeout, cancellation, exit, restart, or cleanup kills the shell and background jobs through the
  existing kill exec without removing the healthy container. A timeout/cancel/exit/transport loss
  marks the shell gone and subsequent calls are refused until `restart: true`; the container is
  reused across bash calls, while work completion, stop, lease loss, idle reclamation,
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
  quota cleanup, and bounded removal, executing `bash` in one long-lived shell over the Kubernetes
  `pods/exec` WebSocket subresource with `stdin=true` channel-0 client frames and mounting only
  that sandbox's workdir and sealed read-only mirrors by `subPath`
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
