# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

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

### Fixed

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
  `examples/starter-kits/`, optional Compose `--profile web` integration for `runtide-web`,
  reproducible release benchmarks (`docs/benchmarks.md`), backup/PITR/restore-drill tooling
  (`deploy/backup/`), and a hardened Helm chart (`charts/runtide/`).
