# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
