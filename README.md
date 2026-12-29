<p align="center">
  <img src="docs/assets/logo.svg" alt="Runtide" width="84" height="84" />
</p>

<h1 align="center">Runtide</h1>

<p align="center">
  <strong>High-density Rust control plane and embeddable harness for the Claude Managed Agents API.</strong>
</p>

<p align="center">
  <a href="LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue.svg" /></a>
  <a href="rust-toolchain.toml"><img alt="Rust 1.100" src="https://img.shields.io/badge/rust-1.100-orange.svg" /></a>
  <a href="docs/compatibility.md"><img alt="OpenAPI Surface 113/121" src="https://img.shields.io/badge/OpenAPI-113%2F121%20ops-0ea5e9.svg" /></a>
  <a href="https://github.com/runtide-ai/runtide/discussions"><img alt="Discussions" src="https://img.shields.io/badge/discussions-GitHub-181717.svg" /></a>
</p>

Runtide is a self-hosted Rust implementation of the [Claude Managed Agents API](https://platform.claude.com/docs/en/api/http/beta/agents):
a stateless control plane, durable append-only event log, pluggable harness runtime, and official
Environment Work queue. Three binaries (`ma-server`, `ma-worker`, and the optional
`ma-worker-launcher`) backed by **PostgreSQL** and **S3-compatible object storage** — no Kafka, no
Redis, and no separate AI gateway required.

> **Drop-in SDK compatibility:** point an official Anthropic SDK's `base_url` at Runtide, pass a
> workspace API key and the `managed-agents-2026-04-01` beta header, and run without proxies or
> custom clients.

```python
from anthropic import Anthropic

client = Anthropic(
    base_url="http://127.0.0.1:8080",
    api_key="ma_key_...",
    default_headers={"anthropic-beta": "managed-agents-2026-04-01"},
)

agent = client.beta.agents.create(
    name="ops-assistant",
    model="claude-sonnet-4-6",
    tools=[{"type": "agent_toolset_20260401"}],
)
```

---

## Architecture

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg" />
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-light.svg" />
  <img alt="Runtide architecture: Official Anthropic SDKs and CLI tools talk to the stateless Rust ma-server control plane (REST & SSE API, pluggable native@1 and Zed ACP v1 harness runtime, server-side MCP with Vault credential injection), backed by PostgreSQL with forced RLS, S3/local blob storage, and Vault Transit KMS, executing tools in external ma-worker sandboxes and calling model providers." src="docs/assets/architecture-light.svg" width="100%" />
</picture>

---

## What Runtide provides

| Area | Implemented capabilities |
| --- | --- |
| **Wire & SDK contract** | 113 pinned OpenAPI operations across 14 resource groups (`agents`, `complete`, `deployment_runs`, `deployments`, `dreams`, `environments`, `files`, `memory_stores`, `models`, `sessions`, `skills`, `tunnels`, `user_profiles`, `vaults`; only `v1/messages` is out of scope). CI-verified against official Tier 1 (TS, Python, Go, Java) and Tier 2 (C#, Ruby, PHP) SDKs plus official `EnvironmentWorker` & `ant` CLI smokes. |
| **Multi-tenancy & security** | Forced PostgreSQL Row-Level Security (RLS) with request workspace scoping, composite tenant foreign keys, PgBouncer transaction pooling, Vault Transit KMS envelope encryption with multi-version DEK rotation, global OIDC users with workspace memberships, invitations, and current-context endpoints, non-authorizing `x-runtide-workspace-id` selector/claim/assertion semantics, owner-role guards, narrow security-definer identity helpers with retired OIDC JIT provisioning, RBAC principals/service accounts, audit logs, and zero `unsafe` / `panic` production Rust lints. |
| **Dual-track harness** | Built-in durable `native@1` server loop (append-only context compaction checkpoints, prompt caching, loop guard, HITL `always_ask`, custom tools, retries, lease fencing) — also embeddable standalone via [`ma-harness`](crates/ma-harness/README.md) (`--no-default-features --features local-runner`) — plus a multiplexed standard **Zed ACP v1** stdio/HTTP process pool for external harnesses (Codex, Claude Code, OpenCode, and others). |
| **Isolated execution** | Official Environment Work queue (`queued` → `starting` → `active` → `stopping` → `stopped`) with claim-bound session tokens, resource hydration (files, skills, memory write-back with CAS, GitHub clone/checkout), persistent session containers via Docker API (`bollard`) with a credential-injecting egress proxy, and a Kubernetes Pod sandbox provider. Local subprocess sandbox is development-only and refused in `production`. |
| **Worker auto-launch** | Optional server-owned desired-state and launch reconciliation for self-hosted Environment workers (ADR 0067): Workspace extension routes (`PUT .../worker-desired-state`, `GET .../worker-status`, `POST .../worker-retry`), an internal `/internal/launcher/**` API with `ma_lau_...` credential digests, launch-bound environment credentials, lease/fencing, presence-backed `online` attribution, crash-loop backoff, and the `ma-worker-launcher` binary (`local-process`/`external-spec` profiles, work root, orphan reaper, `/healthz`/`/metrics` probes) with opt-in Helm wiring. Disabled by default (`MA_WORKER_LAUNCH_ENABLED=false`, `launcher.enabled=false`); pinned `/v1/**` shapes are unchanged. |
| **Operations** | `make quickstart`, `ma-server doctor`, declarative `runtide.toml`, Prometheus `/metrics`, OTLP traces, per-workspace rate limits/quotas/token budgets/cost reports, retention & tombstone sweeps, backup/PITR/restore-drill tooling (`deploy/backup/`), and a hardened Helm chart (`charts/runtide/` with HPA, PDB, NetworkPolicy, ServiceMonitor/PodMonitor, and pre-upgrade migration hook). |

Workspace archiving is available through the owner-only
`POST /v1/runtide/admin/workspaces/archive` route (no unarchive or delete): archived Workspaces
enforce the access gate for human OIDC and workspace API key requests, return environment-key poll
HTTP `200` JSON `null`, keep already-claimed work settlable, and deny new sessions, turns, work, and
scheduling. Organization management, SAML/SCIM, and owner transfer are not implemented.

---

## Quickstart

Requires Docker with Compose v2, `curl`, and `python3` (development profile; Rust `1.100.1` is
pinned in `rust-toolchain.toml` for local builds).

### One-command local stack

```bash
git clone https://github.com/runtide-ai/runtide.git
cd runtide
make quickstart
```

This starts PostgreSQL, runs migrations, bootstraps an admin workspace, starts `ma-server` with
worker auto-launch enabled and `ma-worker-launcher`, requests an auto-launched local development
`ma-worker`, and prints `RUNTIDE_BASE_URL`, `RUNTIDE_API_KEY`, and `RUNTIDE_ENVIRONMENT_ID`.
Stop with `docker compose --profile app --profile worker down`.

Run the starter kits with the printed values (set `MA_ANTHROPIC_API_KEY` before starting the stack
for live model turns; no mock model provider is bundled):

```bash
python3 -m pip install anthropic
python3 examples/starter-kits/python/hello_session.py
```

Runnable TypeScript, Python HITL approval, and Zed ACP templates live in
[`examples/starter-kits/`](examples/starter-kits/README.md).

### Manual local development

```bash
make hooks                 # install repository git hooks
cp .env.example .env
set -a && source .env && set +a
make db-up                 # start Postgres on localhost:5432
make migrate               # apply migrations (ma-server migrate)
cargo run -p ma-server -- bootstrap --workspace-name dev   # prints one API key once
make run-server            # serves :8080; requires MA_KMS_MASTER_KEY from .env
make doctor                # inspect effective configuration and DB readiness
```

```bash
curl -sS localhost:8080/healthz
curl -sS localhost:8080/readyz
curl -sS localhost:8080/v1/agents \
  -H "x-api-key: $MA_API_KEY" \
  -H "anthropic-beta: managed-agents-2026-04-01" \
  -H "anthropic-version: 2023-06-01"
```

### Production configuration

The checked-in defaults are for local development. Before deploying, start from the 12-item
checklist at the top of [`.env.example`](.env.example) and follow
[`docs/deployment-topology.md`](docs/deployment-topology.md) and
[`docs/production-validation.md`](docs/production-validation.md).

| Layer | Use it for | Examples |
| --- | --- | --- |
| **Core required** | A production server and worker; a partial configuration fails closed | `MA_DEPLOYMENT_PROFILE=production`, three database roles (`MA_DATABASE_URL`, `MA_DATABASE_BACKGROUND_URL`, `MA_DATABASE_MIGRATE_URL`), `MA_SERVER_BASE_URL`, Vault Transit (`MA_KMS_*`/`MA_VAULT_*`), S3 (`MA_BLOB_BACKEND`/`MA_S3_*`), model provider credentials, sandbox provider/image, OIDC (all or none), `MA_METRICS_TOKEN` |
| **Common operational tuning** | Capacity, timeouts, limits, optional features | pool sizes and timeouts, HTTP transport bounds, retention, harness/MCP/web limits, worker concurrency, optional auto-launch |
| **Advanced/internal** | Experimental extensions, test hooks, low-level egress internals | tunnels (`MA_TUNNELS_ENABLED`), sandbox egress proxy tuning, E2E test gates, OAuth/refresh internals |

The Helm chart is the recommended production source of truth: chart values render the ConfigMaps
and Secrets, and `ma-server doctor`, `ma-server config check`, and
`scripts/validate-production-deployment.sh` verify the effective configuration.

#### TOML vs environment variables

| Binary | Configuration input | Notes |
| --- | --- | --- |
| `ma-server` | `runtide.toml` (flat TOML subset), `MA_*` environment variables, CLI flags | Precedence: defaults < file < environment < CLI. Copy [`runtide.toml.example`](runtide.toml.example); table headers and TOML arrays are rejected, and keys map one-to-one to `MA_*` variables. The file must be a regular non-symlink file with mode `0600` in production. |
| `ma-worker-launcher` | `runtide-launcher.toml` (tables and `[[profiles]]`), `MA_LAUNCHER_*`, `--config` | See the launcher ConfigMap template in [`docs/helm.md`](docs/helm.md). |
| `ma-worker` | CLI flags and `MA_WORKER_*` / `MA_SANDBOX_*` environment variables | Does not read `runtide.toml` or env files; inject settings through the process environment/ConfigMap. |

`ma-server config check --config runtide.toml --explain` reports every effective value and its
source (`default`, `file`, `env`, or `cli`). Existing environment-based deployments can keep using
`.env`; TOML is an alternative for the same server keys, not an additional layer.

---

## Measured local benchmarks

Single-host release measurements on Apple M3 (8 cores, 16 GiB RAM, local PostgreSQL 17, mock model
endpoint; see [`docs/benchmarks.md`](docs/benchmarks.md) for full methodology, raw JSON outputs,
and limitations):

| Workload | Result | Server peak RSS | PG connections |
| --- | --- | --- | --- |
| Batched event append (`16 × 250 × 4`, conc. 16) | **13,570 events/s** (p50 4.0 ms, p99 22.8 ms) | ~18.5 MiB | 18 total / 7 active |
| Cross-replica SSE fan-out (`8 × 4 × 50`) | **4,620 deliveries/s** (p99 **0.40 ms**) | ~20.6 MiB | 27 total (2 replicas) |
| `Last-Event-ID` reconnect replay (20 events) | p99 **1.50 ms** (0 errors) | — | — |
| Concurrent active harness turns (`1,000` live streams) | **1,000 / 0 errors**, 5.88% DB interrupt ratio | **~375 MiB** | 66 total |

---

## Status

Runtide is currently on the **`0.x` release line** (following SemVer `0.x` while the upstream
Anthropic `managed-agents-2026-04-01` beta API continues to evolve). All core production controls
— forced PostgreSQL RLS, Vault Transit KMS envelope encryption, S3 object storage, HTTPS-only
production profile guards, and isolated Docker/Kubernetes sandboxes — are implemented and enforced
by CI. Before serving critical traffic on your own infrastructure, run the bundled operator
verification scripts (`scripts/validate-production-deployment.sh`, `scripts/validate-sandbox.sh`,
and `scripts/restore-drill.sh`) against your target cluster. See
[`docs/release-checklist.md`](docs/release-checklist.md), [`docs/security-review.md`](docs/security-review.md),
and [`docs/roadmap.md`](docs/roadmap.md).

---

## Workspace layout

| Crate | Responsibility |
| --- | --- |
| `crates/ma-tls` | Shared rustls `ring` crypto-provider initialization |
| `crates/ma-probe` | Shared HTTP/1.1 probe and metrics listener server for worker and launcher processes |
| `crates/ma-api` | Wire types, strict DTO validation, Anthropic error envelope, identifiers |
| `crates/ma-domain` | Pure domain state machines: identity, session status, work state |
| `crates/ma-harness` | Standalone event-sourced harness kernel: canonical events, context projection, compaction, loop guard, tool policy, MCP client, Zed ACP v1 pool, `local-runner` |
| `crates/ma-provider` | Provider routing and Anthropic Messages adapter behind the `opencode-ai` ACL |
| `crates/ma-store` | Postgres pools, forced RLS, migrations, `object_store` blobs (local + S3), KMS envelopes, idempotency, audit, harness persistence/leases |
| `crates/ma-runtime` | Axum-free server runtime primitives (ADR 0073): typed configuration, doctor, isolation guards, claim fence liveness monitor, harness dispatcher, MCP runtime and OAuth, deployment scheduler, dream executor, event materialization, session fan-out, rate limits, metrics/observability |
| `crates/ma-http` | Axum HTTP/SSE boundary: router, resource handlers, auth middleware, authz guards, Anthropic error envelope, worker-launch operation routes |
| `crates/ma-admin` | Administrative CLI commands (`bootstrap`, `migrate`, `validate-constraints`, `replay-tombstones`, `doctor`, `config`, `api-key`, `env-key`, `workspace`, plus the `admin` alias group) and startup argument parsing shared by the `ma-server` binary |
| `crates/ma-server` | Binary composition root: serve lifecycle (HTTP/SSE listener, shutdown signals), worker-launch sweep, and wiring of the `ma-runtime`, `ma-http`, and `ma-admin` layers |
| `crates/ma-worker` | Official-protocol environment worker, resource hydration, session containers, egress proxy, Kubernetes Pod & local sandbox providers |
| `crates/ma-worker-launcher` | Optional environment worker auto-launch reconciler: TOML profiles, `local-process`/`external-spec` providers, per-launch work root, reaper, and probe/metrics listener |

## Development & validation

```bash
make check     # fmt-check, clippy, tests, rustdoc, license, env-doc, spec/pin, and hygiene checks
make deny      # cargo-deny (advisories, bans, licenses, sources)
make coverage  # line coverage gate + per-crate ratchet (requires cargo-llvm-cov)
make db-up     # local Postgres for full integration and coverage suites
```

## Documentation

- [`docs/architecture.md`](docs/architecture.md) — component model, tenancy, persistence, and execution lanes
- [`docs/compatibility.md`](docs/compatibility.md) — Anthropic API & official worker compatibility contract
- [`docs/benchmarks.md`](docs/benchmarks.md) — reproducible release-build benchmarks and raw outputs
- [`docs/deployment-topology.md`](docs/deployment-topology.md) — recommended production topology, supported combinations, and first-run path
- [`docs/capacity-and-failure.md`](docs/capacity-and-failure.md) — capacity and failure acceptance matrix
- [`docs/helm.md`](docs/helm.md) — Kubernetes deployment with `charts/runtide`
- [`docs/backup-restore.md`](docs/backup-restore.md) — backup sets, WAL archiving, and PITR restore drills
- [`docs/adr/`](docs/adr/README.md) — architecture decision records
- [`crates/ma-harness/README.md`](crates/ma-harness/README.md) — embedding `ma-harness` as a standalone Rust microkernel
- [`CONTRIBUTING.md`](CONTRIBUTING.md) · [`SECURITY.md`](SECURITY.md) · [`CODE_OF_CONDUCT.md`](CODE_OF_CONDUCT.md)

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
