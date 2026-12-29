# Server runtime split: module ownership and background-task inventory

Companion implementation inventory for [ADR 0073](../adr/0073-server-runtime-http-admin-crate-split.md), with ownership clarifications recorded in [ADR 0075](../adr/0075-runtime-owned-configuration-and-diagnostics.md).
This page records the current `ma-server` seams and the concurrency evidence each background
task relies on. It is a map for the crate extraction, not a new runtime design.

## Target ownership

| Current crate/path | Final crate | Notes |
| --- | --- | --- |
| `serve.rs`, `serve_runtime/assembly.rs`, `serve_runtime/workers.rs`, `main.rs` | `ma-server` | Composition root, adapter selection, `main` |
| `worker_launch_sweep.rs` wrapper | `ma-server` | Calls `ma_runtime::worker_launch_sweep` and records the Prometheus counter |
| `router.rs`, `router/`, `handlers/`, `middleware/`, `error.rs`, `extract.rs`, `authz.rs`, `launcher_operations*` | `ma-http` | Axum-specific layer; HTTP probes and request pipeline |
| `cli.rs`, `startup*` admin entrypoints | `ma-admin` | CLI and startup parsing; doctor diagnostics remain in `ma-runtime` for shared config tests |
| `config/`, `wiring.rs`, `state.rs`, `doctor*`, `harness/`, `mcp_oauth/`, `deployments.rs`, `deployment_scheduler.rs`, `dream_executor*`, `dream_inputs.rs`, `event_materialization.rs`, `fence_monitor*`, `isolation/`, `logging.rs`, `observability.rs`, `metrics/`, `oidc.rs`, `rate_limit.rs`, `render/`, `runtime_settings*`, `session_fanout/`, `worker_launch_sweep.rs` core | `ma-runtime` | Production dependency graph has no `axum`; uses `ma-store`/`ma-harness`/`ma-provider` |

## Background-task inventory

All root tasks are spawned and supervised by `serve_runtime::assembly`; a task that exits early
fails the server (except loops that handle their own per-tick errors). All write tasks run against
the background store pool unless noted.

| Task | Cadence / trigger | Writes | Mutual-exclusion key | Switch | Tick failure |
| --- | --- | --- | --- | --- | --- |
| `http_server` | bind + serve | none | single listener per process | always | server shutdown |
| `harness_dispatcher` | continuous claim loop; `MA_HARNESS_CLAIM_BATCH_SIZE` | `harness_runs`, events, tool calls | `harness_runs` row claim with `lease_owner`/`lease_epoch`/`lease_expires_at` (`FOR UPDATE SKIP LOCKED`), single-writer lease fencing per run | `MA_HARNESS_CONCURRENCY` limits local workers | graceful drain; unexpected exit stops server |
| `session_notifications` | single LISTEN connection | none | one listener per process; DB notification is a wake hint, reads remain authoritative | always | warns on subscribe failure; polling fallback |
| `interrupt_notifications` | single LISTEN connection | none | one listener per process | always when listener available | server shutdown |
| `isolation_heartbeat` | interval | none (reads `deployment_isolation_profile`) | per-process read; guard fails closed on stale/mismatch | always | logs degraded read; guard observes failure |
| `harness_reaper` | 5 s | `harness_runs`, `environment_work` stopping rows | expired lease predicate + `FOR UPDATE SKIP LOCKED` claims/finalization | always | warns and continues |
| `outbox_worker` | 2 s process / 300 s cleanup | `event_outbox` | `FOR UPDATE SKIP LOCKED` batch claim tagged with per-process `worker_id`; `processed_at` idempotent | always | warns and continues |
| `idempotency_cleanup` | 300 s | `idempotency_keys` | expired-row `DELETE ... FOR UPDATE SKIP LOCKED`; safe concurrent multi-replica | always | warns and continues |
| `retention_worker` | `MA_RETENTION_INTERVAL_SECONDS` (default 3600) | retention tables, `deletion_tombstones` | bounded `FOR UPDATE SKIP LOCKED` per-workspace batches | always | warns and continues |
| `deployment_scheduler` | 15 s | `deployments.schedule_last_run_at`, `deployment_runs`, sessions | atomic per-occurrence claim + unique occurrence dedupe; multiple replicas may tick concurrently | always | warns and continues; unreadable stored schedules auto-pause the deployment explicitly |
| `dream_executor` | 5 s | `dreams` and memory/usage output | `dreams.lease_owner`/`lease_expires_at` + generation fencing on claim/renew/commit; `FOR UPDATE SKIP LOCKED` claims | always | warns and continues |
| `worker_launch_presence_sweep` | `MA_WORKER_LAUNCH_SWEEP_SECONDS` (default 15) | `environment_worker_launches`, credentials/audit | bounded oldest-first batch in one `FOR UPDATE SKIP LOCKED` transaction; `consecutive_failures` threshold | `MA_WORKER_LAUNCH_ENABLED` (default false) | warns and continues |
| `session_fanout` fence monitor | lazy per active subscription | reads fence; dead-watch re-subscribe | per-channel watch; DB fence is authoritative | per active subscriber | replaces dead watch; subscription falls back to replay/polling |
| `store notification listener` | started by `Store` on app/background pools | none | one connection per pool (`listen_database_url`); PgBouncer requires direct listen URL | always | reconnect/fallback polling |

## Transaction boundary audit (R2)

Audit scope and command (2026-12-28, after the full crate split):

```bash
rg -n '\.begin\(|\.pool\(|sqlx::|Transaction<|FOR UPDATE|SKIP LOCKED' \
  crates/ma-runtime/src crates/ma-http/src crates/ma-admin/src crates/ma-server/src \
  -g '*.rs' | grep -v '/tests/'
```

Result: **zero matches**. No runtime, HTTP, admin, or composition module opens a transaction or
issues SQL directly; every transaction and row lock remains inside an explicit `ma-store` method
(`ma-store` is the only crate with production `sqlx` dependencies, enforced by
`scripts/check-dependency-hygiene.py`). Representative multi-step flows and their single Store
boundary:

| Cross-module flow | Explicit Store boundary |
| --- | --- |
| Session create + initial event materialization + work admission | `Store::create_session`, `Store::create_session_with_admission` (`ma-store/src/sessions/lifecycle.rs`) |
| Canonical event append + sequence + outbox row | `Store::append_events` (`ma-store/src/sessions/events.rs`) |
| Harness run claim / lease fence | `Store::claim_harness_runs_batch`, `Store::claim_harness_run` (`ma-store/src/harness/claims.rs`) |
| Environment work claim / heartbeat / stop | `Store::poll_environment_work`, `Store::poll_environment_work_attributed` (`ma-store/src/work/poll.rs`) |
| Outbox delivery and retention sweep | `Store::process_event_outbox_batch`, `Store::sweep_retention`, `Store::process_deletion_tombstones` (`ma-store/src/outbox.rs`, `ma-store/src/retention/`) |
| Deployment trigger / scheduled occurrence | `Store::begin_manual_deployment_run`, `Store::authorized_begin_manual_deployment_run`, `Store::claim_scheduled_deployment_run` (`ma-store/src/deployments/run_admission.rs`) |
| Dream claim / renew / terminal commit | `Store::claim_dreams`, `Store::claim_dreams_for_workspace`, `Store::renew_dream_lease`, `Store::complete_dream`, `Store::fail_dream` (`ma-store/src/dream_execution.rs`) |
| OAuth rotation commit | `Store::commit_rotated_oauth_token` (`ma-store/src/vaults/oauth.rs`) |
| Worker-launch presence sweep | `Store::sweep_worker_launch_presence` (`ma-store/src/worker_launch/sweep.rs`) |

Cross-module flows call these methods as single operations; if a future flow needs multiple
mutations to be atomic, it must add one `ma-store` method rather than composing a transaction in
`ma-runtime`/`ma-http`/`ma-admin`.

## Split invariants

- A task listed above never starts an unlisted sibling task from inside `ma-runtime`; runtime
  ownership is explicit in assembly.
- `ma-runtime` may call only explicit `Store` operations; it does not take `AppState` or HTTP
  request types. `ma-http` passes only a runtime command/state handle into task spawn helpers.
- `ma-runtime` production dependencies must exclude `axum` (`cargo tree -p ma-runtime` shows
  none); `axum`/`sqlx` dev-dependencies are limited to existing runtime tests.
- Toggles are owned by typed configuration (`config/`), not by environment reads inside runtime
  modules, so `ma-admin config check` and runtime see the same value.
- Crate extraction is complete: `ma-runtime`, `ma-http`, and `ma-admin` own their layers, while
  `ma-server` composes them and re-exports shared modules for existing callers/tests.
  `cargo tree -p ma-runtime` has no `axum` in the production graph.
