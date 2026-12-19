# ADR 0038: Store index governance, duplicate foreign-key cleanup, and read-path relief

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0016](0016-tenancy-identity-and-isolation.md), [ADR 0021](0021-work-queue-hot-path-fencing-and-indexes.md), [ADR 0034](0034-pgbouncer-transaction-pooling-and-rls.md)

## Context

The storage audit found six related costs on the Postgres hot path:

1. Eleven high-traffic queries lacked a matching index (outbox cleanup and session cleanup,
   environment session deletion/foreign-key checks, active-session quota counts, retention sweep,
   audit-log id ordering, pending deletion-tombstone processing, stale deployment-run sweeps,
   and vault/skill/memory version pagination).
2. Seven indexes were fully redundant or dead, and the deletion-tombstone pending index was global
   and included completed rows instead of matching the workspace-scoped pending/failed query.
3. Six list queries used the `created_at < $1 OR (created_at = $1 AND id < $2)` pattern that cannot
   be satisfied by a single B-tree range lookup. The shared `push_composite_cursor` helper now emits
   the row comparison `(created_at, id) < ($1, $2)` (and the ascending `>` form).
4. Migration 0011 added composite `(workspace_id, parent_id)` foreign keys with tenant isolation
   but left the legacy single-column foreign keys in place on 15 tables (20 constraints), so every
   write and delete paid duplicate cascade/reference checks.
5. `Store::validate_constraints` was audited against the planned constraint removals; it still
   validates every remaining `NOT VALID` foreign key and is unchanged by this decision.
6. The read paths for workspace limits and expired `stopping` work added roundtrips and writes:
   every rate-limit/token-quota/limit read queried `workspace_limits`, and seven work endpoints
   ran `finalize_expired_stopping` (an UPDATE plus environment lookup plus harness wake) at the
   head of read and write requests.

PostgreSQL rejects `CREATE INDEX CONCURRENTLY` and `DROP INDEX CONCURRENTLY` inside a transaction
block, and a multi-statement simple query is executed as one implicit transaction. sqlx 0.8 runs a
`-- no-transaction` migration by sending the entire migration file as one simple query, so a
concurrent index migration file must contain exactly one statement. The migration runner was
verified against the message path and a real Postgres instance before writing the migrations.

## Decision

1. **Online index migrations**: Each missing index is added by its own append-only migration file
   whose first line is `-- no-transaction` and whose body is one `CREATE INDEX CONCURRENTLY`
   statement, starting at migration `0024`. Each redundant/dead plain index is removed by
   its own `-- no-transaction` migration containing one `DROP INDEX CONCURRENTLY IF EXISTS`
   statement. The redundant unique constraint `tunnels_workspace_domain_key` is dropped with a
   single-statement `ALTER TABLE tunnels DROP CONSTRAINT` migration; the global `tunnels_domain_key`
   remains and domains are server-generated random identifiers. No historical migration is edited.
   - Added indexes:
     - `event_outbox (processed_at, id) WHERE processed_at IS NOT NULL`
     - `event_outbox (workspace_id, session_id)`
     - `sessions (workspace_id, environment_id)`
     - `sessions (workspace_id) WHERE archived_at IS NULL AND status <> 'terminated'`
     - `sessions (workspace_id, (COALESCE(archived_at, updated_at)), id) WHERE archived_at IS NOT NULL OR status = 'terminated'`
     - `audit_log (workspace_id, id DESC)`
     - `deletion_tombstones (workspace_id, requested_at, id) WHERE status IN ('pending', 'failed')`
     - `deployment_runs (workspace_id, created_at) WHERE session_id IS NULL AND error IS NULL`
     - `credentials (workspace_id, vault_id, id)`
     - `skill_versions (workspace_id, skill_id, id)`
     - `memory_versions (workspace_id, memory_store_id, id DESC)`
   - Dropped indexes: `files_workspace_idx`, `memories_store_idx`,
     `principal_roles_principal_workspace_idx`, `user_profiles_workspace_created_asc_idx`,
     `tunnels_workspace_domain_key`, `session_events_thread_idx`,
     `workspace_rate_windows_start_idx`, and the replaced `deletion_tombstones_pending_idx`.
   - Migration failure recovery: migrations are append-only and have no down migrations. If a
     concurrent index build fails, PostgreSQL may leave an invalid index; operators inspect
     `pg_index.indisvalid`, `DROP INDEX CONCURRENTLY` the invalid index, and re-run
     `ma-server migrate`. The `CREATE INDEX CONCURRENTLY` migrations intentionally omit
     `IF NOT EXISTS` so a re-run fails loudly while an invalid index remains instead of recording a
     successful migration over it. Only one migrator may run at a time: a second migrator waiting on
     the advisory lock can deadlock with a concurrent index build's transaction wait. Dropping a
     constraint is metadata-only and can be reversed only by a later additive migration recreating
     the composite/legacy constraint if required.

2. **Composite cursors**: List queries for deployments, deployment runs, tunnels, tunnel
   certificates, dreams, and user profiles use the shared tuple comparison helper for both
   descending and ascending order. Regression tests cover equal `created_at` values and stable
   pagination across the `(created_at, id)` key.

3. **Duplicate foreign-key cleanup**: The 20 legacy single-column foreign keys covered by the
   composite `(workspace_id, parent_id)` foreign keys are dropped. Every composite replacement has
   the same `ON DELETE` action and matching tenant semantics, and additionally rejects
   cross-workspace references, so removing the single-column constraints cannot broaden or change
   cascade behavior. Drops are split into four migrations by table group so each migration holds
   `ACCESS EXCLUSIVE` table locks only briefly; operators apply these migrations during a low-traffic
   window. `Store::validate_constraints` continues to validate all remaining `NOT VALID` foreign
   keys and the cross-workspace isolation tests continue to assert rejection.

4. **Workspace-limits cache**: `Store` owns a bounded in-process TTL cache for
   `workspace_limits` rows (default 5 seconds, 1024 entries) injected through `StoreConfig`. The
   cache is keyed by workspace id and only populated from workspace-scoped RLS connections.
   `set_workspace_limits` invalidates the local workspace entry after commit. Cross-replica updates
   use the short TTL as the consistency boundary; no `LISTEN/NOTIFY` invalidation is added.
   `create_session` continues to read `max_active_sessions` with `FOR UPDATE` inside its creation
   transaction so concurrent session creations still serialize on the quota row.

5. **Expired-stopping background reaper**: `finalize_expired_stopping` is removed from all seven
   work endpoints (`get`, `list`, `update`, `stats`, `poll`, `heartbeat`, `stop`). Those endpoints
   keep the existing archived/missing environment `404` check with a read-only environment
   activity probe. A background maintenance coroutine on the server's privileged background store
   runs every 5 seconds with a bounded batch: it discovers candidate workspace ids with expired
   `stopping` rows on the background pool, then runs one workspace-scoped transaction per workspace
   (explicit RLS context) to transition eligible rows to `stopped`, skip archived environments, and
   wake affected harness sessions after commit. The reaper is idempotent.
   - Delayed cleanup never blocks later work or session mutation: open-work guards and
     `ensure_harness_work` treat an expired `stopping` row as terminal, so new work and session
     updates can proceed before the reaper runs. Reads still report the stored state until the
     reaper settles it (bounded by the reaper interval plus batch drain). After the reaper marks a
     work item `stopped`, its session token no longer authorizes worker requests, so post-reaper
     session-token heartbeat/stop calls return `412`; environment-scoped reads return `stopped`.
   - The `stopping` grace period remains 300 seconds and expired rows are never reclaimed by a
     worker.

6. **Out of scope**: `BlobStore::get` signature and streaming are inspected only; no API or
   `ma-server` caller change is made. `Store::validate_constraints` locking behavior is unchanged;
   only its constraint coverage is re-verified against the dropped duplicates.

## Consequences

- Hot-path reads avoid two avoidable workspace-limit queries on cached paths and no longer perform
  environment-scoped updates/wakes for expired stopping work.
- New indexes match the audited query shapes; `EXPLAIN` verification is recorded in the task report
  (not committed as generated artifacts). Redundant indexes reduce write amplification.
- Migration numbering advances by one file per concurrent index operation (starting at `0024`);
  this is required by PostgreSQL and the sqlx single-query no-transaction execution path.
- Workspace limit updates propagate to other replicas within the cache TTL (default 5 seconds);
  local writes invalidate immediately. Expired stopping work may appear as `stopping` to readers
  for up to the reaper cadence before becoming `stopped`.
- Dropping legacy constraints removes duplicate per-row FK checks and preserves stricter composite
  tenant enforcement; `validate_constraints` output shrinks to the remaining `NOT VALID` constraints.
- A failed concurrent index build leaves recovery to the operator procedure above because
  migrations remain append-only with no automatic down migrations.

## Rejected alternatives

- **One migration file with all concurrent index statements**: PostgreSQL rejects concurrent index
  operations in a multi-statement implicit transaction, so sqlx would fail the migration.
- **Create/drop indexes without `CONCURRENTLY`**: would take blocking table locks on production hot
  tables and violates the online migration policy.
- **Drop all 20 foreign keys in one migration**: would hold `ACCESS EXCLUSIVE` locks across 15
  tables in one transaction; table-group batches bound the lock window.
- **Process-local `OnceLock` workspace-limit cache**: hidden global state complicates tests and
  violates the injected-dependency rule; the cache lives on `Store` and is configurable per instance.
- **Keep lazy expired-stopping finalization on reads**: the write amplification and harness wakes on
  read endpoints were the problem being removed; a reaper plus open-work guards provide bounded
  convergence without blocking new work.
- **Keep the legacy single-column foreign keys**: they duplicate composite cascade/reference work on
  every write and add no enforcement beyond the composite constraints.
