# ADR 0034: PgBouncer transaction-pooler compatibility and scoped RLS context

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0016](0016-tenancy-identity-and-isolation.md), [ADR 0020](0020-performance-fanout-notifications-and-previews.md)
- **Amended by**: [ADR 0060](0060-workspace-membership-and-workspace-lifecycle.md) (global identity functions and retired OIDC JIT helper; `workspaces` table remains without FORCE RLS in this phase)

## Context

[ADR 0016](0016-tenancy-identity-and-isolation.md) enforces forced PostgreSQL row-level security (RLS) on every workspace-owned table by comparing `workspace_id` against `current_setting('app.workspace_id', true)`. The initial `ma-store` pool hooks implemented this by executing session-scoped `SELECT set_config('app.workspace_id', $1, false)` in `before_acquire` and `after_connect` on every pool (including `lock_pool`, `background_store`, and `migration_store`), while leaving sqlx's prepared statement cache enabled and reusing `MA_DATABASE_URL` for `PgListener`.

That design is incompatible with transaction-mode connection poolers such as PgBouncer (`pool_mode = transaction`) and wastes database roundtrips even on direct connections:

1. **Cross-tenant leak hazard under transaction pooling**: in PgBouncer `transaction` mode, an autocommit `before_acquire` `set_config(..., false)` runs on backend connection A and leaves `app.workspace_id` sticky after backend A is returned to the pool, while the caller's actual statement or `BEGIN` may be routed to backend connection B carrying another tenant's context or empty string.
2. **Prepared statement breakage**: sqlx caches prepared statements per client connection by default (`statement_cache_capacity > 0`), which fails when PgBouncer switches backend connections between transactions.
3. **`LISTEN/NOTIFY` breakage**: `PgListener` requires a persistent session connection and cannot operate reliably through a transaction pooler.
4. **Redundant `set_config` overhead**: `lock_pool`, dedicated `BYPASSRLS` background stores, and migration stores do not benefit from session-scoped `before_acquire` hooks, and 13 transaction call sites additionally executed a duplicate `set_config('app.workspace_id', $1, true)` right after `before_acquire`.

## Decision

### Explicit pool mode and listener URL configuration

1. `ma-store` introduces `DatabasePoolMode`:
   - `Direct` (`MA_DATABASE_POOL_MODE=direct`, default): direct Postgres or session-mode pooler. Keeps sqlx prepared statements enabled and applies session-scoped `before_acquire` / `after_connect` RLS hooks only to application pools where `rls_pool_hooks = true`.
   - `TransactionPooler` (`MA_DATABASE_POOL_MODE=transaction_pooler`): PgBouncer transaction pooling. Disables sqlx prepared statement caching (`statement_cache_capacity(0)`) on both `pool` and `lock_pool`, installs **no** session-scoped `set_config(..., false)` pool hooks so backend connections never retain sticky tenant state, and binds `app.workspace_id` transaction-locally (`is_local = true`) on every workspace-scoped operation.
2. `StoreConfig` adds:
   - `pool_mode: DatabasePoolMode`
   - `listen_database_url: Option<String>` (`MA_DATABASE_LISTEN_URL`): direct/session Postgres URL used by `NotificationHub`'s `PgListener`. Required by `Config::validate_runtime` when `MA_DATABASE_POOL_MODE=transaction_pooler`; falls back to `database_url` in `Direct` mode.
   - `rls_pool_hooks: bool` (default `true` in `Direct` mode): disabled on `migration_store_config` and on `background_store_config` when a dedicated `MA_DATABASE_BACKGROUND_URL` is configured.
3. `lock_pool` never installs `before_acquire`/`after_connect` RLS hooks. Instead, `Store::lock_idempotency` sets both `lock_timeout` and `app.workspace_id` transaction-locally (`is_local = true`) inside the advisory-lock transaction.
4. `background_store_config` configures `lock_connections = 1` with lazy/minimal idle overhead because background workers never use the idempotency lock pool.

### Transaction-local scoped execution helpers

1. `Store` exposes two workspace-scoped primitives:
   - `Store::begin_scoped_tx(&self, workspace_id: &str) -> Result<Transaction<'static, Postgres>, StoreError>`: opens a transaction and executes `SELECT set_config('app.workspace_id', $1, true)` whenever `pool_mode == TransactionPooler`, `!rls_pool_hooks`, or the task-local context does not already match `workspace_id`. In `Direct` mode with matching task-local context, it issues zero extra `set_config` roundtrips (eliminating the 13 duplicate transaction calls).
   - `Store::scoped_conn(&self, workspace_id: &str) -> Result<ScopedConn, StoreError>`: returns `ScopedConn::Direct(PoolConnection)` (zero `BEGIN`/`COMMIT` overhead) when `Direct` mode already satisfies tenant isolation, or `ScopedConn::Transaction(Transaction)` (pinned transaction with `set_config(..., true)`) in `TransactionPooler` mode or when called outside a matching task-local context. `ScopedConn` derefs to `PgConnection` and provides `finish().await` to commit single-statement writes cleanly.
2. All workspace-scoped query and transaction paths across `ma-store` and `ma-server` (including `audit_admin_failure` and batched session fence checks, whose raw SQL moves from `ma-server::fence_monitor` into `ma-store::work`) use `begin_scoped_tx` or `scoped_conn`.
3. Pre-context `SECURITY DEFINER` authentication helpers (`runtide_auth_*`, `runtide_oidc_principal`) and non-RLS system queries (`SELECT 1`, `_sqlx_migrations`, `workspaces`) continue to run directly on `&self.pool` without `set_config`, which is safe in both `Direct` and `TransactionPooler` modes.

## Consequences

- Runtide can safely run behind PgBouncer `pool_mode = transaction` with forced PostgreSQL RLS, zero sticky tenant state across recycled backend connections, no prepared-statement collisions, and a dedicated direct `LISTEN/NOTIFY` connection.
- `Direct` mode remains the default with zero behavioral regressions and fewer redundant `set_config` roundtrips on `lock_pool`, background/migration pools, and duplicate transaction paths.
- `ma-server` no longer embeds raw `FENCE_BATCH_SQL`; batch fence queries live in `ma-store`.
- `MA_DATABASE_POOL_MODE` and `MA_DATABASE_LISTEN_URL` are documented in `.env.example`, `docs/architecture.md`, and `docs/performance.md`.

## Rejected alternatives

- **Tracking "last-set `workspace_id`" per pooled connection in `Direct` mode.** If an async query is cancelled mid-flight (for example via `tokio::select!`) or a connection experiences a transient protocol reset, client-side tracking can drift from PostgreSQL backend session state and silently cause cross-tenant data exposure.
- **Unconditionally wrapping every `Direct`-mode read in `BEGIN ... COMMIT`.** Adds unnecessary transaction roundtrip overhead for deployments not using a transaction pooler; `ScopedConn` keeps `Direct` mode lean while guaranteeing transaction-local isolation under `TransactionPooler`.
- **Requiring PgBouncer `session` mode only.** Session pooling cannot multiplex idle connections across large numbers of server replicas, which defeats the primary reason operators deploy PgBouncer in front of PostgreSQL.
