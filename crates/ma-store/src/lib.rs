// SPDX-License-Identifier: Apache-2.0

//! Postgres persistence layer, blob storage, key management, and schema migrations.
//!
//! The pool is configured once at startup; query modules live next to this
//! file and receive `&Store` so transaction scope is explicit at each call site.
//! A separate lock pool serves idempotency advisory locks so they never starve handler connections.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

pub mod agents;
mod api_key_writes;
pub mod attribution;
pub mod audit;
pub mod authority;
pub mod authorization;
pub mod blob;
pub mod dek;
pub mod deployments;
pub mod dream_execution;
pub mod dreams;
pub mod environments;
pub mod files;
pub mod harness;
pub mod idempotency;
pub mod identity;
pub mod identity_global;
pub mod invitation;
mod invitation_lifecycle;
pub mod isolation;
pub mod kms;
pub mod membership;
pub mod memory;
mod memory_tx;
mod mutation_guard;
mod notifications;
pub mod outbox;
mod outbox_lock;
mod pagination;
mod pool_acquire;
mod pool_config;
mod previews;
pub mod principal;
mod principal_writes;
pub mod resource_access;
mod resource_audit;
mod resource_gate;
pub mod retention;
pub mod rls;
mod schema;
pub mod sessions;
pub mod sharing;
mod skill_directory;
pub mod skills;
mod store_error;
pub mod tunnels;
pub mod usage;
pub mod user_profiles;
pub mod vaults;
pub mod work;
pub mod worker_launch;
mod workspace_limits_cache;

pub use pool_acquire::{ACQUIRE_WAIT_BUCKETS_SECONDS, PoolAcquireWaitStats};

pub use workspace_limits_cache::{
    DEFAULT_WORKSPACE_LIMITS_CACHE_MAX_ENTRIES, DEFAULT_WORKSPACE_LIMITS_CACHE_TTL_SECONDS,
};

pub use dek::{
    ActiveDek, DEFAULT_DEK_CACHE_MAX_ENTRIES, DEFAULT_DEK_CACHE_TTL_SECONDS,
    DEFAULT_REENCRYPT_BATCH_SIZE, DekReencryptionBatchReport, MAX_DEK_CACHE_TTL_SECONDS,
    WorkspaceKeyVersionMetadata,
};
pub use notifications::SessionEventNotice;
pub use pool_config::{
    DEFAULT_ACQUIRE_TIMEOUT_MS, DEFAULT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS,
    DEFAULT_MAX_LIFETIME_MS, DEFAULT_STATEMENT_TIMEOUT_MS, MAX_CONNECTION_LIFETIME_MS,
    MAX_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS, MAX_STATEMENT_TIMEOUT_MS,
};
pub use previews::{SessionPreview, SessionPreviewFrame, SessionPreviewSubscription};
pub use rls::ScopedConn;
pub use store_error::StoreError;

use std::fmt;
use std::future::Future;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use ma_domain::ErrorCode;
use sqlx::postgres::PgConnectOptions;
use sqlx::{FromRow, PgPool, Postgres, Transaction};
use time::OffsetDateTime;

use crate::dek::DekCache;
use crate::notifications::NotificationHub;

/// Default main connection pool size.
pub const DEFAULT_MAX_CONNECTIONS: u32 = 10;
/// Default idempotency lock pool size.
pub const DEFAULT_LOCK_CONNECTIONS: u32 = 4;

/// Connection pool topology mode for PostgreSQL (`MA_DATABASE_POOL_MODE`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DatabasePoolMode {
    /// Direct PostgreSQL or session-mode pooler (default).
    ///
    /// Keeps sqlx prepared statements enabled and applies session-scoped RLS
    /// pool hooks on application pools.
    #[default]
    Direct,
    /// Transaction-mode pooler such as PgBouncer (`pool_mode = transaction`).
    ///
    /// Disables sqlx prepared statement caching (`statement_cache_capacity(0)`),
    /// omits session-scoped `set_config(..., false)` pool hooks so recycled
    /// backend connections never retain tenant context, and binds
    /// `app.workspace_id` transaction-locally (`is_local = true`).
    TransactionPooler,
}

impl DatabasePoolMode {
    /// Parses `direct` or `transaction_pooler`.
    pub fn parse(value: &str) -> Result<Self, StoreError> {
        match value.trim() {
            "direct" => Ok(Self::Direct),
            "transaction_pooler" => Ok(Self::TransactionPooler),
            other => Err(StoreError::Config(format!(
                "invalid database pool mode {other:?}; expected direct or transaction_pooler"
            ))),
        }
    }

    /// Returns the configuration spelling of this mode.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::TransactionPooler => "transaction_pooler",
        }
    }
}

/// Pool configuration for [`Store`].
#[derive(Clone)]
pub struct StoreConfig {
    /// Postgres connection string.
    pub database_url: String,
    /// Optional direct/session Postgres connection string used by `PgListener`
    /// (`LISTEN/NOTIFY`). Defaults to `database_url` in [`DatabasePoolMode::Direct`];
    /// required in [`DatabasePoolMode::TransactionPooler`].
    pub listen_database_url: Option<String>,
    /// Connection pool mode (`direct` or `transaction_pooler`).
    pub pool_mode: DatabasePoolMode,
    /// Whether to install session-scoped `before_acquire`/`after_connect` RLS
    /// hooks on the main pool in [`DatabasePoolMode::Direct`] mode.
    ///
    /// Always disabled in [`DatabasePoolMode::TransactionPooler`] mode and on
    /// `lock_pool`; disabled on privileged `BYPASSRLS` background/migration pools.
    pub rls_pool_hooks: bool,
    /// Maximum handler pool connections.
    pub max_connections: u32,
    /// Maximum idempotency lock pool connections.
    pub lock_connections: u32,
    /// Time to wait for a connection from either pool.
    pub acquire_timeout: Duration,
    /// Per-statement timeout applied to every connection on both pools.
    ///
    /// Must be 1 ms..=`MAX_STATEMENT_TIMEOUT_MS`; defaults to
    /// `DEFAULT_STATEMENT_TIMEOUT_MS` (2 minutes), above the 5-second acquire
    /// timeout and below `idle_in_transaction_session_timeout`.
    pub statement_timeout: Duration,
    /// PostgreSQL `idle_in_transaction_session_timeout` applied to both pools.
    ///
    /// Must be 1 ms..=`MAX_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS`; defaults
    /// to `DEFAULT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS` (5 minutes) so an
    /// open transaction left idle between statements is terminated after the
    /// 2-minute statement timeout window and before `max_lifetime`.
    pub idle_in_transaction_session_timeout: Duration,
    /// Maximum lifetime of pooled connections on both pools.
    ///
    /// Must be 1 ms..=`MAX_CONNECTION_LIFETIME_MS`; defaults to
    /// `DEFAULT_MAX_LIFETIME_MS` (30 minutes), above the statement and
    /// idle-in-transaction timeouts so sessions rotate without interrupting
    /// in-flight work.
    pub max_lifetime: Duration,
    /// TTL for the in-process zeroizing DEK cache (`Duration::ZERO` disables caching).
    pub dek_cache_ttl: Duration,
    /// TTL for the bounded workspace-limits cache (`Duration::ZERO` disables caching).
    pub workspace_limits_cache_ttl: Duration,
}

impl StoreConfig {
    /// Creates a configuration with default pool sizes.
    pub fn new(database_url: impl Into<String>) -> Self {
        Self {
            database_url: database_url.into(),
            listen_database_url: None,
            pool_mode: DatabasePoolMode::Direct,
            rls_pool_hooks: true,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            lock_connections: DEFAULT_LOCK_CONNECTIONS,
            acquire_timeout: Duration::from_millis(DEFAULT_ACQUIRE_TIMEOUT_MS),
            statement_timeout: Duration::from_millis(DEFAULT_STATEMENT_TIMEOUT_MS),
            idle_in_transaction_session_timeout: Duration::from_millis(
                DEFAULT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS,
            ),
            max_lifetime: Duration::from_millis(DEFAULT_MAX_LIFETIME_MS),
            dek_cache_ttl: Duration::from_secs(DEFAULT_DEK_CACHE_TTL_SECONDS),
            workspace_limits_cache_ttl: Duration::from_secs(
                DEFAULT_WORKSPACE_LIMITS_CACHE_TTL_SECONDS,
            ),
        }
    }
}

impl fmt::Debug for StoreConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StoreConfig")
            .field("database_url", &"<redacted>")
            .field(
                "listen_database_url",
                &self.listen_database_url.as_ref().map(|_| "<redacted>"),
            )
            .field("pool_mode", &self.pool_mode)
            .field("rls_pool_hooks", &self.rls_pool_hooks)
            .field("max_connections", &self.max_connections)
            .field("lock_connections", &self.lock_connections)
            .field("acquire_timeout", &self.acquire_timeout)
            .field("statement_timeout", &self.statement_timeout)
            .field(
                "idle_in_transaction_session_timeout",
                &self.idle_in_transaction_session_timeout,
            )
            .field("max_lifetime", &self.max_lifetime)
            .field("dek_cache_ttl", &self.dek_cache_ttl)
            .field(
                "workspace_limits_cache_ttl",
                &self.workspace_limits_cache_ttl,
            )
            .finish()
    }
}

impl fmt::Debug for Store {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Store")
            .field("database_url", &"<redacted>")
            .finish_non_exhaustive()
    }
}

/// Handle to the Postgres pools used by the server.
#[derive(Clone)]
pub struct Store {
    pool: PgPool,
    lock_pool: PgPool,
    pool_acquire: Arc<pool_acquire::PoolAcquireTracker>,
    lock_pool_acquire: Arc<pool_acquire::PoolAcquireTracker>,
    listen_database_url: String,
    pool_mode: DatabasePoolMode,
    rls_pool_hooks: bool,
    notifications: Arc<tokio::sync::OnceCell<NotificationHub>>,
    dek_cache: Arc<DekCache>,
    limits_cache: Arc<workspace_limits_cache::WorkspaceLimitsCache>,
}

/// Snapshot of a connection pool's utilization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolStats {
    /// Current number of pool connections.
    pub size: u32,
    /// Current number of idle pool connections.
    pub idle: u32,
    /// Configured maximum number of pool connections.
    pub max: u32,
    /// Acquire-wait histogram snapshot.
    pub acquire_wait: PoolAcquireWaitStats,
}

/// Versioned metadata for a workspace data encryption key.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct WorkspaceKeyMetadata {
    /// Owning workspace.
    pub workspace_id: String,
    /// Field-envelope/encryption format version for the workspace key.
    pub encryption_version: i16,
    /// Key-encryption key identifier that wrapped the DEK.
    pub kek_id: String,
    /// Key-encryption key version that wrapped the DEK.
    pub kek_version: String,
    /// Monotonic workspace data key version.
    pub dek_version: i32,
    /// Lifecycle status of the workspace DEK.
    pub status: String,
    /// Last metadata or key material update timestamp.
    pub updated_at: OffsetDateTime,
}

impl Store {
    /// Connects to Postgres, failing if the database is unreachable.
    pub async fn connect(database_url: &str) -> Result<Self, StoreError> {
        Self::connect_with_config(StoreConfig::new(database_url)).await
    }

    /// Connects both pools using `config`.
    pub async fn connect_with_config(config: StoreConfig) -> Result<Self, StoreError> {
        pool_config::validate(&config)?;
        let listen_database_url = resolve_listen_url(&config)?;
        let main_options = pool_config::parse_options(&config)?;
        let effective_rls_hooks =
            config.pool_mode == DatabasePoolMode::Direct && config.rls_pool_hooks;
        let main_pool_options = pool_config::pool_options(&config, config.max_connections);
        let main_pool_options = if effective_rls_hooks {
            rls::install_pool_hooks(main_pool_options)
        } else {
            main_pool_options
        };
        let pool = main_pool_options.connect_with(main_options).await?;
        let lock_options = pool_config::parse_options(&config)?;
        let lock_pool = pool_config::pool_options(&config, config.lock_connections)
            .connect_lazy_with(lock_options);
        Ok(Self {
            pool,
            lock_pool,
            pool_acquire: Arc::new(pool_acquire::PoolAcquireTracker::default()),
            lock_pool_acquire: Arc::new(pool_acquire::PoolAcquireTracker::default()),
            listen_database_url,
            pool_mode: config.pool_mode,
            rls_pool_hooks: effective_rls_hooks,
            notifications: Arc::new(tokio::sync::OnceCell::new()),
            dek_cache: Arc::new(DekCache::new(
                config.dek_cache_ttl,
                DEFAULT_DEK_CACHE_MAX_ENTRIES,
            )),
            limits_cache: Arc::new(workspace_limits_cache::WorkspaceLimitsCache::new(
                config.workspace_limits_cache_ttl,
                DEFAULT_WORKSPACE_LIMITS_CACHE_MAX_ENTRIES,
            )),
        })
    }

    /// Creates pools without opening connections.
    ///
    /// Operations connect on first use, which lets health checks and tests
    /// construct the server without a running database.
    pub fn connect_lazy(database_url: &str) -> Result<Self, StoreError> {
        Self::connect_lazy_with_config(StoreConfig::new(database_url))
    }

    /// Creates lazy pools using `config`.
    pub fn connect_lazy_with_config(config: StoreConfig) -> Result<Self, StoreError> {
        pool_config::validate(&config)?;
        let listen_database_url = resolve_listen_url(&config)?;
        let main_options = pool_config::parse_options(&config)?;
        let effective_rls_hooks =
            config.pool_mode == DatabasePoolMode::Direct && config.rls_pool_hooks;
        let main_pool_options = pool_config::pool_options(&config, config.max_connections);
        let main_pool_options = if effective_rls_hooks {
            rls::install_pool_hooks(main_pool_options)
        } else {
            main_pool_options
        };
        let pool = main_pool_options.connect_lazy_with(main_options);
        let lock_options = pool_config::parse_options(&config)?;
        let lock_pool = pool_config::pool_options(&config, config.lock_connections)
            .connect_lazy_with(lock_options);
        Ok(Self {
            pool,
            lock_pool,
            pool_acquire: Arc::new(pool_acquire::PoolAcquireTracker::default()),
            lock_pool_acquire: Arc::new(pool_acquire::PoolAcquireTracker::default()),
            listen_database_url,
            pool_mode: config.pool_mode,
            rls_pool_hooks: effective_rls_hooks,
            notifications: Arc::new(tokio::sync::OnceCell::new()),
            dek_cache: Arc::new(DekCache::new(
                config.dek_cache_ttl,
                DEFAULT_DEK_CACHE_MAX_ENTRIES,
            )),
            limits_cache: Arc::new(workspace_limits_cache::WorkspaceLimitsCache::new(
                config.workspace_limits_cache_ttl,
                DEFAULT_WORKSPACE_LIMITS_CACHE_MAX_ENTRIES,
            )),
        })
    }

    /// Verifies that the database answers a trivial query.
    pub async fn ping(&self) -> Result<(), StoreError> {
        let mut conn = self.acquire_primary_conn().await?;
        sqlx::query("SELECT 1").execute(&mut *conn).await?;
        Ok(())
    }

    /// Runs `future` with `workspace_id` as the active RLS workspace context.
    pub async fn with_workspace_context<F: Future>(
        &self,
        workspace_id: &str,
        future: F,
    ) -> F::Output {
        rls::with_workspace_context(workspace_id, future).await
    }

    /// Returns the configured database pool topology mode.
    #[must_use]
    pub const fn pool_mode(&self) -> DatabasePoolMode {
        self.pool_mode
    }

    /// Begins a workspace-scoped PostgreSQL transaction.
    ///
    /// In [`DatabasePoolMode::TransactionPooler`] mode (or whenever the current
    /// task-local context does not already match `workspace_id` on an
    /// RLS-hooked direct pool), binds `app.workspace_id` transaction-locally
    /// via `set_config(..., true)`.
    pub async fn begin_scoped_tx(
        &self,
        workspace_id: &str,
    ) -> Result<Transaction<'static, Postgres>, StoreError> {
        let mut tx = self.begin_primary_tx().await?;
        let context_already_applied = self.pool_mode == DatabasePoolMode::Direct
            && self.rls_pool_hooks
            && rls::current_workspace_context().as_deref() == Some(workspace_id);
        let bypass_rls_direct = self.pool_mode == DatabasePoolMode::Direct && !self.rls_pool_hooks;
        if !context_already_applied && !bypass_rls_direct {
            rls::apply_transaction_workspace_context(&mut tx, workspace_id).await?;
        }
        Ok(tx)
    }

    /// Acquires a workspace-scoped connection safe in both [`DatabasePoolMode::Direct`]
    /// and [`DatabasePoolMode::TransactionPooler`] modes.
    ///
    /// Call [`ScopedConn::finish`] after single-statement writes so transactions
    /// in transaction-pooler mode commit cleanly.
    pub async fn scoped_conn(&self, workspace_id: &str) -> Result<ScopedConn, StoreError> {
        let direct_ready = self.pool_mode == DatabasePoolMode::Direct
            && (!self.rls_pool_hooks
                || rls::current_workspace_context().as_deref() == Some(workspace_id));
        if direct_ready {
            Ok(ScopedConn::Direct(self.acquire_primary_conn().await?))
        } else {
            Ok(ScopedConn::Transaction(
                self.begin_scoped_tx(workspace_id).await?,
            ))
        }
    }

    /// Borrows the handler pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Borrows the idempotency lock pool.
    pub fn lock_pool(&self) -> &PgPool {
        &self.lock_pool
    }
}

/// Maps a unique-constraint violation to a typed conflict error.
pub(crate) fn map_unique_conflict(error: sqlx::Error, message: &str) -> StoreError {
    if is_database_code(&error, "23505") {
        StoreError::Conflict(message.to_owned())
    } else {
        StoreError::Database(error)
    }
}

/// Maps a unique-constraint violation to a coded conflict error.
pub(crate) fn map_unique_conflict_code(
    error: sqlx::Error,
    code: ErrorCode,
    message: &str,
) -> StoreError {
    if is_database_code(&error, "23505") {
        StoreError::conflict(code, message)
    } else {
        StoreError::Database(error)
    }
}

/// Maps a foreign-key violation to a typed conflict error.
pub(crate) fn map_foreign_key_conflict(error: sqlx::Error, message: &str) -> StoreError {
    if is_database_code(&error, "23503") {
        StoreError::Conflict(message.to_owned())
    } else {
        StoreError::Database(error)
    }
}

/// Maps session and resource write violations to typed store errors.
pub(crate) fn map_session_write_error(error: sqlx::Error, unique_message: &str) -> StoreError {
    if is_database_code(&error, "23505") {
        StoreError::Conflict(unique_message.to_owned())
    } else if is_database_code(&error, "23503") {
        StoreError::NotFound
    } else {
        StoreError::Database(error)
    }
}

fn is_database_code(error: &sqlx::Error, expected: &str) -> bool {
    matches!(
        error,
        sqlx::Error::Database(database_error)
            if database_error.code().as_deref() == Some(expected)
    )
}

fn applied_migrations_match(expected: &[(i64, Vec<u8>)], applied: &[(i64, Vec<u8>, bool)]) -> bool {
    expected.len() == applied.len()
        && expected.iter().zip(applied).all(
            |((expected_version, expected_checksum), (version, checksum, success))| {
                *success && version == expected_version && checksum == expected_checksum
            },
        )
}

/// Applies a metadata patch: present keys upsert, `null` removes, omitted keys persist.
pub(crate) fn merge_metadata(
    current: &serde_json::Value,
    patch: &serde_json::Map<String, serde_json::Value>,
) -> serde_json::Value {
    let mut merged = current.as_object().cloned().unwrap_or_default();
    for (key, value) in patch {
        if value.is_null() {
            merged.remove(key);
        } else {
            merged.insert(key.clone(), value.clone());
        }
    }
    serde_json::Value::Object(merged)
}

fn resolve_listen_url(config: &StoreConfig) -> Result<String, StoreError> {
    if let Some(url) = config
        .listen_database_url
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        let _ = PgConnectOptions::from_str(url)
            .map_err(|error| StoreError::Config(error.to_string()))?;
        return Ok(url.to_owned());
    }
    if config.pool_mode == DatabasePoolMode::TransactionPooler {
        return Err(StoreError::Config(
            "listen_database_url is required when pool_mode is transaction_pooler".to_owned(),
        ));
    }
    Ok(config.database_url.clone())
}
#[cfg(test)]
mod tests;
