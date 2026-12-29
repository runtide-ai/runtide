// SPDX-License-Identifier: Apache-2.0

//! Typed Postgres connection, pool, migration, and retention configuration.

use std::fmt;

use secrecy::SecretString;

use super::ConfigError;
use super::check::rows::{SettingRow, optional_secret, push_plain, push_secret};
use super::env::{optional, parse_bool, parse_non_negative, parse_positive};
use super::limits::parse_bounded_positive;
use super::load::LoadedConfig;
use super::schema::{SettingSpec, plain};

pub(crate) const ENV_DATABASE_URL: &str = "MA_DATABASE_URL";
pub(crate) const ENV_DATABASE_BACKGROUND_URL: &str = "MA_DATABASE_BACKGROUND_URL";
pub(crate) const ENV_DATABASE_MIGRATE_URL: &str = "MA_DATABASE_MIGRATE_URL";
pub(crate) const ENV_DATABASE_LISTEN_URL: &str = "MA_DATABASE_LISTEN_URL";
pub(crate) const ENV_DATABASE_POOL_MODE: &str = "MA_DATABASE_POOL_MODE";
pub(crate) const ENV_RETENTION_INTERVAL_SECONDS: &str = "MA_RETENTION_INTERVAL_SECONDS";
pub(crate) const ENV_AUTO_MIGRATE: &str = "MA_AUTO_MIGRATE";
pub(crate) const ENV_LOCK_CONNECTIONS: &str = "MA_IDEMPOTENCY_LOCK_CONNECTIONS";
pub(crate) const ENV_MAX_CONNECTIONS: &str = "MA_DATABASE_MAX_CONNECTIONS";
pub(crate) const ENV_BACKGROUND_MAX_CONNECTIONS: &str = "MA_DATABASE_BACKGROUND_MAX_CONNECTIONS";
pub(crate) const ENV_DATABASE_ACQUIRE_TIMEOUT_MS: &str = "MA_DATABASE_ACQUIRE_TIMEOUT_MS";
pub(crate) const ENV_DATABASE_STATEMENT_TIMEOUT_MS: &str = "MA_DATABASE_STATEMENT_TIMEOUT_MS";
pub(crate) const ENV_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS: &str =
    "MA_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS";
pub(crate) const ENV_DATABASE_MAX_LIFETIME_MS: &str = "MA_DATABASE_MAX_LIFETIME_MS";

pub(super) const DEFAULT_LOCK_CONNECTIONS: u32 = ma_store::DEFAULT_LOCK_CONNECTIONS;
pub(super) const DEFAULT_MAX_CONNECTIONS: u32 = ma_store::DEFAULT_MAX_CONNECTIONS;
pub(super) const DEFAULT_DATABASE_ACQUIRE_TIMEOUT_MS: u64 = ma_store::DEFAULT_ACQUIRE_TIMEOUT_MS;
pub(super) const DEFAULT_RETENTION_INTERVAL_SECONDS: u64 = 300;

/// Postgres pool, timeout, migration, and retention settings.
#[derive(Clone)]
pub struct DatabaseConfig {
    /// Postgres connection string.
    pub url: SecretString,
    /// Optional Postgres connection string for background workers; falls back
    /// to `url` when unset (required in production).
    pub background_url: Option<SecretString>,
    /// Optional privileged schema-owner connection string for migrations and
    /// constraint validation; falls back to `url` when unset.
    pub migrate_url: Option<SecretString>,
    /// Optional direct Postgres connection string dedicated to `LISTEN`/`NOTIFY`
    /// connections; required when `pool_mode` is `TransactionPooler`.
    pub listen_url: Option<SecretString>,
    /// Database pool topology mode (`direct` or `transaction_pooler`).
    pub pool_mode: ma_store::DatabasePoolMode,
    /// Interval in seconds between retention sweep runs.
    pub retention_interval_seconds: u64,
    /// Whether the server applies pending migrations at startup.
    pub auto_migrate: bool,
    /// Maximum handler pool connections.
    pub max_connections: u32,
    /// Optional maximum background pool connections; defaults to `max_connections`.
    pub background_max_connections: Option<u32>,
    /// Size of the separate idempotency advisory-lock pool.
    pub lock_connections: u32,
    /// Time to wait for a database connection from either pool, in milliseconds.
    pub acquire_timeout_ms: u64,
    /// Per-statement Postgres timeout for both pools, in milliseconds (`1..=3600000`).
    pub statement_timeout_ms: u64,
    /// Idle-in-transaction session timeout for both pools, in milliseconds (`1..=3600000`).
    pub idle_in_transaction_session_timeout_ms: u64,
    /// Maximum lifetime of pooled Postgres connections, in milliseconds (`1..=86400000`).
    pub max_lifetime_ms: u64,
}

impl fmt::Debug for DatabaseConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DatabaseConfig")
            .field("url", &"<redacted>")
            .field(
                "background_url",
                &self.background_url.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "migrate_url",
                &self.migrate_url.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "listen_url",
                &self.listen_url.as_ref().map(|_| "<redacted>"),
            )
            .field("pool_mode", &self.pool_mode)
            .field(
                "retention_interval_seconds",
                &self.retention_interval_seconds,
            )
            .field("auto_migrate", &self.auto_migrate)
            .field("max_connections", &self.max_connections)
            .field(
                "background_max_connections",
                &self.background_max_connections,
            )
            .field("lock_connections", &self.lock_connections)
            .field("acquire_timeout_ms", &self.acquire_timeout_ms)
            .field("statement_timeout_ms", &self.statement_timeout_ms)
            .field(
                "idle_in_transaction_session_timeout_ms",
                &self.idle_in_transaction_session_timeout_ms,
            )
            .field("max_lifetime_ms", &self.max_lifetime_ms)
            .finish()
    }
}

impl DatabaseConfig {
    /// Returns the connection string used by background workers, falling back to `url`.
    #[must_use]
    pub fn background_url(&self) -> &SecretString {
        self.background_url.as_ref().unwrap_or(&self.url)
    }

    /// Returns the connection string used by migrations, falling back to `url`.
    #[must_use]
    pub fn migration_url(&self) -> &SecretString {
        self.migrate_url.as_ref().unwrap_or(&self.url)
    }

    /// Returns the maximum pool size for the background store, falling back to `max_connections`.
    #[must_use]
    pub const fn effective_background_max_connections(&self) -> u32 {
        match self.background_max_connections {
            Some(limit) => limit,
            None => self.max_connections,
        }
    }

    pub(super) fn parse<F>(lookup: &F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let url = SecretString::from(
            lookup(ENV_DATABASE_URL)
                .filter(|value| !value.trim().is_empty())
                .ok_or(ConfigError::Missing(ENV_DATABASE_URL))?,
        );
        let background_url = optional(lookup, ENV_DATABASE_BACKGROUND_URL).map(SecretString::from);
        let migrate_url = optional(lookup, ENV_DATABASE_MIGRATE_URL).map(SecretString::from);
        let listen_url = optional(lookup, ENV_DATABASE_LISTEN_URL).map(SecretString::from);
        let pool_mode = match optional(lookup, ENV_DATABASE_POOL_MODE) {
            None => ma_store::DatabasePoolMode::Direct,
            Some(value) => {
                ma_store::DatabasePoolMode::parse(&value).map_err(|error| ConfigError::Invalid {
                    name: ENV_DATABASE_POOL_MODE,
                    reason: error.to_string(),
                })?
            }
        };
        let retention_interval_seconds = parse_positive::<u64>(
            ENV_RETENTION_INTERVAL_SECONDS,
            optional(lookup, ENV_RETENTION_INTERVAL_SECONDS),
            DEFAULT_RETENTION_INTERVAL_SECONDS,
        )?;
        let auto_migrate = match optional(lookup, ENV_AUTO_MIGRATE) {
            None => false,
            Some(value) => parse_bool(ENV_AUTO_MIGRATE, &value)?,
        };
        let max_connections = parse_positive::<u32>(
            ENV_MAX_CONNECTIONS,
            optional(lookup, ENV_MAX_CONNECTIONS),
            DEFAULT_MAX_CONNECTIONS,
        )?;
        let background_max_connections = match optional(lookup, ENV_BACKGROUND_MAX_CONNECTIONS) {
            None => None,
            Some(value) => Some(parse_positive::<u32>(
                ENV_BACKGROUND_MAX_CONNECTIONS,
                Some(value),
                DEFAULT_MAX_CONNECTIONS,
            )?),
        };
        let lock_connections = parse_non_negative::<u32>(
            ENV_LOCK_CONNECTIONS,
            optional(lookup, ENV_LOCK_CONNECTIONS),
            DEFAULT_LOCK_CONNECTIONS,
        )?;
        if lock_connections == 0 {
            return Err(ConfigError::Invalid {
                name: ENV_LOCK_CONNECTIONS,
                reason: "must be greater than zero".to_owned(),
            });
        }
        let acquire_timeout_ms = parse_positive::<u64>(
            ENV_DATABASE_ACQUIRE_TIMEOUT_MS,
            optional(lookup, ENV_DATABASE_ACQUIRE_TIMEOUT_MS),
            DEFAULT_DATABASE_ACQUIRE_TIMEOUT_MS,
        )?;
        let statement_timeout_ms = parse_bounded_positive::<u64>(
            ENV_DATABASE_STATEMENT_TIMEOUT_MS,
            optional(lookup, ENV_DATABASE_STATEMENT_TIMEOUT_MS),
            ma_store::DEFAULT_STATEMENT_TIMEOUT_MS,
            ma_store::MAX_STATEMENT_TIMEOUT_MS,
        )?;
        let idle_in_transaction_session_timeout_ms = parse_bounded_positive::<u64>(
            ENV_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS,
            optional(lookup, ENV_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS),
            ma_store::DEFAULT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS,
            ma_store::MAX_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS,
        )?;
        let max_lifetime_ms = parse_bounded_positive::<u64>(
            ENV_DATABASE_MAX_LIFETIME_MS,
            optional(lookup, ENV_DATABASE_MAX_LIFETIME_MS),
            ma_store::DEFAULT_MAX_LIFETIME_MS,
            ma_store::MAX_CONNECTION_LIFETIME_MS,
        )?;
        Ok(Self {
            url,
            background_url,
            migrate_url,
            listen_url,
            pool_mode,
            retention_interval_seconds,
            auto_migrate,
            max_connections,
            background_max_connections,
            lock_connections,
            acquire_timeout_ms,
            statement_timeout_ms,
            idle_in_transaction_session_timeout_ms,
            max_lifetime_ms,
        })
    }

    pub(super) fn validate_runtime(&self, production: bool) -> Result<(), ConfigError> {
        if self.pool_mode == ma_store::DatabasePoolMode::TransactionPooler
            && self.listen_url.is_none()
        {
            return Err(ConfigError::Invalid {
                name: ENV_DATABASE_LISTEN_URL,
                reason: "required when MA_DATABASE_POOL_MODE=transaction_pooler for Postgres LISTEN/NOTIFY"
                    .to_owned(),
            });
        }
        if !production {
            return Ok(());
        }
        if self.background_url.is_none() {
            return Err(ConfigError::Invalid {
                name: ENV_DATABASE_BACKGROUND_URL,
                reason:
                    "required in the production deployment profile for RLS-safe background workers"
                        .to_owned(),
            });
        }
        if self.auto_migrate {
            return Err(ConfigError::Invalid {
                name: ENV_AUTO_MIGRATE,
                reason: "must be false in production; run `ma-server migrate` with a privileged MA_DATABASE_MIGRATE_URL".to_owned(),
            });
        }
        Ok(())
    }

    pub(super) fn push_rows(&self, rows: &mut Vec<SettingRow>, loaded: &LoadedConfig) {
        push_secret(rows, loaded, "database_url", true);
        push_secret(
            rows,
            loaded,
            "database_background_url",
            optional_secret(&self.background_url),
        );
        push_secret(
            rows,
            loaded,
            "database_migrate_url",
            optional_secret(&self.migrate_url),
        );
        push_secret(
            rows,
            loaded,
            "database_listen_url",
            optional_secret(&self.listen_url),
        );
        push_plain(rows, loaded, "database_pool_mode", self.pool_mode.as_str());
        push_plain(
            rows,
            loaded,
            "retention_interval_seconds",
            self.retention_interval_seconds.to_string(),
        );
        push_plain(rows, loaded, "auto_migrate", self.auto_migrate.to_string());
        push_plain(
            rows,
            loaded,
            "lock_connections",
            self.lock_connections.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "max_connections",
            self.max_connections.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "background_max_connections",
            self.effective_background_max_connections().to_string(),
        );
        push_plain(
            rows,
            loaded,
            "database_acquire_timeout_ms",
            self.acquire_timeout_ms.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "database_statement_timeout_ms",
            self.statement_timeout_ms.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "database_idle_in_transaction_session_timeout_ms",
            self.idle_in_transaction_session_timeout_ms.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "database_max_lifetime_ms",
            self.max_lifetime_ms.to_string(),
        );
    }
}

pub(crate) const SETTINGS: &[SettingSpec] = &[
    SettingSpec {
        key: "database_url",
        env: ENV_DATABASE_URL,
        aliases: &[],
        secret: true,
        description: "Primary Postgres connection string for the application role.",
    },
    SettingSpec {
        key: "database_background_url",
        env: ENV_DATABASE_BACKGROUND_URL,
        aliases: &[],
        secret: true,
        description: "Optional privileged/BYPASSRLS connection string for background workers; required in production.",
    },
    SettingSpec {
        key: "database_migrate_url",
        env: ENV_DATABASE_MIGRATE_URL,
        aliases: &[],
        secret: true,
        description: "Optional privileged connection string used by migrate and constraint validation.",
    },
    SettingSpec {
        key: "database_listen_url",
        env: ENV_DATABASE_LISTEN_URL,
        aliases: &[],
        secret: true,
        description: "Direct Postgres URL used for LISTEN/NOTIFY; required with transaction_pooler.",
    },
    plain(
        "database_pool_mode",
        ENV_DATABASE_POOL_MODE,
        "Postgres pool topology: direct or transaction_pooler.",
    ),
    plain(
        "retention_interval_seconds",
        ENV_RETENTION_INTERVAL_SECONDS,
        "Seconds between retention and tombstone sweep runs (must be positive).",
    ),
    plain(
        "auto_migrate",
        ENV_AUTO_MIGRATE,
        "Apply pending migrations at startup; must be false in production.",
    ),
    plain(
        "lock_connections",
        ENV_LOCK_CONNECTIONS,
        "Size of the separate idempotency advisory-lock pool (must be positive).",
    ),
    plain(
        "max_connections",
        ENV_MAX_CONNECTIONS,
        "Maximum handler Postgres pool connections (must be positive).",
    ),
    plain(
        "background_max_connections",
        ENV_BACKGROUND_MAX_CONNECTIONS,
        "Optional maximum background Postgres pool connections; defaults to MA_DATABASE_MAX_CONNECTIONS (must be positive).",
    ),
    plain(
        "database_acquire_timeout_ms",
        ENV_DATABASE_ACQUIRE_TIMEOUT_MS,
        "Postgres pool acquire timeout in milliseconds (must be positive).",
    ),
    plain(
        "database_statement_timeout_ms",
        ENV_DATABASE_STATEMENT_TIMEOUT_MS,
        "Per-statement Postgres timeout for both pools in milliseconds (1-3600000).",
    ),
    plain(
        "database_idle_in_transaction_session_timeout_ms",
        ENV_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS,
        "Idle-in-transaction session timeout for both pools in milliseconds (1-3600000).",
    ),
    plain(
        "database_max_lifetime_ms",
        ENV_DATABASE_MAX_LIFETIME_MS,
        "Maximum pooled Postgres connection lifetime in milliseconds (1-86400000).",
    ),
];
