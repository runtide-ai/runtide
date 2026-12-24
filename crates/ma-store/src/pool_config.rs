// SPDX-License-Identifier: Apache-2.0

//! Bounded Postgres pool timeouts and SQLx connection/pool options.
//!
//! Timeout nesting: waiting for a pooled connection is bounded by
//! [`DEFAULT_ACQUIRE_TIMEOUT_MS`], one running SQL statement is bounded by
//! [`DEFAULT_STATEMENT_TIMEOUT_MS`], an open transaction left idle between
//! statements is reaped after [`DEFAULT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS`],
//! and pooled sessions are recycled after [`DEFAULT_MAX_LIFETIME_MS`].

use std::str::FromStr;
use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

use crate::{DatabasePoolMode, StoreConfig, StoreError};

/// Default time to wait for a connection from either pool, in milliseconds.
pub const DEFAULT_ACQUIRE_TIMEOUT_MS: u64 = 5_000;
/// Default per-statement timeout applied to both pools, in milliseconds.
pub const DEFAULT_STATEMENT_TIMEOUT_MS: u64 = 120_000;
/// Default idle-in-transaction session timeout for both pools, in milliseconds.
pub const DEFAULT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS: u64 = 300_000;
/// Default maximum lifetime of pooled connections, in milliseconds.
pub const DEFAULT_MAX_LIFETIME_MS: u64 = 1_800_000;
/// Maximum configurable per-statement timeout, in milliseconds (one hour).
pub const MAX_STATEMENT_TIMEOUT_MS: u64 = 3_600_000;
/// Maximum configurable idle-in-transaction session timeout, in milliseconds.
pub const MAX_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS: u64 = 3_600_000;
/// Maximum configurable pooled connection lifetime, in milliseconds (24 hours).
pub const MAX_CONNECTION_LIFETIME_MS: u64 = 86_400_000;

pub(crate) fn validate(config: &StoreConfig) -> Result<(), StoreError> {
    validate_pool_timeout(
        "statement_timeout",
        config.statement_timeout,
        MAX_STATEMENT_TIMEOUT_MS,
    )?;
    validate_pool_timeout(
        "idle_in_transaction_session_timeout",
        config.idle_in_transaction_session_timeout,
        MAX_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS,
    )?;
    validate_pool_timeout(
        "max_lifetime",
        config.max_lifetime,
        MAX_CONNECTION_LIFETIME_MS,
    )
}

fn validate_pool_timeout(name: &str, value: Duration, max_ms: u64) -> Result<(), StoreError> {
    let millis = value.as_millis();
    if millis == 0 || millis > u128::from(max_ms) {
        return Err(StoreError::Config(format!(
            "{name} must be between 1 and {max_ms} milliseconds"
        )));
    }
    Ok(())
}

pub(crate) fn pool_options(config: &StoreConfig, max_connections: u32) -> PgPoolOptions {
    PgPoolOptions::new()
        .max_connections(max_connections)
        .acquire_timeout(config.acquire_timeout)
        .max_lifetime(config.max_lifetime)
}

fn timeout_millis(value: Duration) -> u64 {
    u64::try_from(value.as_millis()).unwrap_or(u64::MAX)
}

pub(crate) fn parse_options(config: &StoreConfig) -> Result<PgConnectOptions, StoreError> {
    let options = PgConnectOptions::from_str(&config.database_url)
        .map_err(|error| StoreError::Config(error.to_string()))?
        .options([
            (
                "statement_timeout",
                timeout_millis(config.statement_timeout).to_string(),
            ),
            (
                "idle_in_transaction_session_timeout",
                timeout_millis(config.idle_in_transaction_session_timeout).to_string(),
            ),
        ]);
    match config.pool_mode {
        DatabasePoolMode::Direct => Ok(options),
        DatabasePoolMode::TransactionPooler => Ok(options.statement_cache_capacity(0)),
    }
}
