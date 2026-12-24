// SPDX-License-Identifier: Apache-2.0

//! Postgres connection pool timeout configuration-file keys.

use super::{SettingSpec, plain};
use crate::config::{
    ENV_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS, ENV_DATABASE_MAX_LIFETIME_MS,
    ENV_DATABASE_STATEMENT_TIMEOUT_MS,
};

pub(super) const SETTINGS: &[SettingSpec] = &[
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
