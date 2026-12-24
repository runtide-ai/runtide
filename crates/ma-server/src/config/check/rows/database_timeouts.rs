// SPDX-License-Identifier: Apache-2.0

//! Database pool timeout rows for `ma-server config check`.

use super::{SettingRow, push_plain};
use crate::config::{Config, LoadedConfig};

pub(super) fn push_rows(rows: &mut Vec<SettingRow>, config: &Config, loaded: &LoadedConfig) {
    push_plain(
        rows,
        loaded,
        "database_acquire_timeout_ms",
        config.database_acquire_timeout_ms.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "database_statement_timeout_ms",
        config.database_statement_timeout_ms.to_string(),
    );
    push_plain(
        rows,
        loaded,
        "database_idle_in_transaction_session_timeout_ms",
        config
            .database_idle_in_transaction_session_timeout_ms
            .to_string(),
    );
    push_plain(
        rows,
        loaded,
        "database_max_lifetime_ms",
        config.database_max_lifetime_ms.to_string(),
    );
}
