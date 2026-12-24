// SPDX-License-Identifier: Apache-2.0

//! Config accessors for fallback connection strings and runtime policies.

use secrecy::SecretString;

use super::Config;

impl Config {
    /// Returns the connection string used by background workers.
    ///
    /// Falls back to `database_url` when `MA_DATABASE_BACKGROUND_URL` is unset.
    #[must_use]
    pub fn background_database_url(&self) -> &SecretString {
        self.database_background_url
            .as_ref()
            .unwrap_or(&self.database_url)
    }

    /// Returns the connection string used by migrations and constraint checks.
    #[must_use]
    pub fn migration_database_url(&self) -> &SecretString {
        self.database_migrate_url
            .as_ref()
            .unwrap_or(&self.database_url)
    }

    /// Returns the thinking-content extension policy snapshot for new attempts.
    #[must_use]
    pub fn thinking_content_policy(&self) -> ma_harness::ThinkingContentPolicy {
        ma_harness::ThinkingContentPolicy {
            enabled: self.thinking_content_enabled,
            max_bytes: self.thinking_content_max_bytes,
        }
    }
}
