// SPDX-License-Identifier: Apache-2.0

//! Effective-timeout builder for MCP OAuth probes and refreshes.

use std::time::Duration;

use super::{DEFAULT_OAUTH_TIMEOUT, McpOAuthService};

impl McpOAuthService {
    /// Returns a clone with an effective outbound request timeout, clamped to
    /// the OAuth probe ceiling.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout
            .min(DEFAULT_OAUTH_TIMEOUT)
            .max(Duration::from_millis(1));
        self
    }
}
