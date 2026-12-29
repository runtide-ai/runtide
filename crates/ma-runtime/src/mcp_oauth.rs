// SPDX-License-Identifier: Apache-2.0

//! Shared MCP OAuth refresh exchange, guarded HTTP, and validation probes.

mod outbound;
mod parse;
mod refresh;
mod timeout;
mod types;

pub use types::{
    CapturedHttpResponse, OAuthCredentialState, OAuthRefreshConfig, OAuthRuntimeConfig,
    OAuthTiming, RefreshOutcome, TokenEndpointAuth,
};

use std::sync::Arc;
use std::time::Duration;

use ma_store::Store;
use ma_store::kms::Kms;

/// Default outbound timeout for OAuth refresh and validation probes.
pub const DEFAULT_OAUTH_TIMEOUT: Duration = Duration::from_secs(10);
/// Maximum captured response body length in characters.
pub const MAX_CAPTURE_CHARS: usize = 2048;
const MAX_TOKEN_PARSE_BYTES: usize = 8 * 1024;
const MAX_PROBE_READ_BYTES: usize = 8 * 1024;
const TEN_YEARS_SECONDS: i64 = 10 * 365 * 24 * 60 * 60;
const PERMANENT_OAUTH_ERRORS: &[&str] = &[
    "invalid_refresh_token",
    "invalid_grant",
    "invalid_client",
    "invalid_auth",
    "account_inactive",
    "token_revoked",
    "unauthorized_client",
    "unsupported_grant_type",
    "invalid_scope",
];

/// Shared service for guarded OAuth refresh exchanges and MCP probes.
#[derive(Clone)]
pub struct McpOAuthService {
    store: Store,
    kms: Arc<dyn Kms>,
    production: bool,
    allowed_hosts: Vec<String>,
    timeout: Duration,
    timing: OAuthTiming,
}

impl std::fmt::Debug for McpOAuthService {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("McpOAuthService")
            .field("production", &self.production)
            .field("allowed_hosts", &self.allowed_hosts)
            .field("timeout", &self.timeout)
            .field("timing", &self.timing)
            .finish_non_exhaustive()
    }
}

impl McpOAuthService {
    /// Creates a service bound to the store, KMS, and egress policy.
    #[must_use]
    pub fn new(
        store: Store,
        kms: Arc<dyn Kms>,
        production: bool,
        allowed_hosts: Vec<String>,
        timeout: Duration,
    ) -> Self {
        Self {
            store,
            kms,
            production,
            allowed_hosts,
            timeout,
            timing: OAuthTiming::default(),
        }
    }

    /// Overrides the single-flight lease timing (used by tests).
    #[must_use]
    pub fn with_timing(mut self, timing: OAuthTiming) -> Self {
        self.timing = timing;
        self
    }
}

#[cfg(test)]
mod tests;
