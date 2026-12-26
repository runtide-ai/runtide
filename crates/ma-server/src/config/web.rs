// SPDX-License-Identifier: Apache-2.0

//! Typed configuration for the server-executed web tools.

use std::fmt;

use secrecy::SecretString;

use super::ConfigError;
use super::check::rows::{
    SettingRow, UNSET, optional_secret, push_optional, push_plain, push_secret,
};
use super::env::{optional, parse_usize, validate_public_url};
use super::limits::{
    MAX_WEB_FETCH_MAX_BYTES, MAX_WEB_FETCH_MAX_REDIRECTS, MAX_WEB_TIMEOUT_SECONDS,
    parse_bounded_positive,
};
use super::load::LoadedConfig;
use super::schema::{SettingSpec, plain};
use super::validate::require_https;

pub(crate) const ENV_WEB_ALLOWED_HOSTS: &str = "MA_WEB_ALLOWED_HOSTS";
pub(crate) const ENV_WEB_TIMEOUT_SECONDS: &str = "MA_WEB_TIMEOUT_SECONDS";
pub(crate) const ENV_WEB_FETCH_MAX_BYTES: &str = "MA_WEB_FETCH_MAX_BYTES";
pub(crate) const ENV_WEB_FETCH_MAX_REDIRECTS: &str = "MA_WEB_FETCH_MAX_REDIRECTS";
pub(crate) const ENV_WEB_SEARCH_ENDPOINT: &str = "MA_WEB_SEARCH_ENDPOINT";
pub(crate) const ENV_WEB_SEARCH_API_KEY: &str = "MA_WEB_SEARCH_API_KEY";

pub(crate) const DEFAULT_WEB_TIMEOUT_SECONDS: u64 = 30;
pub(crate) const DEFAULT_WEB_FETCH_MAX_BYTES: usize = 1024 * 1024;
pub(crate) const DEFAULT_WEB_FETCH_MAX_REDIRECTS: usize = 3;

/// Runtime configuration for `web_fetch` and `web_search`.
#[derive(Clone)]
pub struct WebConfig {
    /// Hostnames allowed to resolve to non-global addresses in production.
    pub allowed_hosts: Vec<String>,
    /// Per-operation timeout in seconds.
    pub timeout_seconds: u64,
    /// Maximum response bytes read for one fetch (larger bodies are truncated).
    pub fetch_max_bytes: usize,
    /// Maximum redirects followed by one fetch.
    pub fetch_max_redirects: usize,
    /// Optional Tavily-compatible JSON search endpoint; unset disables `web_search`.
    pub search_endpoint: Option<String>,
    /// Optional bearer API key for the search endpoint (never logged or emitted).
    pub search_api_key: Option<SecretString>,
}

impl Default for WebConfig {
    fn default() -> Self {
        Self {
            allowed_hosts: Vec::new(),
            timeout_seconds: DEFAULT_WEB_TIMEOUT_SECONDS,
            fetch_max_bytes: DEFAULT_WEB_FETCH_MAX_BYTES,
            fetch_max_redirects: DEFAULT_WEB_FETCH_MAX_REDIRECTS,
            search_endpoint: None,
            search_api_key: None,
        }
    }
}

impl fmt::Debug for WebConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WebConfig")
            .field("allowed_hosts", &self.allowed_hosts)
            .field("timeout_seconds", &self.timeout_seconds)
            .field("fetch_max_bytes", &self.fetch_max_bytes)
            .field("fetch_max_redirects", &self.fetch_max_redirects)
            .field("search_endpoint", &self.search_endpoint)
            .field(
                "search_api_key",
                &self.search_api_key.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

impl WebConfig {
    pub(super) fn parse<F>(lookup: &F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let allowed_hosts = optional(lookup, ENV_WEB_ALLOWED_HOSTS)
            .map(|value| {
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|host| !host.is_empty())
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        let timeout_seconds = parse_bounded_positive::<u64>(
            ENV_WEB_TIMEOUT_SECONDS,
            optional(lookup, ENV_WEB_TIMEOUT_SECONDS),
            DEFAULT_WEB_TIMEOUT_SECONDS,
            MAX_WEB_TIMEOUT_SECONDS,
        )?;
        let fetch_max_bytes = parse_bounded_positive::<usize>(
            ENV_WEB_FETCH_MAX_BYTES,
            optional(lookup, ENV_WEB_FETCH_MAX_BYTES),
            DEFAULT_WEB_FETCH_MAX_BYTES,
            MAX_WEB_FETCH_MAX_BYTES,
        )?;
        let fetch_max_redirects = match optional(lookup, ENV_WEB_FETCH_MAX_REDIRECTS) {
            None => DEFAULT_WEB_FETCH_MAX_REDIRECTS,
            Some(value) => {
                let parsed = parse_usize(ENV_WEB_FETCH_MAX_REDIRECTS, &value)?;
                if parsed > MAX_WEB_FETCH_MAX_REDIRECTS {
                    return Err(ConfigError::Invalid {
                        name: ENV_WEB_FETCH_MAX_REDIRECTS,
                        reason: format!("must be at most {MAX_WEB_FETCH_MAX_REDIRECTS} redirects"),
                    });
                }
                parsed
            }
        };
        let search_endpoint = optional(lookup, ENV_WEB_SEARCH_ENDPOINT);
        if let Some(endpoint) = &search_endpoint {
            validate_public_url(ENV_WEB_SEARCH_ENDPOINT, endpoint)?;
        }
        let search_api_key = optional(lookup, ENV_WEB_SEARCH_API_KEY).map(SecretString::from);
        Ok(Self {
            allowed_hosts,
            timeout_seconds,
            fetch_max_bytes,
            fetch_max_redirects,
            search_endpoint,
            search_api_key,
        })
    }

    pub(super) fn validate_runtime(&self, production: bool) -> Result<(), ConfigError> {
        if production && let Some(endpoint) = self.search_endpoint.as_deref() {
            require_https(ENV_WEB_SEARCH_ENDPOINT, endpoint)?;
        }
        Ok(())
    }

    pub(super) fn push_rows(&self, rows: &mut Vec<SettingRow>, loaded: &LoadedConfig) {
        let web_hosts = if self.allowed_hosts.is_empty() {
            UNSET.to_owned()
        } else {
            self.allowed_hosts.join(",")
        };
        push_plain(rows, loaded, "web_allowed_hosts", web_hosts);
        push_plain(
            rows,
            loaded,
            "web_timeout_seconds",
            self.timeout_seconds.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "web_fetch_max_bytes",
            self.fetch_max_bytes.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "web_fetch_max_redirects",
            self.fetch_max_redirects.to_string(),
        );
        push_optional(
            rows,
            loaded,
            "web_search_endpoint",
            self.search_endpoint.clone(),
        );
        push_secret(
            rows,
            loaded,
            "web_search_api_key",
            optional_secret(&self.search_api_key),
        );
    }
}

pub(crate) const SETTINGS: &[SettingSpec] = &[
    plain(
        "web_allowed_hosts",
        ENV_WEB_ALLOWED_HOSTS,
        "Comma-separated web tool hostnames allowed to resolve privately in production.",
    ),
    plain(
        "web_timeout_seconds",
        ENV_WEB_TIMEOUT_SECONDS,
        "Per-operation timeout in seconds for web_fetch and web_search (range 1-300).",
    ),
    plain(
        "web_fetch_max_bytes",
        ENV_WEB_FETCH_MAX_BYTES,
        "Maximum response bytes read for one web_fetch request (range 1-16777216).",
    ),
    plain(
        "web_fetch_max_redirects",
        ENV_WEB_FETCH_MAX_REDIRECTS,
        "Maximum redirects followed by one web_fetch request (range 0-10).",
    ),
    plain(
        "web_search_endpoint",
        ENV_WEB_SEARCH_ENDPOINT,
        "Tavily-compatible JSON search endpoint for web_search; unset disables the tool.",
    ),
    SettingSpec {
        key: "web_search_api_key",
        env: ENV_WEB_SEARCH_API_KEY,
        aliases: &[],
        secret: true,
        description: "Optional bearer API key for the web_search endpoint (redacted in reports).",
    },
];
