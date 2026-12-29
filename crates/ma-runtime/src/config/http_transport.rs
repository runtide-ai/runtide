// SPDX-License-Identifier: Apache-2.0

//! HTTP listener transport bounds: connection cap, request-head timeout, and
//! request-body wall-clock deadline.

use super::ConfigError;
use super::check::rows::{SettingRow, push_plain};
use super::env::{optional, parse_positive};
use super::load::LoadedConfig;
use super::schema::{SettingSpec, plain};

pub(crate) const ENV_HTTP_MAX_CONNECTIONS: &str = "MA_HTTP_MAX_CONNECTIONS";
pub(crate) const ENV_HTTP_HEADER_READ_TIMEOUT_SECONDS: &str = "MA_HTTP_HEADER_READ_TIMEOUT_SECONDS";
pub(crate) const ENV_HTTP_REQUEST_BODY_TIMEOUT_SECONDS: &str =
    "MA_HTTP_REQUEST_BODY_TIMEOUT_SECONDS";
pub(super) const DEFAULT_HTTP_MAX_CONNECTIONS: u32 = 1024;
pub(crate) const DEFAULT_HTTP_HEADER_READ_TIMEOUT_SECONDS: u64 = 10;
pub(crate) const DEFAULT_HTTP_REQUEST_BODY_TIMEOUT_SECONDS: u64 = 60;

/// Parsed HTTP listener transport bounds.
#[derive(Debug, Clone, Copy)]
pub(super) struct HttpTransportConfig {
    /// Maximum concurrent accepted connections.
    pub(super) max_connections: u32,
    /// Deadline for request-head reads and idle keep-alive waits.
    pub(super) header_read_timeout_seconds: u64,
    /// Wall-clock deadline for reading a request body.
    pub(super) request_body_timeout_seconds: u64,
}

impl HttpTransportConfig {
    pub(super) fn parse<F>(lookup: &F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        Ok(Self {
            max_connections: parse_positive::<u32>(
                ENV_HTTP_MAX_CONNECTIONS,
                optional(lookup, ENV_HTTP_MAX_CONNECTIONS),
                DEFAULT_HTTP_MAX_CONNECTIONS,
            )?,
            header_read_timeout_seconds: parse_positive::<u64>(
                ENV_HTTP_HEADER_READ_TIMEOUT_SECONDS,
                optional(lookup, ENV_HTTP_HEADER_READ_TIMEOUT_SECONDS),
                DEFAULT_HTTP_HEADER_READ_TIMEOUT_SECONDS,
            )?,
            request_body_timeout_seconds: parse_positive::<u64>(
                ENV_HTTP_REQUEST_BODY_TIMEOUT_SECONDS,
                optional(lookup, ENV_HTTP_REQUEST_BODY_TIMEOUT_SECONDS),
                DEFAULT_HTTP_REQUEST_BODY_TIMEOUT_SECONDS,
            )?,
        })
    }

    pub(super) fn push_rows(&self, rows: &mut Vec<SettingRow>, loaded: &LoadedConfig) {
        push_plain(
            rows,
            loaded,
            "http_max_connections",
            self.max_connections.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "http_header_read_timeout_seconds",
            self.header_read_timeout_seconds.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "http_request_body_timeout_seconds",
            self.request_body_timeout_seconds.to_string(),
        );
    }
}

pub(super) const SETTINGS: &[SettingSpec] = &[
    plain(
        "http_max_connections",
        ENV_HTTP_MAX_CONNECTIONS,
        "Maximum concurrent accepted HTTP listener connections (must be positive).",
    ),
    plain(
        "http_header_read_timeout_seconds",
        ENV_HTTP_HEADER_READ_TIMEOUT_SECONDS,
        "Seconds to read a request header block and to keep an idle keep-alive connection open (must be positive).",
    ),
    plain(
        "http_request_body_timeout_seconds",
        ENV_HTTP_REQUEST_BODY_TIMEOUT_SECONDS,
        "Wall-clock seconds allowed to read a request body (must be positive).",
    ),
];
