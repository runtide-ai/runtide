// SPDX-License-Identifier: Apache-2.0

//! Typed logging, metrics authentication, and OpenTelemetry export settings.

use std::fmt;

use secrecy::SecretString;

use super::ConfigError;
use super::check::rows::{SettingRow, optional_secret, push_optional, push_plain, push_secret};
use super::env::{optional, validate_public_url};
use super::load::LoadedConfig;
use super::schema::{SettingSpec, plain};
use super::validate::require_https;

pub(crate) const ENV_LOG_FORMAT: &str = "MA_LOG_FORMAT";
pub(crate) const ENV_METRICS_TOKEN: &str = "MA_METRICS_TOKEN";
pub(crate) const ENV_OTEL_EXPORTER_OTLP_ENDPOINT: &str = "MA_OTEL_EXPORTER_OTLP_ENDPOINT";
pub(crate) const ENV_OTEL_SERVICE_NAME: &str = "MA_OTEL_SERVICE_NAME";
pub(crate) const ENV_OTEL_SAMPLE_RATE: &str = "MA_OTEL_SAMPLE_RATE";

pub(super) const DEFAULT_OTEL_SERVICE_NAME: &str = "ma-server";
pub(super) const DEFAULT_OTEL_SAMPLE_RATE: f64 = 1.0;

/// Log output format selected by `MA_LOG_FORMAT`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LogFormat {
    /// Human-readable text output (default).
    #[default]
    Text,
    /// One structured JSON object per log line.
    Json,
}

impl LogFormat {
    /// Parses `text` or `json`.
    pub fn parse(value: &str) -> Result<Self, ConfigError> {
        match value.trim() {
            "text" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            other => Err(ConfigError::Invalid {
                name: ENV_LOG_FORMAT,
                reason: format!("expected text or json, got {other:?}"),
            }),
        }
    }

    /// Returns the configuration spelling of this format.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Json => "json",
        }
    }
}

pub(super) fn parse_log_format_value(value: Option<String>) -> Result<LogFormat, ConfigError> {
    match value.as_deref().map(str::trim) {
        None | Some("") => Ok(LogFormat::Text),
        Some(value) => LogFormat::parse(value),
    }
}

/// Logging, metrics protection, and OpenTelemetry tracing settings.
#[derive(Clone)]
pub struct ObservabilityConfig {
    /// Log output format (`MA_LOG_FORMAT`).
    pub log_format: LogFormat,
    /// Optional bearer token protecting `/metrics` (`MA_METRICS_TOKEN`).
    pub metrics_token: Option<SecretString>,
    /// Optional OTLP/HTTP traces endpoint (`MA_OTEL_EXPORTER_OTLP_ENDPOINT`).
    pub otel_exporter_otlp_endpoint: Option<String>,
    /// Service name attached to exported spans (`MA_OTEL_SERVICE_NAME`).
    pub otel_service_name: String,
    /// Fraction of requests sampled for traces, 0.0..=1.0 (`MA_OTEL_SAMPLE_RATE`).
    pub otel_sample_rate: f64,
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            log_format: LogFormat::Text,
            metrics_token: None,
            otel_exporter_otlp_endpoint: None,
            otel_service_name: DEFAULT_OTEL_SERVICE_NAME.to_owned(),
            otel_sample_rate: DEFAULT_OTEL_SAMPLE_RATE,
        }
    }
}

impl fmt::Debug for ObservabilityConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ObservabilityConfig")
            .field("log_format", &self.log_format)
            .field(
                "metrics_token",
                &self.metrics_token.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "otel_exporter_otlp_endpoint",
                &self.otel_exporter_otlp_endpoint,
            )
            .field("otel_service_name", &self.otel_service_name)
            .field("otel_sample_rate", &self.otel_sample_rate)
            .finish()
    }
}

impl ObservabilityConfig {
    pub(super) fn parse<F>(lookup: &F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let log_format = parse_log_format_value(optional(lookup, ENV_LOG_FORMAT))?;
        let metrics_token = optional(lookup, ENV_METRICS_TOKEN).map(SecretString::from);
        let otel_exporter_otlp_endpoint = optional(lookup, ENV_OTEL_EXPORTER_OTLP_ENDPOINT);
        if let Some(endpoint) = &otel_exporter_otlp_endpoint {
            validate_public_url(ENV_OTEL_EXPORTER_OTLP_ENDPOINT, endpoint)?;
        }
        let otel_service_name = optional(lookup, ENV_OTEL_SERVICE_NAME)
            .unwrap_or_else(|| DEFAULT_OTEL_SERVICE_NAME.to_owned());
        let otel_sample_rate = match optional(lookup, ENV_OTEL_SAMPLE_RATE) {
            None => DEFAULT_OTEL_SAMPLE_RATE,
            Some(value) => {
                let parsed = value.parse::<f64>().map_err(|error| ConfigError::Invalid {
                    name: ENV_OTEL_SAMPLE_RATE,
                    reason: error.to_string(),
                })?;
                if !parsed.is_finite() || !(0.0..=1.0).contains(&parsed) {
                    return Err(ConfigError::Invalid {
                        name: ENV_OTEL_SAMPLE_RATE,
                        reason: "must be between 0.0 and 1.0".to_owned(),
                    });
                }
                parsed
            }
        };
        Ok(Self {
            log_format,
            metrics_token,
            otel_exporter_otlp_endpoint,
            otel_service_name,
            otel_sample_rate,
        })
    }

    pub(super) fn validate_runtime(&self, production: bool) -> Result<(), ConfigError> {
        if production && let Some(endpoint) = self.otel_exporter_otlp_endpoint.as_deref() {
            require_https(ENV_OTEL_EXPORTER_OTLP_ENDPOINT, endpoint)?;
        }
        Ok(())
    }

    pub(super) fn push_rows(&self, rows: &mut Vec<SettingRow>, loaded: &LoadedConfig) {
        push_plain(rows, loaded, "log_format", self.log_format.as_str());
        push_secret(
            rows,
            loaded,
            "metrics_token",
            optional_secret(&self.metrics_token),
        );
        push_optional(
            rows,
            loaded,
            "otel_exporter_otlp_endpoint",
            self.otel_exporter_otlp_endpoint.clone(),
        );
        push_plain(
            rows,
            loaded,
            "otel_service_name",
            self.otel_service_name.clone(),
        );
        push_plain(
            rows,
            loaded,
            "otel_sample_rate",
            self.otel_sample_rate.to_string(),
        );
    }
}

pub(crate) const SETTINGS: &[SettingSpec] = &[
    plain(
        "log_format",
        ENV_LOG_FORMAT,
        "Structured logging format: text or json.",
    ),
    SettingSpec {
        key: "metrics_token",
        env: ENV_METRICS_TOKEN,
        aliases: &[],
        secret: true,
        description: "Optional bearer token protecting GET /metrics (redacted in reports).",
    },
    plain(
        "otel_exporter_otlp_endpoint",
        ENV_OTEL_EXPORTER_OTLP_ENDPOINT,
        "Optional OTLP/HTTP traces endpoint.",
    ),
    plain(
        "otel_service_name",
        ENV_OTEL_SERVICE_NAME,
        "Service name attached to exported spans.",
    ),
    plain(
        "otel_sample_rate",
        ENV_OTEL_SAMPLE_RATE,
        "Fraction of requests sampled for traces (0.0..=1.0).",
    ),
];
