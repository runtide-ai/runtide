// SPDX-License-Identifier: Apache-2.0

//! Anthropic-compatible error envelope and error taxonomy.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Top-level JSON body returned for every non-success response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorEnvelope {
    /// Envelope discriminator; always [`EnvelopeKind::Error`].
    #[serde(rename = "type")]
    pub kind: EnvelopeKind,
    /// The error payload.
    pub error: ErrorBody,
}

/// Discriminator for [`ErrorEnvelope`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EnvelopeKind {
    /// The only valid envelope kind.
    Error,
}

/// Machine-readable error classification carried in `error.type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ErrorKind {
    /// 400 — malformed request or invalid field value.
    #[serde(rename = "invalid_request_error")]
    InvalidRequest,
    /// 401 — missing or invalid credentials.
    #[serde(rename = "authentication_error")]
    Authentication,
    /// 403 — credentials lack permission for the resource.
    #[serde(rename = "permission_error")]
    Permission,
    /// 404 — the resource does not exist.
    #[serde(rename = "not_found_error")]
    NotFound,
    /// 409 — the request conflicts with current resource state.
    #[serde(rename = "conflict_error")]
    Conflict,
    /// 413 — the request body exceeds the allowed size.
    #[serde(rename = "request_too_large")]
    RequestTooLarge,
    /// 429 — the rate limit was exceeded.
    #[serde(rename = "rate_limit_error")]
    RateLimit,
    /// 500 — unexpected server failure.
    #[serde(rename = "api_error")]
    Api,
    /// 409 — memory content precondition failed.
    #[serde(rename = "memory_precondition_failed_error")]
    MemoryPreconditionFailed,
    /// 409 — memory path conflict.
    #[serde(rename = "memory_path_conflict_error")]
    MemoryPathConflict,
    /// 529 — the server or an upstream dependency is overloaded.
    #[serde(rename = "overloaded_error")]
    Overloaded,
}

/// Optional structured error details.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorDetails {
    /// Stable machine-readable error code.
    pub error_code: String,
}

/// Machine-readable and human-readable error detail.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorBody {
    /// Classification carried as `error.type`.
    #[serde(rename = "type")]
    pub kind: ErrorKind,
    /// Human-readable explanation safe to return to the caller.
    pub message: String,
    /// Optional structured details.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<ErrorDetails>,
}

/// Domain error that maps to an Anthropic-compatible HTTP error response.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ApiError {
    /// 400 `invalid_request_error`.
    #[error("{0}")]
    InvalidRequest(String),
    /// 401 `authentication_error`.
    #[error("{0}")]
    Authentication(String),
    /// 403 `permission_error`.
    #[error("{0}")]
    Permission(String),
    /// 404 `not_found_error`.
    #[error("{0}")]
    NotFound(String),
    /// 405 `invalid_request_error` for a known path reached with the wrong method.
    #[error("{0}")]
    MethodNotAllowed(String),
    /// 409 `conflict_error`.
    #[error("{0}")]
    Conflict(String),
    /// 412 `conflict_error` for stale claims, leases, or session tokens.
    #[error("{0}")]
    PreconditionFailed(String),
    /// 412 `conflict_error` for a failed heartbeat lease precondition.
    #[error("{0}")]
    HeartbeatPreconditionFailed(String),
    /// 413 `request_too_large`.
    #[error("{0}")]
    RequestTooLarge(String),
    /// 429 `rate_limit_error`.
    #[error("{0}")]
    RateLimit(String),
    /// 500 `api_error`.
    #[error("{0}")]
    Api(String),
    /// 409 `memory_precondition_failed_error`.
    #[error("{0}")]
    MemoryPreconditionFailed(String),
    /// 409 `memory_path_conflict_error`.
    #[error("{0}")]
    MemoryPathConflict(String),
    /// 503 `api_error` when a readiness dependency is unavailable.
    #[error("{0}")]
    Unavailable(String),
    /// 529 `overloaded_error`.
    #[error("{0}")]
    Overloaded(String),
    /// Coded error carrying a stable `details.error_code` alongside the
    /// existing Anthropic-compatible status and `error.type`.
    #[error("{message}")]
    Coded {
        /// HTTP status code.
        status: u16,
        /// Wire error classification.
        kind: ErrorKind,
        /// Human-readable message.
        message: String,
        /// Stable machine-readable code.
        code: &'static str,
    },
}

impl ApiError {
    /// HTTP status code this error is served with.
    pub const fn status_code(&self) -> u16 {
        match self {
            Self::InvalidRequest(_) => 400,
            Self::Authentication(_) => 401,
            Self::Permission(_) => 403,
            Self::NotFound(_) => 404,
            Self::MethodNotAllowed(_) => 405,
            Self::Conflict(_) | Self::MemoryPreconditionFailed(_) | Self::MemoryPathConflict(_) => {
                409
            }
            Self::PreconditionFailed(_) | Self::HeartbeatPreconditionFailed(_) => 412,
            Self::RequestTooLarge(_) => 413,
            Self::RateLimit(_) => 429,
            Self::Api(_) => 500,
            Self::Unavailable(_) => 503,
            Self::Overloaded(_) => 529,
            Self::Coded { status, .. } => *status,
        }
    }

    /// Wire classification emitted as `error.type`.
    pub const fn kind(&self) -> ErrorKind {
        match self {
            Self::InvalidRequest(_) | Self::MethodNotAllowed(_) => ErrorKind::InvalidRequest,
            Self::Authentication(_) => ErrorKind::Authentication,
            Self::Permission(_) => ErrorKind::Permission,
            Self::NotFound(_) => ErrorKind::NotFound,
            Self::Conflict(_)
            | Self::PreconditionFailed(_)
            | Self::HeartbeatPreconditionFailed(_) => ErrorKind::Conflict,
            Self::MemoryPreconditionFailed(_) => ErrorKind::MemoryPreconditionFailed,
            Self::MemoryPathConflict(_) => ErrorKind::MemoryPathConflict,
            Self::RequestTooLarge(_) => ErrorKind::RequestTooLarge,
            Self::RateLimit(_) => ErrorKind::RateLimit,
            Self::Api(_) | Self::Unavailable(_) => ErrorKind::Api,
            Self::Overloaded(_) => ErrorKind::Overloaded,
            Self::Coded { kind, .. } => *kind,
        }
    }

    /// Caller-facing message.
    pub fn message(&self) -> &str {
        match self {
            Self::InvalidRequest(message)
            | Self::Authentication(message)
            | Self::Permission(message)
            | Self::NotFound(message)
            | Self::MethodNotAllowed(message)
            | Self::Conflict(message)
            | Self::PreconditionFailed(message)
            | Self::HeartbeatPreconditionFailed(message)
            | Self::RequestTooLarge(message)
            | Self::RateLimit(message)
            | Self::MemoryPreconditionFailed(message)
            | Self::MemoryPathConflict(message)
            | Self::Api(message)
            | Self::Unavailable(message)
            | Self::Overloaded(message) => message,
            Self::Coded { message, .. } => message,
        }
    }

    /// Attaches a stable `details.error_code` to this error while preserving
    /// its HTTP status, `error.type`, and message.
    #[must_use]
    pub fn with_error_code(self, code: &'static str) -> Self {
        Self::Coded {
            status: self.status_code(),
            kind: self.kind(),
            message: self.message().to_owned(),
            code,
        }
    }

    /// Builds a coded `invalid_request_error` (HTTP 400).
    #[must_use]
    pub fn invalid_for_code(code: &'static str, message: impl Into<String>) -> Self {
        Self::InvalidRequest(message.into()).with_error_code(code)
    }

    /// Builds a coded `permission_error` (HTTP 403).
    #[must_use]
    pub fn permission_for_code(code: &'static str, message: impl Into<String>) -> Self {
        Self::Permission(message.into()).with_error_code(code)
    }

    /// Builds a coded `conflict_error` (HTTP 409).
    #[must_use]
    pub fn conflict_for_code(code: &'static str, message: impl Into<String>) -> Self {
        Self::Conflict(message.into()).with_error_code(code)
    }

    /// Builds a coded `rate_limit_error` (HTTP 429).
    #[must_use]
    pub fn rate_limit_for_code(code: &'static str, message: impl Into<String>) -> Self {
        Self::RateLimit(message.into()).with_error_code(code)
    }

    /// Builds a coded `503 api_error` for unavailable runtime state.
    #[must_use]
    pub fn unavailable_for_code(code: &'static str, message: impl Into<String>) -> Self {
        Self::Unavailable(message.into()).with_error_code(code)
    }

    /// Serializes this error into the envelope returned to clients.
    pub fn envelope(&self) -> ErrorEnvelope {
        let details = match self {
            Self::HeartbeatPreconditionFailed(_) => Some(ErrorDetails {
                error_code: "heartbeat_precondition_failed".to_owned(),
            }),
            Self::Coded { code, .. } => Some(ErrorDetails {
                error_code: (*code).to_owned(),
            }),
            _ => None,
        };
        ErrorEnvelope {
            kind: EnvelopeKind::Error,
            error: ErrorBody {
                kind: self.kind(),
                message: self.message().to_owned(),
                details,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CASES: [(ApiError, u16, ErrorKind); 15] = [
        (
            ApiError::InvalidRequest(String::new()),
            400,
            ErrorKind::InvalidRequest,
        ),
        (
            ApiError::Authentication(String::new()),
            401,
            ErrorKind::Authentication,
        ),
        (
            ApiError::Permission(String::new()),
            403,
            ErrorKind::Permission,
        ),
        (ApiError::NotFound(String::new()), 404, ErrorKind::NotFound),
        (
            ApiError::MethodNotAllowed(String::new()),
            405,
            ErrorKind::InvalidRequest,
        ),
        (ApiError::Conflict(String::new()), 409, ErrorKind::Conflict),
        (
            ApiError::PreconditionFailed(String::new()),
            412,
            ErrorKind::Conflict,
        ),
        (
            ApiError::HeartbeatPreconditionFailed(String::new()),
            412,
            ErrorKind::Conflict,
        ),
        (
            ApiError::RequestTooLarge(String::new()),
            413,
            ErrorKind::RequestTooLarge,
        ),
        (
            ApiError::RateLimit(String::new()),
            429,
            ErrorKind::RateLimit,
        ),
        (ApiError::Api(String::new()), 500, ErrorKind::Api),
        (
            ApiError::MemoryPreconditionFailed(String::new()),
            409,
            ErrorKind::MemoryPreconditionFailed,
        ),
        (
            ApiError::MemoryPathConflict(String::new()),
            409,
            ErrorKind::MemoryPathConflict,
        ),
        (ApiError::Unavailable(String::new()), 503, ErrorKind::Api),
        (
            ApiError::Overloaded(String::new()),
            529,
            ErrorKind::Overloaded,
        ),
    ];

    #[test]
    fn status_and_kind_match_each_variant() {
        for (error, status, kind) in CASES {
            assert_eq!(error.status_code(), status, "{error:?}");
            assert_eq!(error.kind(), kind, "{error:?}");
        }
    }

    #[test]
    fn envelope_uses_anthropic_wire_shape() {
        let error = ApiError::NotFound("agent not found".to_owned());
        let json = serde_json::to_value(error.envelope()).expect("serialize envelope");
        assert_eq!(
            json,
            serde_json::json!({
                "type": "error",
                "error": {
                    "type": "not_found_error",
                    "message": "agent not found",
                },
            })
        );
    }

    #[test]
    fn display_prints_the_message() {
        let error = ApiError::Conflict("stale revision".to_owned());
        assert_eq!(error.to_string(), "stale revision");
        assert_eq!(error.message(), "stale revision");
    }
}
