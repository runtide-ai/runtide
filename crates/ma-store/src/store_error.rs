// SPDX-License-Identifier: Apache-2.0

//! Typed persistence errors and SQL error mapping helpers.

use ma_domain::ErrorCode;
use ma_domain::authorization::IsolationProfile;
use thiserror::Error;

use crate::blob::BlobError;
use crate::kms::CryptoError;

/// Errors returned by the persistence layer.
#[derive(Debug, Error)]
pub enum StoreError {
    /// The configured database URL could not be parsed.
    #[error("invalid database URL: {0}")]
    Config(String),
    /// A database operation failed.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    /// A migration failed to apply.
    #[error("migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
    /// The resource does not exist in the workspace.
    #[error("not found")]
    NotFound,
    /// The caller is not allowed to perform this privileged operation.
    #[error("{0}")]
    Forbidden(String),
    /// A configured workspace quota or limit rejects the operation.
    #[error("{0}")]
    RateLimited(String),
    /// The request conflicts with current state.
    #[error("{0}")]
    Conflict(String),
    /// Coded `invalid_request_error`.
    #[error("{message}")]
    InvalidCoded {
        /// Stable `details.error_code`.
        code: &'static str,
        /// Human-readable message.
        message: String,
    },
    /// Coded `permission_error`.
    #[error("{message}")]
    ForbiddenCoded {
        /// Stable `details.error_code`.
        code: &'static str,
        /// Human-readable message.
        message: String,
    },
    /// Coded `conflict_error`.
    #[error("{message}")]
    ConflictCoded {
        /// Stable `details.error_code`.
        code: &'static str,
        /// Human-readable message.
        message: String,
    },
    /// Coded `rate_limit_error`.
    #[error("{message}")]
    RateLimitedCoded {
        /// Stable `details.error_code`.
        code: &'static str,
        /// Human-readable message.
        message: String,
    },
    /// The request failed an optimistic precondition.
    #[error("{0}")]
    PreconditionFailed(String),
    /// A memory path conflicts with an existing memory path.
    #[error("memory path conflict")]
    MemoryPathConflict,
    /// A memory write failed its content hash precondition.
    #[error("memory precondition failed")]
    MemoryPreconditionFailed,
    /// A session token no longer matches a live claim generation.
    #[error("session token is no longer active")]
    SessionTokenStale,
    /// A harness owner no longer holds the active run lease.
    #[error("harness lease is no longer active")]
    HarnessLeaseLost,
    /// A dream executor no longer holds the active dream lease.
    #[error("dream lease is no longer active")]
    DreamLeaseLost,
    /// The request is invalid for current state.
    #[error("{0}")]
    Invalid(String),
    /// Cryptographic operation failed.
    #[error("crypto error: {0}")]
    Crypto(String),
    /// Blob store operation failed.
    #[error("blob error: {0}")]
    Blob(String),
    /// The local isolation profile is weaker than the database marker and the
    /// explicit startup relaxation flag was not supplied.
    #[error(
        "local isolation profile {local} is weaker than the database marker {marker}; \
         refusing to start without --allow-isolation-profile-relaxation"
    )]
    IsolationProfileRegression {
        /// Profile configured for this process.
        local: IsolationProfile,
        /// Profile recorded in the database marker.
        marker: IsolationProfile,
    },
    /// The deployment isolation profile marker row is absent.
    #[error("deployment isolation profile marker is missing")]
    IsolationProfileMarkerMissing,
}

impl StoreError {
    /// Builds a coded invalid-request error.
    #[must_use]
    pub fn invalid(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::InvalidCoded {
            code: code.as_str(),
            message: message.into(),
        }
    }

    /// Builds a coded permission error.
    #[must_use]
    pub fn forbidden(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::ForbiddenCoded {
            code: code.as_str(),
            message: message.into(),
        }
    }

    /// Builds a coded conflict error.
    #[must_use]
    pub fn conflict(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::ConflictCoded {
            code: code.as_str(),
            message: message.into(),
        }
    }

    /// Builds a coded rate-limit error.
    #[must_use]
    pub fn rate_limited(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::RateLimitedCoded {
            code: code.as_str(),
            message: message.into(),
        }
    }
}

impl From<CryptoError> for StoreError {
    fn from(error: CryptoError) -> Self {
        Self::Crypto(error.to_string())
    }
}

impl From<BlobError> for StoreError {
    fn from(error: BlobError) -> Self {
        Self::Blob(error.to_string())
    }
}
