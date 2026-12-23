// SPDX-License-Identifier: Apache-2.0

//! HTTP error response conversion and handler result alias.

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use ma_api::ApiError;
use ma_store::StoreError;
use ma_store::blob::BlobError;

/// Builds the Anthropic error envelope response for `error`.
pub(crate) fn error_response(error: &ApiError) -> Response {
    let status =
        StatusCode::from_u16(error.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (status, Json(error.envelope())).into_response()
}

/// Handler error wrapper implementing `IntoResponse`.
#[derive(Debug)]
pub(crate) struct ApiFailure(pub ApiError);

impl IntoResponse for ApiFailure {
    fn into_response(self) -> Response {
        error_response(&self.0)
    }
}

impl From<ApiError> for ApiFailure {
    fn from(error: ApiError) -> Self {
        Self(error)
    }
}

impl From<StoreError> for ApiFailure {
    fn from(error: StoreError) -> Self {
        Self(store_error(error))
    }
}

/// Maps a store error to the wire error, logging internal failures.
pub(crate) fn store_error(error: StoreError) -> ApiError {
    match error {
        StoreError::NotFound => ApiError::NotFound("resource not found".to_owned()),
        StoreError::Forbidden(message) => ApiError::Permission(message),
        StoreError::RateLimited(message) => ApiError::RateLimit(message),
        StoreError::MemoryPreconditionFailed => {
            ApiError::MemoryPreconditionFailed("memory precondition failed".to_owned())
        }
        StoreError::MemoryPathConflict => {
            ApiError::MemoryPathConflict("memory path conflict".to_owned())
        }
        StoreError::Conflict(message) => ApiError::Conflict(message),
        StoreError::InvalidCoded { code, message } => ApiError::invalid_for_code(code, message),
        StoreError::ForbiddenCoded { code, message } => {
            ApiError::permission_for_code(code, message)
        }
        StoreError::ConflictCoded { code, message } => ApiError::conflict_for_code(code, message),
        StoreError::RateLimitedCoded { code, message } => {
            ApiError::rate_limit_for_code(code, message)
        }
        StoreError::PreconditionFailed(message) => ApiError::HeartbeatPreconditionFailed(message),
        StoreError::SessionTokenStale => {
            ApiError::PreconditionFailed("session token is no longer active".to_owned())
        }
        StoreError::Invalid(message) => ApiError::InvalidRequest(message),
        other => {
            tracing::error!(%other, "store operation failed");
            ApiError::Api("internal server error".to_owned())
        }
    }
}

impl From<BlobError> for ApiFailure {
    fn from(error: BlobError) -> Self {
        match error {
            BlobError::NotFound(_) => Self(ApiError::NotFound("blob not found".to_owned())),
            BlobError::InvalidKey(message) => Self(ApiError::InvalidRequest(message)),
            other => {
                tracing::error!(%other, "blob operation failed");
                Self(ApiError::Api("storage unavailable".to_owned()))
            }
        }
    }
}

/// Convenience result type for HTTP handlers.
pub(crate) type ApiResult<T> = Result<T, ApiFailure>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_session_fence_maps_to_412_precondition_failed() {
        let error = store_error(StoreError::SessionTokenStale);
        assert_eq!(error.status_code(), 412);
        assert_eq!(error.kind(), ma_api::ErrorKind::Conflict);
        let envelope = error.envelope();
        assert_eq!(envelope.error.details, None);
    }

    #[test]
    fn memory_store_errors_map_to_specific_wire_kinds() {
        let conflict = store_error(StoreError::MemoryPathConflict);
        assert_eq!(conflict.status_code(), 409);
        assert_eq!(conflict.kind(), ma_api::ErrorKind::MemoryPathConflict);
        assert_eq!(conflict.message(), "memory path conflict");

        let precondition = store_error(StoreError::MemoryPreconditionFailed);
        assert_eq!(precondition.status_code(), 409);
        assert_eq!(
            precondition.kind(),
            ma_api::ErrorKind::MemoryPreconditionFailed
        );
        assert_eq!(precondition.message(), "memory precondition failed");

        let generic = store_error(StoreError::Conflict("other".to_owned()));
        assert_eq!(generic.status_code(), 409);
        assert_eq!(generic.kind(), ma_api::ErrorKind::Conflict);
    }
}
