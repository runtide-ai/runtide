// SPDX-License-Identifier: Apache-2.0

//! File upload, listing, metadata, content, and deletion endpoints.

use axum::Json;
use axum::body::Body;
use axum::extract::multipart::{Multipart, MultipartRejection};
use axum::extract::{Path, State};
use axum::http::header::{CONTENT_DISPOSITION, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderValue, Response};
use bytes::Bytes;
use ma_api::ApiError;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::media::normalize_file_upload_metadata;
use ma_domain::sha256_hex;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::authz::{PrivacyRead, PrivacyWrite, ScopedRead};
use crate::error::{ApiFailure, ApiResult};
use crate::extract::ApiQuery;
use crate::render;
use crate::state::AppState;

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FileListParams {
    before_id: Option<String>,
    after_id: Option<String>,
    limit: Option<u32>,
    scope_id: Option<String>,
    #[serde(default, rename = "beta")]
    _beta: Option<String>,
}

/// Payloads larger than this are hashed on a blocking thread so the async
/// runtime keeps serving requests while SHA-256 runs.
const BLOCKING_HASH_THRESHOLD: usize = 256 * 1024;

/// Media types that are safe to serve inline from the application origin.
///
/// Anything not on this allowlist (including HTML and SVG, which can execute
/// script when navigated to) is downgraded to `application/octet-stream`.
const SAFE_INLINE_CONTENT_TYPES: &[&str] = &[
    "application/json",
    "application/octet-stream",
    "application/pdf",
    "application/zip",
    "image/avif",
    "image/bmp",
    "image/gif",
    "image/jpeg",
    "image/png",
    "image/webp",
    "text/plain",
];

/// Resolves the response `Content-Type` for a stored file, falling back to
/// `application/octet-stream` for types that are invalid or unsafe inline.
fn safe_inline_content_type(mime_type: &str) -> &'static str {
    let media_type = mime_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    SAFE_INLINE_CONTENT_TYPES
        .iter()
        .copied()
        .find(|safe| *safe == media_type)
        .unwrap_or("application/octet-stream")
}

/// Sanitizes a client-supplied filename for a quoted `Content-Disposition`
/// parameter, stripping path components and replacing header-unsafe characters.
fn sanitize_content_filename(filename: &str) -> String {
    let basename = filename.rsplit(['/', '\\']).next().unwrap_or_default();
    let sanitized: String = basename
        .chars()
        .take(255)
        .map(|character| {
            if character.is_ascii_alphanumeric()
                || matches!(character, '.' | '-' | '_' | ' ' | '(' | ')')
            {
                character
            } else {
                '_'
            }
        })
        .collect();
    let trimmed = sanitized.trim_matches(|character| character == ' ' || character == '.');
    if trimmed.is_empty() {
        "download".to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn content_disposition(filename: &str) -> HeaderValue {
    let value = format!(
        "attachment; filename=\"{}\"",
        sanitize_content_filename(filename)
    );
    HeaderValue::from_str(&value).unwrap_or_else(|_| HeaderValue::from_static("attachment"))
}

pub(crate) fn apply_content_headers(headers: &mut HeaderMap, mime_type: &str, filename: &str) {
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static(safe_inline_content_type(mime_type)),
    );
    headers.insert(CONTENT_DISPOSITION, content_disposition(filename));
    headers.insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
}

/// Hex SHA-256 of an upload payload.
async fn content_sha256(bytes: Bytes) -> ApiResult<String> {
    if bytes.len() <= BLOCKING_HASH_THRESHOLD {
        return Ok(sha256_hex(&bytes));
    }
    tokio::task::spawn_blocking(move || sha256_hex(bytes))
        .await
        .map_err(|_| ApiFailure(ApiError::Api("failed to hash upload".to_owned())))
}

/// `POST /v1/files`
pub(crate) async fn upload(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    multipart: Result<Multipart, MultipartRejection>,
) -> ApiResult<Json<Value>> {
    let mut multipart = multipart
        .map_err(|rejection| ApiFailure(ApiError::InvalidRequest(rejection.body_text())))?;
    let mut uploaded: Option<(String, String, Bytes)> = None;
    while let Some(field) = multipart.next_field().await.map_err(|_| {
        ApiFailure(ApiError::InvalidRequest(
            "invalid multipart body".to_owned(),
        ))
    })? {
        if field.name() == Some("file") {
            let filename = field.file_name().unwrap_or("upload").to_owned();
            let mime_type = field
                .content_type()
                .unwrap_or("application/octet-stream")
                .to_owned();
            let bytes = field.bytes().await.map_err(|_| {
                ApiFailure(ApiError::InvalidRequest(
                    "invalid multipart body".to_owned(),
                ))
            })?;
            uploaded = Some((filename, mime_type, bytes));
        }
    }
    let (filename, mime_type, bytes) = uploaded.ok_or_else(|| {
        ApiFailure(ApiError::InvalidRequest(
            "multipart field `file` is required".to_owned(),
        ))
    })?;
    let (filename, mime_type) = normalize_file_upload_metadata(&filename, &mime_type)
        .map_err(|error| ApiFailure(ApiError::InvalidRequest(error.to_string())))?;
    let sha256 = content_sha256(bytes.clone()).await?;
    let file_id = new_id(IdPrefix::File);
    let blob_key = format!("{}/{}/{}", caller.workspace_id(), sha256, file_id);
    let size_bytes = i64::try_from(bytes.len()).unwrap_or(i64::MAX);
    state.blob.put(&blob_key, bytes).await?;
    let row = match state
        .store
        .create_file(
            &file_id,
            caller.workspace_id(),
            &filename,
            &mime_type,
            size_bytes,
            &sha256,
            &blob_key,
            caller.attribution(),
        )
        .await
    {
        Ok(row) => row,
        Err(error) => {
            if let Err(delete_error) = state.blob.delete(&blob_key).await {
                tracing::warn!(%delete_error, "failed to clean up file blob after create error");
            }
            return Err(error.into());
        }
    };
    Ok(Json(render::file(&row)))
}

/// `GET /v1/files`
pub(crate) async fn list(
    State(state): State<AppState>,
    PrivacyRead(caller): PrivacyRead,
    ApiQuery(params): ApiQuery<FileListParams>,
) -> ApiResult<Json<Value>> {
    if params.after_id.is_some() && params.before_id.is_some() {
        return Err(ApiFailure(ApiError::InvalidRequest(
            "cannot combine `after_id` and `before_id`".to_owned(),
        )));
    }
    let reverse = params.before_id.is_some();
    let limit = match params.limit {
        None => 20,
        Some(0) => {
            return Err(ApiFailure(ApiError::InvalidRequest(
                "limit must be at least 1".to_owned(),
            )));
        }
        Some(limit) if limit > 1000 => {
            return Err(ApiFailure(ApiError::InvalidRequest(
                "limit must be at most 1000".to_owned(),
            )));
        }
        Some(limit) => i64::from(limit),
    };
    let audit_details = json!({
        "operation": "list",
        "scope_id": params.scope_id,
        "after_id": params.after_id,
        "before_id": params.before_id,
        "limit": limit,
    });
    let access = caller.access();
    let mut rows = state
        .store
        .authorized_list_files(
            &access,
            params.scope_id.as_deref(),
            params.after_id.as_deref(),
            params.before_id.as_deref(),
            limit + 1,
            Some(&audit_details),
        )
        .await?;
    let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
    let has_more = rows.len() > limit_usize;
    if has_more {
        rows.truncate(limit_usize);
    }
    if reverse {
        rows.reverse();
    }
    let first_id = rows.first().map(|row| row.id.clone());
    let last_id = rows.last().map(|row| row.id.clone());
    let data: Vec<Value> = rows.iter().map(render::file).collect();
    Ok(Json(json!({
        "data": data,
        "has_more": has_more,
        "first_id": first_id,
        "last_id": last_id,
    })))
}

/// `GET /v1/files/{file_id}`
pub(crate) async fn get(
    State(state): State<AppState>,
    ScopedRead(caller): ScopedRead,
    Path(file_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let row = match caller.privacy() {
        Some(privacy) => {
            let access = privacy.resource_access();
            state.store.authorized_get_file(&access, &file_id).await?
        }
        None => {
            state
                .store
                .get_file(caller.workspace_id(), &file_id)
                .await?
        }
    };
    Ok(Json(render::file(&row)))
}

/// `GET /v1/files/{file_id}/content`
pub(crate) async fn content(
    State(state): State<AppState>,
    ScopedRead(caller): ScopedRead,
    Path(file_id): Path<String>,
) -> ApiResult<Response<Body>> {
    let row = match caller.privacy() {
        Some(privacy) => {
            let access = privacy.resource_access();
            state.store.authorized_get_file(&access, &file_id).await?
        }
        None => {
            state
                .store
                .get_file(caller.workspace_id(), &file_id)
                .await?
        }
    };
    let bytes = state.blob.get(&row.blob_key).await?;
    super::verify_blob(&bytes, row.size_bytes, &row.sha256)?;
    let mut response = Response::new(Body::from(bytes));
    apply_content_headers(response.headers_mut(), &row.mime_type, &row.filename);
    Ok(response)
}

/// `DELETE /v1/files/{file_id}`
pub(crate) async fn delete(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path(file_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let access = caller.access();
    let row = state
        .store
        .authorized_delete_file(&access, &file_id)
        .await?;
    if let Err(error) = state.blob.delete(&row.blob_key).await {
        tracing::warn!(%error, blob_key = %row.blob_key, "failed to delete file blob after record removal");
    }
    Ok(Json(json!({ "type": "file_deleted", "id": row.id })))
}
