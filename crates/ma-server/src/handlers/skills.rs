// SPDX-License-Identifier: Apache-2.0

//! Skill and skill-version endpoints, including zip bundle handling.

use std::io::{Cursor, Write};

use axum::Json;
use axum::body::Body;
use axum::extract::multipart::{Multipart, MultipartRejection};
use axum::extract::{Extension, Path, State};
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderValue, Response};
use bytes::Bytes;
use ma_api::ApiError;
use ma_api::ids::{IdPrefix, new_id};
use ma_domain::AuthContext;
use ma_store::attribution::ResourceAttribution;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use zip::CompressionMethod;
use zip::write::SimpleFileOptions;

use crate::error::{ApiFailure, ApiResult};
use crate::extract::ApiQuery;
use crate::handlers::{
    actor, list_body_with_more, page_limit, require_read, require_write, split_page,
};
use crate::middleware::decode_cursor;
use crate::render;
use crate::state::AppState;

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SkillListParams {
    limit: Option<u32>,
    page: Option<String>,
    source: Option<String>,
    #[serde(default, rename = "beta")]
    _beta: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SkillSource {
    Custom,
    Anthropic,
}

fn parse_skill_source(source: Option<&str>) -> Result<Option<SkillSource>, ApiFailure> {
    match source {
        None => Ok(None),
        Some("custom") => Ok(Some(SkillSource::Custom)),
        Some("anthropic") => Ok(Some(SkillSource::Anthropic)),
        Some(_) => Err(ApiFailure(ApiError::InvalidRequest(
            "source filter must be `custom` or `anthropic`".to_owned(),
        ))),
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SkillVersionListParams {
    limit: Option<u32>,
    page: Option<String>,
    #[serde(default, rename = "beta")]
    _beta: Option<String>,
}

struct SkillUpload {
    display_title: Option<String>,
    files: Vec<(String, Bytes)>,
}

async fn parse_upload(multipart: Result<Multipart, MultipartRejection>) -> ApiResult<SkillUpload> {
    let mut multipart = multipart
        .map_err(|rejection| ApiFailure(ApiError::InvalidRequest(rejection.body_text())))?;
    let mut files = Vec::new();
    let mut display_title = None;
    while let Some(field) = multipart.next_field().await.map_err(|_| {
        ApiFailure(ApiError::InvalidRequest(
            "invalid multipart body".to_owned(),
        ))
    })? {
        match field.name() {
            Some("files" | "files[]") => {
                let filename = field.file_name().map(str::to_owned).ok_or_else(|| {
                    ApiFailure(ApiError::InvalidRequest(
                        "each files part requires a filename".to_owned(),
                    ))
                })?;
                let bytes = field.bytes().await.map_err(|_| {
                    ApiFailure(ApiError::InvalidRequest(
                        "invalid multipart body".to_owned(),
                    ))
                })?;
                files.push((filename, bytes));
            }
            Some("display_title" | "display_name") => {
                let text = field.text().await.map_err(|_| {
                    ApiFailure(ApiError::InvalidRequest(
                        "invalid multipart body".to_owned(),
                    ))
                })?;
                if !text.trim().is_empty() {
                    display_title = Some(text);
                }
            }
            _ => {
                return Err(ApiFailure(ApiError::InvalidRequest(
                    "unexpected multipart field".to_owned(),
                )));
            }
        }
    }
    if files.is_empty() {
        return Err(ApiFailure(ApiError::InvalidRequest(
            "multipart field `files` is required".to_owned(),
        )));
    }
    Ok(SkillUpload {
        display_title,
        files,
    })
}

fn validate_bundle(files: &[(String, Bytes)]) -> ApiResult<String> {
    let mut directory: Option<String> = None;
    let mut has_skill_md = false;
    for (path, _) in files {
        if path.is_empty()
            || path.starts_with('/')
            || path.contains("..")
            || path.contains('\\')
            || path.chars().any(char::is_control)
        {
            return Err(ApiFailure(ApiError::InvalidRequest(format!(
                "invalid skill file path {path:?}"
            ))));
        }
        let (top, rest) = path.split_once('/').ok_or_else(|| {
            ApiFailure(ApiError::InvalidRequest(
                "all skill files must be under one top-level directory".to_owned(),
            ))
        })?;
        if top.is_empty() || rest.is_empty() {
            return Err(ApiFailure(ApiError::InvalidRequest(
                "skill file paths must have a directory and file name".to_owned(),
            )));
        }
        match &directory {
            None => directory = Some(top.to_owned()),
            Some(existing) if existing != top => {
                return Err(ApiFailure(ApiError::InvalidRequest(
                    "all skill files must share one top-level directory".to_owned(),
                )));
            }
            Some(_) => {}
        }
        if rest == "SKILL.md" {
            has_skill_md = true;
        }
    }
    if !has_skill_md {
        return Err(ApiFailure(ApiError::InvalidRequest(
            "skill bundle must include SKILL.md at the top-level directory root".to_owned(),
        )));
    }
    Ok(directory.unwrap_or_default())
}

fn build_zip(files: &[(String, Bytes)]) -> ApiResult<Vec<u8>> {
    let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
    let options = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
    for (name, bytes) in files {
        writer
            .start_file(name.as_str(), options)
            .map_err(|_| ApiFailure(ApiError::Api("failed to build skill bundle".to_owned())))?;
        writer
            .write_all(bytes)
            .map_err(|_| ApiFailure(ApiError::Api("failed to build skill bundle".to_owned())))?;
    }
    let cursor = writer
        .finish()
        .map_err(|_| ApiFailure(ApiError::Api("failed to build skill bundle".to_owned())))?;
    Ok(cursor.into_inner())
}

struct BundleBlob {
    directory: String,
    blob_key: String,
    size_bytes: i64,
    sha256: String,
}

/// Uploads whose input bytes exceed this total are compressed and hashed on a
/// blocking thread so the async runtime keeps serving requests.
const BLOCKING_BUNDLE_THRESHOLD: usize = 256 * 1024;

fn build_and_digest(files: &[(String, Bytes)]) -> ApiResult<(Bytes, String)> {
    let zip = build_zip(files)?;
    let sha256 = hex::encode(Sha256::digest(&zip));
    Ok((Bytes::from(zip), sha256))
}

async fn build_bundle(files: &[(String, Bytes)]) -> ApiResult<(Bytes, String)> {
    let input_bytes = files.iter().map(|(_, bytes)| bytes.len()).sum::<usize>();
    if input_bytes <= BLOCKING_BUNDLE_THRESHOLD {
        return build_and_digest(files);
    }
    let parts = files.to_vec();
    match tokio::task::spawn_blocking(move || build_and_digest(&parts)).await {
        Ok(bundle) => bundle,
        Err(_) => Err(ApiFailure(ApiError::Api(
            "failed to build skill bundle".to_owned(),
        ))),
    }
}

async fn store_bundle(
    state: &AppState,
    context: &AuthContext,
    upload: &SkillUpload,
    record_id: &str,
) -> ApiResult<BundleBlob> {
    let directory = validate_bundle(&upload.files)?;
    let (zip, sha256) = build_bundle(&upload.files).await?;
    let blob_key = format!("{}/{}/{}", context.workspace_id.as_str(), sha256, record_id);
    let size_bytes = i64::try_from(zip.len()).unwrap_or(i64::MAX);
    state.blob.put(&blob_key, zip).await?;
    Ok(BundleBlob {
        directory,
        blob_key,
        size_bytes,
        sha256,
    })
}

/// `POST /v1/skills`
pub(crate) async fn create(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    multipart: Result<Multipart, MultipartRejection>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let upload = parse_upload(multipart).await?;
    let skill_id = new_id(IdPrefix::Skill);
    let version_id = new_id(IdPrefix::SkillVersion);
    let bundle = store_bundle(&state, &context, &upload, &version_id).await?;
    let created = state
        .store
        .create_skill(
            &skill_id,
            &version_id,
            context.workspace_id.as_str(),
            upload.display_title.as_deref(),
            &bundle.directory,
            "",
            &bundle.directory,
            &bundle.blob_key,
            bundle.size_bytes,
            &bundle.sha256,
            ResourceAttribution::from_context(&context),
        )
        .await;
    let (skill, _version) = match created {
        Ok(result) => result,
        Err(error) => {
            if let Err(delete_error) = state.blob.delete(&bundle.blob_key).await {
                tracing::warn!(%delete_error, "failed to clean up skill bundle after create error");
            }
            return Err(error.into());
        }
    };
    Ok(Json(render::skill(&skill)))
}

/// `GET /v1/skills`
///
/// Runtide stores only custom skills, so the pinned `anthropic` source filter is accepted but
/// always returns an empty collection without querying storage.
pub(crate) async fn list(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiQuery(params): ApiQuery<SkillListParams>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let source = parse_skill_source(params.source.as_deref())?;
    let after = decode_cursor(params.page.as_deref())?;
    let limit = page_limit(params.limit);
    if source == Some(SkillSource::Anthropic) {
        return Ok(Json(list_body_with_more(Vec::new(), None)));
    }
    let rows = state
        .store
        .list_skills(context.workspace_id.as_str(), after.as_deref(), limit + 1)
        .await?;
    let (rows, next_page) = split_page(rows, limit, |row| row.id.as_str());
    let data = rows.iter().map(render::skill).collect();
    Ok(Json(list_body_with_more(data, next_page)))
}

/// `GET /v1/skills/{skill_id}`
pub(crate) async fn get(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(skill_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let row = state
        .store
        .get_skill(context.workspace_id.as_str(), &skill_id)
        .await?;
    Ok(Json(render::skill(&row)))
}

/// `DELETE /v1/skills/{skill_id}`
pub(crate) async fn delete(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(skill_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let keys = state
        .store
        .delete_skill(context.workspace_id.as_str(), &skill_id, &actor(&context))
        .await?;
    for key in keys {
        if let Err(error) = state.blob.delete(&key).await {
            tracing::warn!(%error, blob_key = %key, "failed to delete skill blob after record removal");
        }
    }
    Ok(Json(json!({ "type": "skill_deleted", "id": skill_id })))
}

/// `POST /v1/skills/{skill_id}/versions`
pub(crate) async fn create_version(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(skill_id): Path<String>,
    multipart: Result<Multipart, MultipartRejection>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let upload = parse_upload(multipart).await?;
    let version_id = new_id(IdPrefix::SkillVersion);
    let bundle = store_bundle(&state, &context, &upload, &version_id).await?;
    let created = state
        .store
        .create_skill_version(
            &version_id,
            context.workspace_id.as_str(),
            &skill_id,
            &bundle.directory,
            "",
            &bundle.directory,
            &bundle.blob_key,
            bundle.size_bytes,
            &bundle.sha256,
            &actor(&context),
        )
        .await;
    let version = match created {
        Ok(version) => version,
        Err(error) => {
            if let Err(delete_error) = state.blob.delete(&bundle.blob_key).await {
                tracing::warn!(%delete_error, "failed to clean up skill bundle after version error");
            }
            return Err(error.into());
        }
    };
    Ok(Json(render::skill_version(&version)))
}

/// `GET /v1/skills/{skill_id}/versions`
pub(crate) async fn list_versions(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(skill_id): Path<String>,
    ApiQuery(params): ApiQuery<SkillVersionListParams>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let after = decode_cursor(params.page.as_deref())?;
    let limit = page_limit(params.limit);
    let rows = state
        .store
        .list_skill_versions(
            context.workspace_id.as_str(),
            &skill_id,
            after.as_deref(),
            limit + 1,
        )
        .await?;
    let (rows, next_page) = split_page(rows, limit, |row| row.id.as_str());
    let data = rows.iter().map(render::skill_version).collect();
    Ok(Json(list_body_with_more(data, next_page)))
}

/// `GET /v1/skills/{skill_id}/versions/{version}`
pub(crate) async fn get_version(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((skill_id, version)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let row = state
        .store
        .get_skill_version(context.workspace_id.as_str(), &skill_id, &version)
        .await?;
    Ok(Json(render::skill_version(&row)))
}

/// `DELETE /v1/skills/{skill_id}/versions/{version}`
pub(crate) async fn delete_version(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((skill_id, version)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let (version_id, blob_key) = state
        .store
        .delete_skill_version(
            context.workspace_id.as_str(),
            &skill_id,
            &version,
            &actor(&context),
        )
        .await?;
    if let Err(error) = state.blob.delete(&blob_key).await {
        tracing::warn!(%error, blob_key = %blob_key, "failed to delete skill version blob after record removal");
    }
    Ok(Json(json!({
        "type": "skill_version_deleted",
        "id": version_id,
    })))
}

/// `GET /v1/skills/{skill_id}/versions/{version}/content`
pub(crate) async fn content(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((skill_id, version)): Path<(String, String)>,
) -> ApiResult<Response<Body>> {
    require_read(&context)?;
    let row = state
        .store
        .get_skill_version(context.workspace_id.as_str(), &skill_id, &version)
        .await?;
    let bytes = state.blob.get(&row.bundle_key).await?;
    super::verify_blob(&bytes, row.size_bytes, &row.content_sha256)?;
    let mut response = Response::new(Body::from(bytes));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/zip"));
    Ok(response)
}
