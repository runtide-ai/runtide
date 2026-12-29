// SPDX-License-Identifier: Apache-2.0

//! Content block and media source validation for sendable session events.

use serde_json::{Map, Value};

use crate::error::ApiError;
use crate::media::{
    Base64LengthError, MAX_MEDIA_BLOCKS_PER_CONTENT, MAX_MEDIA_DOCUMENT_BYTES,
    MAX_MEDIA_FILE_ID_LENGTH, MAX_MEDIA_TOTAL_BYTES_PER_CONTENT, MediaUrlError, decoded_base64_len,
    max_media_bytes, media_type_essence, supported_document_media_type, supported_image_media_type,
    validate_media_url,
};

use super::{invalid, reject_unknown_keys, require_non_empty, require_object, require_string};

/// Event family that determines which content block kinds are accepted.
#[derive(Debug, Clone, Copy)]
pub(super) enum ContentKind {
    User,
    ToolResult,
    System,
    TextOnly,
}

pub(super) fn require_content_blocks(
    object: &Map<String, Value>,
    field: &str,
    path: &str,
    kind: ContentKind,
) -> Result<Vec<Value>, ApiError> {
    let content = object
        .get(field)
        .ok_or_else(|| invalid(format!("{path}.{field} is required")))?;
    validate_content_blocks_value(content, &format!("{path}.{field}"), kind)
}

pub(super) fn validate_content_blocks_value(
    value: &Value,
    path: &str,
    kind: ContentKind,
) -> Result<Vec<Value>, ApiError> {
    let array = value
        .as_array()
        .ok_or_else(|| invalid(format!("{path} must be an array")))?;
    let mut media_blocks = 0usize;
    let mut media_bytes = 0usize;
    for (index, block) in array.iter().enumerate() {
        let Some(bytes) = validate_content_block(block, &format!("{path}[{index}]"), kind)? else {
            continue;
        };
        media_blocks += 1;
        media_bytes = media_bytes.saturating_add(bytes);
        if media_blocks > MAX_MEDIA_BLOCKS_PER_CONTENT {
            return Err(invalid(format!(
                "{path} must contain at most {MAX_MEDIA_BLOCKS_PER_CONTENT} media blocks"
            )));
        }
        if media_bytes > MAX_MEDIA_TOTAL_BYTES_PER_CONTENT {
            return Err(invalid(format!(
                "{path} exceeds the maximum total media size"
            )));
        }
    }
    Ok(array.clone())
}

fn validate_text_block(object: &Map<String, Value>, path: &str) -> Result<(), ApiError> {
    reject_unknown_keys(object, &["type", "text"], path)?;
    let text = require_string(object, "text", path)?;
    if text.is_empty() {
        return Err(invalid(format!("{path}.text must not be empty")));
    }
    Ok(())
}

fn validate_document_metadata(object: &Map<String, Value>, path: &str) -> Result<(), ApiError> {
    for field in ["title", "context"] {
        if let Some(value) = object.get(field)
            && !value.is_string()
            && !value.is_null()
        {
            return Err(invalid(format!("{path}.{field} must be a string or null")));
        }
    }
    Ok(())
}

fn validate_citations(
    object: &Map<String, Value>,
    path: &str,
    required: bool,
) -> Result<(), ApiError> {
    let field_path = format!("{path}.citations");
    let citations = match object.get("citations") {
        Some(value) => value,
        None if required => return Err(invalid(format!("{field_path} is required"))),
        None => return Ok(()),
    };
    if !required && citations.is_null() {
        return Ok(());
    }
    let citations = require_object(citations, &field_path)?;
    reject_unknown_keys(citations, &["enabled"], &field_path)?;
    if !citations.get("enabled").is_some_and(Value::is_boolean) {
        return Err(invalid(format!("{field_path}.enabled must be a boolean")));
    }
    Ok(())
}

fn validate_search_result(object: &Map<String, Value>, path: &str) -> Result<(), ApiError> {
    reject_unknown_keys(
        object,
        &["type", "citations", "content", "source", "title"],
        path,
    )?;
    validate_citations(object, path, true)?;
    require_non_empty(object, "source", path)?;
    require_non_empty(object, "title", path)?;
    let content = object
        .get("content")
        .ok_or_else(|| invalid(format!("{path}.content is required")))?;
    validate_content_blocks_value(content, &format!("{path}.content"), ContentKind::TextOnly)?;
    Ok(())
}

fn validate_content_block(
    block: &Value,
    path: &str,
    kind: ContentKind,
) -> Result<Option<usize>, ApiError> {
    let object = require_object(block, path)?;
    let block_type = require_non_empty(object, "type", path)?;
    match (kind, block_type.as_str()) {
        (ContentKind::User, "text")
        | (ContentKind::ToolResult, "text")
        | (ContentKind::System, "text")
        | (ContentKind::TextOnly, "text") => {
            validate_text_block(object, path)?;
            Ok(None)
        }
        (ContentKind::User, "image") | (ContentKind::ToolResult, "image") => {
            reject_unknown_keys(object, &["type", "source"], path)?;
            let source = object
                .get("source")
                .ok_or_else(|| invalid(format!("{path}.source is required")))?;
            let bytes = validate_source(source, &format!("{path}.source"), false, true)?;
            Ok(Some(bytes))
        }
        (ContentKind::User, "document") | (ContentKind::ToolResult, "document") => {
            reject_unknown_keys(
                object,
                &["type", "source", "title", "context", "citations"],
                path,
            )?;
            let source = object
                .get("source")
                .ok_or_else(|| invalid(format!("{path}.source is required")))?;
            let bytes = validate_source(source, &format!("{path}.source"), true, false)?;
            validate_document_metadata(object, path)?;
            validate_citations(object, path, false)?;
            Ok(Some(bytes))
        }
        (ContentKind::User, "redacted") => {
            reject_unknown_keys(object, &["type"], path)?;
            Ok(None)
        }
        (ContentKind::ToolResult, "search_result") => {
            validate_search_result(object, path)?;
            Ok(None)
        }
        (_, other) => Err(invalid(format!("{path}.type {other:?} is not supported"))),
    }
}

fn validate_base64_source(
    object: &Map<String, Value>,
    path: &str,
    is_image: bool,
) -> Result<usize, ApiError> {
    reject_unknown_keys(object, &["type", "data", "media_type"], path)?;
    let data = require_string(object, "data", path)?;
    let media_type = require_non_empty(object, "media_type", path)?;
    if media_type.len() > 255 {
        return Err(invalid(format!("{path}.media_type is too long")));
    }
    if data.is_empty() {
        return Err(invalid(format!("{path}.data must not be empty")));
    }
    let decoded = decoded_base64_len(&data).map_err(|error| match error {
        Base64LengthError::Empty => invalid(format!("{path}.data must not be empty")),
        Base64LengthError::Invalid => invalid(format!("{path}.data must be valid base64")),
    })?;
    if is_image {
        if supported_image_media_type(&media_type).is_none() {
            return Err(invalid(format!(
                "{path}.media_type must be a supported image MIME type"
            )));
        }
    } else if supported_document_media_type(&media_type).is_none() {
        return Err(invalid(format!(
            "{path}.media_type must be application/pdf or text/plain"
        )));
    }
    if decoded > max_media_bytes(is_image) {
        return Err(invalid(format!(
            "{path}.data exceeds the maximum media size"
        )));
    }
    Ok(decoded)
}

fn validate_text_source(object: &Map<String, Value>, path: &str) -> Result<usize, ApiError> {
    reject_unknown_keys(object, &["type", "data", "media_type"], path)?;
    let data = require_string(object, "data", path)?;
    if data.is_empty() {
        return Err(invalid(format!("{path}.data must not be empty")));
    }
    let media_type = require_non_empty(object, "media_type", path)?;
    if media_type_essence(&media_type) != "text/plain" {
        return Err(invalid(format!(
            "{path}.media_type must be text/plain for text sources"
        )));
    }
    if data.len() > MAX_MEDIA_DOCUMENT_BYTES {
        return Err(invalid(format!(
            "{path}.data exceeds the maximum media size"
        )));
    }
    Ok(data.len())
}

fn validate_url_source(object: &Map<String, Value>, path: &str) -> Result<usize, ApiError> {
    reject_unknown_keys(object, &["type", "url"], path)?;
    let url = require_non_empty(object, "url", path)?;
    validate_media_url(&url).map_err(|error| match error {
        MediaUrlError::TooLong => invalid(format!("{path}.url is too long")),
        MediaUrlError::Invalid => invalid(format!("{path}.url must be a valid http or https URL")),
        MediaUrlError::UnsupportedScheme => invalid(format!("{path}.url must use http or https")),
        MediaUrlError::EmbeddedCredentials => {
            invalid(format!("{path}.url must not contain embedded credentials"))
        }
    })?;
    Ok(0)
}

fn validate_file_source(object: &Map<String, Value>, path: &str) -> Result<usize, ApiError> {
    reject_unknown_keys(object, &["type", "file_id"], path)?;
    let file_id = require_non_empty(object, "file_id", path)?;
    if file_id.len() > MAX_MEDIA_FILE_ID_LENGTH {
        return Err(invalid(format!(
            "{path}.file_id must be at most {MAX_MEDIA_FILE_ID_LENGTH} characters"
        )));
    }
    Ok(0)
}

fn validate_source(
    value: &Value,
    path: &str,
    allow_text: bool,
    is_image: bool,
) -> Result<usize, ApiError> {
    let object = require_object(value, path)?;
    let kind = require_non_empty(object, "type", path)?;
    match kind.as_str() {
        "base64" => validate_base64_source(object, path, is_image),
        "url" => validate_url_source(object, path),
        "file" => validate_file_source(object, path),
        "text" if allow_text => validate_text_source(object, path),
        other => Err(invalid(format!("{path}.type {other:?} is not supported"))),
    }
}
