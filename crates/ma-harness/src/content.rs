// SPDX-License-Identifier: Apache-2.0

//! Canonical content block projection into provider-neutral model content parts.
//!
//! Projection preserves original block order, converts known image/document blocks into real
//! media parts, and replaces unknown or malformed blocks and unavailable file references with
//! deterministic explicit text placeholders.

use std::collections::{BTreeSet, HashMap};

use serde_json::Value;

use crate::StoredEvent;
use crate::media::{
    MAX_MEDIA_DOCUMENT_BYTES, MAX_MEDIA_FILE_ID_LENGTH, MAX_MEDIA_IMAGE_BYTES, ResolvedMediaFile,
    decoded_base64_len, max_media_bytes, validate_media_url,
};
use crate::model::{
    DocumentPart, ImagePart, MediaSource, TextPart, ToolResultValue, UserContentPart,
};

/// Text prepended when a user message or rich tool result contains media without any text.
pub const MEDIA_ONLY_IMAGE_PLACEHOLDER: &str = "(see attached image)";
/// Text prepended when content contains only documents.
pub const MEDIA_ONLY_DOCUMENT_PLACEHOLDER: &str = "(see attached document)";
/// Text prepended when content mixes images and documents without text.
pub const MEDIA_ONLY_CONTENT_PLACEHOLDER: &str = "(see attached content)";
/// Deterministic placeholder for redacted user content markers.
pub const REDACTED_PLACEHOLDER: &str = "[redacted content]";

/// Deterministic text rendered for an omitted image in text-only projections.
#[must_use]
pub fn image_omitted_placeholder(media_type: Option<&str>) -> String {
    match media_type.filter(|value| !value.is_empty()) {
        Some(media_type) => format!("[image omitted: {media_type}]"),
        None => "[image omitted]".to_owned(),
    }
}

/// Deterministic text rendered for an omitted document in text-only projections.
#[must_use]
pub fn document_omitted_placeholder(media_type: Option<&str>) -> String {
    match media_type.filter(|value| !value.is_empty()) {
        Some(media_type) => format!("[document omitted: {media_type}]"),
        None => "[document omitted]".to_owned(),
    }
}

/// Deterministic placeholder for a file-backed image that could not be resolved.
#[must_use]
pub fn image_file_unavailable_placeholder(file_id: &str) -> String {
    format!("[image: file {file_id} unavailable]")
}

/// Deterministic placeholder for a file-backed document that could not be resolved.
#[must_use]
pub fn document_file_unavailable_placeholder(file_id: &str) -> String {
    format!("[document: file {file_id} unavailable]")
}

/// Deterministic text rendered for a projected user content part.
#[must_use]
pub fn render_part_text(part: &UserContentPart) -> String {
    match part {
        UserContentPart::Text(text) => text.text.clone(),
        UserContentPart::Image(image) => render_image_source_text(&image.source),
        UserContentPart::Document(document) => render_document_source_text(&document.source),
    }
}

fn render_image_source_text(source: &MediaSource) -> String {
    match source {
        MediaSource::Base64 { media_type, .. } | MediaSource::Text { media_type, .. } => {
            image_omitted_placeholder(Some(media_type))
        }
        MediaSource::Url { .. } => image_omitted_placeholder(Some("url")),
        MediaSource::File { file_id } => image_file_unavailable_placeholder(file_id),
    }
}

fn render_document_source_text(source: &MediaSource) -> String {
    match source {
        MediaSource::Base64 { media_type, .. } | MediaSource::Text { media_type, .. } => {
            document_omitted_placeholder(Some(media_type))
        }
        MediaSource::Url { .. } => document_omitted_placeholder(Some("url")),
        MediaSource::File { file_id } => document_file_unavailable_placeholder(file_id),
    }
}

/// Joins projected parts into deterministic text, preserving pre-media text-only bytes.
#[must_use]
pub fn content_parts_text(parts: &[UserContentPart]) -> String {
    parts
        .iter()
        .map(render_part_text)
        .collect::<Vec<_>>()
        .join("\n")
}

/// Extracts deterministic text from canonical content blocks.
#[must_use]
pub fn content_text(content: Option<&Value>) -> String {
    content_parts_text(&project_content_parts(content))
}

/// Extracts one deterministic text entry per canonical `user.message` content block.
#[must_use]
pub fn user_message_texts(data: &Value) -> Vec<String> {
    project_content_parts(data.get("content"))
        .iter()
        .map(render_part_text)
        .collect()
}

fn unsupported_block_placeholder(block: &Value) -> String {
    match block.get("type").and_then(Value::as_str) {
        Some(kind) if !kind.is_empty() => format!("[unsupported content block: {kind}]"),
        _ => "[unsupported content block]".to_owned(),
    }
}

fn invalid_media_placeholder(kind: &str, reason: &str) -> UserContentPart {
    UserContentPart::Text(TextPart::new(format!("[{kind} unavailable: {reason}]")))
}

fn parse_source(value: &Value, is_image: bool) -> Result<MediaSource, &'static str> {
    let object = value.as_object().ok_or("invalid source")?;
    let kind = object
        .get("type")
        .and_then(Value::as_str)
        .ok_or("invalid source")?;
    match kind {
        "base64" => {
            let data = object
                .get("data")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .ok_or("invalid base64")?;
            let media_type = object
                .get("media_type")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .ok_or("missing media type")?;
            let decoded = decoded_base64_len(data).map_err(|_| "invalid base64")?;
            let limit = if is_image {
                MAX_MEDIA_IMAGE_BYTES
            } else {
                MAX_MEDIA_DOCUMENT_BYTES
            };
            if decoded > limit {
                return Err("exceeds size limit");
            }
            Ok(MediaSource::Base64 {
                data: data.to_owned(),
                media_type: media_type.to_owned(),
            })
        }
        "url" => {
            let url = object
                .get("url")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .ok_or("invalid url")?;
            validate_media_url(url).map_err(|_| "invalid url")?;
            Ok(MediaSource::Url {
                url: url.to_owned(),
            })
        }
        "file" => {
            let file_id = object
                .get("file_id")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty() && value.len() <= MAX_MEDIA_FILE_ID_LENGTH)
                .ok_or("invalid file id")?;
            Ok(MediaSource::File {
                file_id: file_id.to_owned(),
            })
        }
        "text" if !is_image => {
            let data = object
                .get("data")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .ok_or("invalid text source")?;
            let media_type = object
                .get("media_type")
                .and_then(Value::as_str)
                .ok_or("missing media type")?;
            if media_type != "text/plain" {
                return Err("unsupported media type");
            }
            if data.len() > MAX_MEDIA_DOCUMENT_BYTES {
                return Err("exceeds size limit");
            }
            Ok(MediaSource::Text {
                data: data.to_owned(),
                media_type: media_type.to_owned(),
            })
        }
        _ => Err("unsupported source"),
    }
}

fn parse_image_block(block: &Value) -> Result<ImagePart, &'static str> {
    let source = block.get("source").ok_or("missing source")?;
    Ok(ImagePart::new(parse_source(source, true)?))
}

fn optional_string(block: &Value, field: &str) -> Result<Option<String>, &'static str> {
    match block.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err("invalid metadata"),
    }
}

fn optional_citations(block: &Value) -> Result<Option<Value>, &'static str> {
    match block.get("citations") {
        None | Some(Value::Null) => Ok(None),
        Some(value) => {
            let enabled = value
                .as_object()
                .and_then(|object| object.get("enabled"))
                .and_then(Value::as_bool);
            if enabled.is_none() {
                return Err("invalid citations");
            }
            Ok(Some(value.clone()))
        }
    }
}

fn parse_document_block(block: &Value) -> Result<DocumentPart, &'static str> {
    let source = block.get("source").ok_or("missing source")?;
    let mut document = DocumentPart::new(parse_source(source, false)?);
    document.title = optional_string(block, "title")?;
    document.context = optional_string(block, "context")?;
    document.citations = optional_citations(block)?;
    Ok(document)
}

fn search_result_text(block: &Value) -> Option<String> {
    if block.get("type").and_then(Value::as_str) != Some("search_result") {
        return None;
    }
    let mut sections = Vec::new();
    for field in ["title", "source"] {
        if let Some(value) = block.get(field).and_then(Value::as_str)
            && !value.is_empty()
        {
            sections.push(value.to_owned());
        }
    }
    if let Some(Value::Array(inner)) = block.get("content") {
        for text in inner
            .iter()
            .filter_map(|entry| entry.get("text").and_then(Value::as_str))
            .filter(|text| !text.is_empty())
        {
            sections.push(text.to_owned());
        }
    }
    (!sections.is_empty()).then(|| sections.join("\n"))
}

fn project_block(block: &Value) -> Option<UserContentPart> {
    let block_type = block.get("type").and_then(Value::as_str);
    match block_type {
        Some("text") => {
            let Some(text) = block.get("text").and_then(Value::as_str) else {
                return Some(invalid_media_placeholder("text", "missing text"));
            };
            Some(UserContentPart::Text(TextPart::new(text)))
        }
        Some("image") => Some(match parse_image_block(block) {
            Ok(image) => UserContentPart::Image(image),
            Err(reason) => invalid_media_placeholder("image", reason),
        }),
        Some("document") => Some(match parse_document_block(block) {
            Ok(document) => UserContentPart::Document(document),
            Err(reason) => invalid_media_placeholder("document", reason),
        }),
        Some("redacted") => Some(UserContentPart::Text(TextPart::new(REDACTED_PLACEHOLDER))),
        Some("search_result") => {
            search_result_text(block).map(|text| UserContentPart::Text(TextPart::new(text)))
        }
        Some(_) => Some(UserContentPart::Text(TextPart::new(
            unsupported_block_placeholder(block),
        ))),
        None => match block.get("text").and_then(Value::as_str) {
            Some(text) => Some(UserContentPart::Text(TextPart::new(text))),
            None => Some(UserContentPart::Text(TextPart::new(
                unsupported_block_placeholder(block),
            ))),
        },
    }
}

/// Projects canonical content blocks into ordered model content parts without resolving files.
#[must_use]
pub fn project_content_parts(content: Option<&Value>) -> Vec<UserContentPart> {
    let Some(Value::Array(blocks)) = content else {
        return Vec::new();
    };
    blocks.iter().filter_map(project_block).collect::<Vec<_>>()
}

fn resolve_image(
    file_id: &str,
    resolved_files: &HashMap<String, ResolvedMediaFile>,
) -> UserContentPart {
    let Some(file) = resolved_files.get(file_id) else {
        return UserContentPart::Text(TextPart::new(image_file_unavailable_placeholder(file_id)));
    };
    if usize::try_from(file.size_bytes).unwrap_or(usize::MAX) > max_media_bytes(true) {
        return invalid_media_placeholder("image", "file exceeds size limit");
    }
    UserContentPart::Image(ImagePart::new(MediaSource::Base64 {
        data: file.data.clone(),
        media_type: file.media_type.clone(),
    }))
}

fn resolve_document(
    document: DocumentPart,
    resolved_files: &HashMap<String, ResolvedMediaFile>,
) -> UserContentPart {
    let MediaSource::File { file_id } = &document.source else {
        return UserContentPart::Document(document);
    };
    let Some(file) = resolved_files.get(file_id) else {
        return UserContentPart::Text(TextPart::new(document_file_unavailable_placeholder(
            file_id,
        )));
    };
    if usize::try_from(file.size_bytes).unwrap_or(usize::MAX) > max_media_bytes(false) {
        return invalid_media_placeholder("document", "file exceeds size limit");
    }
    UserContentPart::Document(DocumentPart {
        source: MediaSource::Base64 {
            data: file.data.clone(),
            media_type: file.media_type.clone(),
        },
        ..document
    })
}

fn resolve_file_part(
    part: UserContentPart,
    resolved_files: &HashMap<String, ResolvedMediaFile>,
) -> UserContentPart {
    match part {
        UserContentPart::Image(image) => match image.source {
            MediaSource::File { file_id } => resolve_image(&file_id, resolved_files),
            source => UserContentPart::Image(ImagePart { source, ..image }),
        },
        UserContentPart::Document(document) => resolve_document(document, resolved_files),
        other => other,
    }
}

fn ensure_media_text(mut parts: Vec<UserContentPart>) -> Vec<UserContentPart> {
    let has_image = parts
        .iter()
        .any(|part| matches!(part, UserContentPart::Image(_)));
    let has_document = parts
        .iter()
        .any(|part| matches!(part, UserContentPart::Document(_)));
    if has_image || has_document {
        parts.retain(
            |part| !matches!(part, UserContentPart::Text(text) if text.text.trim().is_empty()),
        );
    }
    let has_text = parts
        .iter()
        .any(|part| matches!(part, UserContentPart::Text(text) if !text.text.trim().is_empty()));
    if !has_text && (has_image || has_document) {
        let placeholder = match (has_image, has_document) {
            (true, false) => MEDIA_ONLY_IMAGE_PLACEHOLDER,
            (false, true) => MEDIA_ONLY_DOCUMENT_PLACEHOLDER,
            _ => MEDIA_ONLY_CONTENT_PLACEHOLDER,
        };
        parts.insert(0, UserContentPart::Text(TextPart::new(placeholder)));
    }
    parts
}

/// Projects and resolves canonical content blocks for a user message.
#[must_use]
pub fn project_user_content(
    content: Option<&Value>,
    resolved_files: &HashMap<String, ResolvedMediaFile>,
) -> Vec<UserContentPart> {
    let parts = project_content_parts(content)
        .into_iter()
        .map(|part| resolve_file_part(part, resolved_files))
        .collect();
    ensure_media_text(parts)
}

/// Projects and resolves canonical tool-result content blocks, keeping media order.
#[must_use]
pub fn project_tool_result_parts(
    content: Option<&Value>,
    resolved_files: &HashMap<String, ResolvedMediaFile>,
) -> Vec<UserContentPart> {
    project_content_parts(content)
        .into_iter()
        .map(|part| resolve_file_part(part, resolved_files))
        .collect()
}

/// Returns whether projected content contains any image or document part.
#[must_use]
pub fn has_media_parts(parts: &[UserContentPart]) -> bool {
    parts.iter().any(|part| {
        matches!(
            part,
            UserContentPart::Image(_) | UserContentPart::Document(_)
        )
    })
}

/// Prepends the media-only text placeholder when a rich tool result contains no text.
#[must_use]
pub fn ensure_tool_result_text(parts: Vec<UserContentPart>) -> Vec<UserContentPart> {
    ensure_media_text(parts)
}

/// Collects file ids in active image/document blocks for `thread_id` after the latest checkpoint.
#[must_use]
pub fn collect_file_ids(events: &[StoredEvent], thread_id: &str) -> BTreeSet<String> {
    let after_seq = crate::context::latest_compaction_checkpoint(events, thread_id)
        .map_or(i64::MIN, |checkpoint| checkpoint.boundary_seq);
    let mut file_ids = BTreeSet::new();
    for event in events {
        if event.seq <= after_seq
            || event
                .thread_id
                .as_deref()
                .is_some_and(|thread| thread != thread_id)
        {
            continue;
        }
        let Some(Value::Array(blocks)) = event.data.get("content") else {
            continue;
        };
        for block in blocks {
            let block_type = block.get("type").and_then(Value::as_str);
            if !matches!(block_type, Some("image" | "document")) {
                continue;
            }
            let source = block.get("source");
            if source
                .and_then(|value| value.get("type"))
                .and_then(Value::as_str)
                != Some("file")
            {
                continue;
            }
            if let Some(file_id) = source
                .and_then(|value| value.get("file_id"))
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty() && value.len() <= MAX_MEDIA_FILE_ID_LENGTH)
            {
                file_ids.insert(file_id.to_owned());
            }
        }
    }
    file_ids
}

/// Projects one tool result event into a provider-neutral tool result value.
///
/// Text-only results keep the legacy joined-text shape. Results with media keep ordered rich
/// parts; error results degrade media to deterministic placeholders so the error flag survives.
#[must_use]
pub fn project_tool_result(
    is_error: bool,
    content: Option<&Value>,
    resolved_files: &HashMap<String, ResolvedMediaFile>,
) -> ToolResultValue {
    let parts: Vec<UserContentPart> = project_tool_result_parts(content, resolved_files)
        .into_iter()
        .collect();
    if is_error {
        return ToolResultValue::Error {
            text: content_parts_text(&parts),
        };
    }
    if !has_media_parts(&parts) {
        return ToolResultValue::Text {
            text: content_parts_text(&parts),
        };
    }
    ToolResultValue::Content {
        content: ensure_tool_result_text(parts),
    }
}
