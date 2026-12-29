// SPDX-License-Identifier: Apache-2.0

//! Media and rich tool-result conversion between `ma_harness::model` and `opencode_ai`.

use ma_harness::content::{
    document_file_unavailable_placeholder, image_file_unavailable_placeholder,
};
use ma_harness::media::{
    MAX_MEDIA_DOCUMENT_BYTES, decoded_base64_len, encode_base64, max_media_bytes,
    media_type_essence, normalize_base64, supported_document_media_type,
    supported_image_media_type, validate_media_url,
};
use ma_harness::model::{DocumentPart, ImagePart, MediaSource, UserContentPart};
use opencode_ai::NativeMetadata;
use opencode_ai::schema::messages as oc_msg;
use opencode_ai::schema::tools as oc_tools;
use serde_json::{Map, Value, json};

/// Provider metadata key used by the Anthropic Messages route.
const ANTHROPIC_METADATA_KEY: &str = "anthropic";

/// Model media-input capability flags derived from the pinned catalog, defaulting to enabled
/// when the catalog carries no modalities for this model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct MediaCapabilities {
    pub(super) image: bool,
    pub(super) document: bool,
}

impl Default for MediaCapabilities {
    fn default() -> Self {
        Self {
            image: true,
            document: true,
        }
    }
}

impl MediaCapabilities {
    pub(super) fn from_model(model: &opencode_ai::Model) -> Self {
        let Some(modalities) = model.modalities() else {
            return Self::default();
        };
        let mut image = false;
        let mut document = false;
        for kind in &modalities.input {
            let essence = media_type_essence(kind);
            if essence == "image" || essence.starts_with("image/") {
                image = true;
            } else if essence == "document"
                || essence == "file"
                || essence == "pdf"
                || essence == "application/pdf"
                || essence.ends_with("/pdf")
            {
                document = true;
            } else if !(essence == "text"
                || essence.starts_with("text/")
                || essence == "audio"
                || essence.starts_with("audio/")
                || essence == "video"
                || essence.starts_with("video/"))
            {
                return Self::default();
            }
        }
        Self { image, document }
    }
}

fn placeholder_part(text: String) -> oc_msg::UserContentPart {
    oc_msg::UserContentPart::Text(oc_msg::TextPart::new(text))
}

fn placeholder_tool_part(text: String) -> oc_tools::ToolResultContentPart {
    oc_tools::ToolResultContentPart::Text { text }
}

fn image_placeholder(reason: &str) -> oc_msg::UserContentPart {
    placeholder_part(format!("[image omitted: {reason}]"))
}

fn document_placeholder(reason: &str) -> oc_msg::UserContentPart {
    placeholder_part(format!("[document omitted: {reason}]"))
}

fn tool_image_placeholder(reason: &str) -> oc_tools::ToolResultContentPart {
    placeholder_tool_part(format!("[image omitted: {reason}]"))
}

fn tool_document_placeholder(reason: &str) -> oc_tools::ToolResultContentPart {
    placeholder_tool_part(format!("[document omitted: {reason}]"))
}

fn validate_inline(data: &str, limit: usize) -> Result<(), &'static str> {
    let decoded = decoded_base64_len(data).map_err(|_| "invalid base64")?;
    if decoded > limit {
        return Err("exceeds size limit");
    }
    Ok(())
}

fn document_native(part: &DocumentPart) -> Result<NativeMetadata, &'static str> {
    let mut metadata = super::to_oc_native(part.native.clone()).unwrap_or_default();
    let mut options = Map::new();
    if let Some(title) = &part.title {
        options.insert("title".to_owned(), Value::String(title.clone()));
    }
    if let Some(context) = &part.context {
        options.insert("context".to_owned(), Value::String(context.clone()));
    }
    if let Some(citations) = &part.citations {
        let enabled = citations
            .as_object()
            .and_then(|object| object.get("enabled"))
            .and_then(Value::as_bool)
            .ok_or("invalid citations")?;
        options.insert("citations".to_owned(), json!({"enabled": enabled}));
    }
    if !options.is_empty() {
        metadata
            .entry(ANTHROPIC_METADATA_KEY.to_owned())
            .or_default()
            .extend(options);
    }
    Ok(metadata)
}

fn image_media(part: &ImagePart) -> Result<oc_msg::MediaPart, String> {
    let media = match &part.source {
        MediaSource::Base64 { data, media_type } => {
            let mime = supported_image_media_type(media_type)
                .ok_or_else(|| format!("unsupported media type {media_type}"))?;
            validate_inline(data, max_media_bytes(true)).map_err(str::to_owned)?;
            let data = normalize_base64(data.clone()).map_err(|_| "invalid base64".to_owned())?;
            opencode_ai::schema::media::MediaAsset::from_base64(data, mime)
        }
        MediaSource::Url { url } => {
            validate_media_url(url).map_err(|_| "unsupported url".to_owned())?;
            opencode_ai::schema::media::MediaAsset::from_url(url.clone()).media_type("image/png")
        }
        MediaSource::File { file_id } => {
            return Err(image_file_unavailable_placeholder(file_id));
        }
        MediaSource::Text { .. } => return Err("unsupported source".to_owned()),
    };
    let mut media_part = oc_msg::MediaPart::new(media);
    media_part.cache = super::to_oc_cache(part.cache.clone());
    media_part.native = super::to_oc_native(part.native.clone());
    Ok(media_part)
}

fn document_media(part: &DocumentPart) -> Result<oc_msg::MediaPart, String> {
    let media = match &part.source {
        MediaSource::Base64 { data, media_type } => {
            let mime = supported_document_media_type(media_type)
                .ok_or_else(|| format!("unsupported media type {media_type}"))?;
            validate_inline(data, max_media_bytes(false)).map_err(str::to_owned)?;
            let data = normalize_base64(data.clone()).map_err(|_| "invalid base64".to_owned())?;
            opencode_ai::schema::media::MediaAsset::from_base64(data, mime)
        }
        MediaSource::Text { data, media_type } => {
            if media_type_essence(media_type) != "text/plain" {
                return Err(format!("unsupported media type {media_type}"));
            }
            if data.is_empty() {
                return Err("empty text".to_owned());
            }
            if data.len() > MAX_MEDIA_DOCUMENT_BYTES {
                return Err("exceeds size limit".to_owned());
            }
            opencode_ai::schema::media::MediaAsset::from_base64(
                encode_base64(data.as_bytes()),
                "text/plain",
            )
        }
        MediaSource::Url { url } => {
            validate_media_url(url).map_err(|_| "unsupported url".to_owned())?;
            opencode_ai::schema::media::MediaAsset::from_url(url.clone())
                .media_type("application/pdf")
        }
        MediaSource::File { file_id } => {
            return Err(document_file_unavailable_placeholder(file_id));
        }
    };
    let native = document_native(part).map_err(str::to_owned)?;
    let mut media_part = oc_msg::MediaPart::new(media);
    media_part.filename = part.title.clone();
    media_part.cache = super::to_oc_cache(part.cache.clone());
    if native.is_empty() {
        media_part.native = super::to_oc_native(part.native.clone());
    } else {
        media_part.native = Some(native);
    }
    Ok(media_part)
}

pub(super) fn to_oc_user_image(
    part: ImagePart,
    capabilities: MediaCapabilities,
) -> oc_msg::UserContentPart {
    if !capabilities.image {
        return image_placeholder("model does not accept image input");
    }
    match image_media(&part) {
        Ok(media) => oc_msg::UserContentPart::Media(media),
        Err(reason) => {
            if reason.starts_with("[image: file ") {
                placeholder_part(reason)
            } else {
                image_placeholder(&reason)
            }
        }
    }
}

pub(super) fn to_oc_user_document(
    part: DocumentPart,
    capabilities: MediaCapabilities,
) -> oc_msg::UserContentPart {
    if !capabilities.document {
        return document_placeholder("model does not accept document input");
    }
    match document_media(&part) {
        Ok(media) => oc_msg::UserContentPart::Media(media),
        Err(reason) => {
            if reason.starts_with("[document: file ") {
                placeholder_part(reason)
            } else {
                document_placeholder(&reason)
            }
        }
    }
}

fn tool_image(part: ImagePart, capabilities: MediaCapabilities) -> oc_tools::ToolResultContentPart {
    if !capabilities.image {
        return tool_image_placeholder("model does not accept image input");
    }
    match part.source {
        MediaSource::Base64 { data, media_type } => {
            let Some(mime) = supported_image_media_type(&media_type) else {
                return tool_image_placeholder(&format!("unsupported media type {media_type}"));
            };
            if let Err(reason) = validate_inline(&data, max_media_bytes(true)) {
                return tool_image_placeholder(reason);
            }
            let Ok(data) = normalize_base64(data) else {
                return tool_image_placeholder("invalid base64");
            };
            oc_tools::ToolResultContentPart::File {
                uri: None,
                data: Some(data),
                mime: mime.to_owned(),
                filename: None,
            }
        }
        MediaSource::Url { url } => {
            if validate_media_url(&url).is_err() {
                return tool_image_placeholder("unsupported url");
            }
            oc_tools::ToolResultContentPart::File {
                uri: Some(url),
                data: None,
                mime: "image/png".to_owned(),
                filename: None,
            }
        }
        MediaSource::File { file_id } => {
            placeholder_tool_part(image_file_unavailable_placeholder(&file_id))
        }
        MediaSource::Text { .. } => tool_image_placeholder("unsupported source"),
    }
}

fn tool_document_parts(
    part: DocumentPart,
    capabilities: MediaCapabilities,
) -> Vec<oc_tools::ToolResultContentPart> {
    if !capabilities.document {
        return vec![tool_document_placeholder(
            "model does not accept document input",
        )];
    }
    let mut annotations = Vec::new();
    if let Some(context) = &part.context {
        annotations.push(placeholder_tool_part(format!(
            "[document context: {context}]"
        )));
    }
    if let Some(citations) = &part.citations {
        let Some(enabled) = citations
            .as_object()
            .and_then(|object| object.get("enabled"))
            .and_then(Value::as_bool)
        else {
            return vec![tool_document_placeholder("invalid citations")];
        };
        annotations.push(placeholder_tool_part(format!(
            "[document citations {}]",
            if enabled { "enabled" } else { "disabled" }
        )));
    }
    let title = part.title;
    let file = match part.source {
        MediaSource::Base64 { data, media_type } => {
            let Some(mime) = supported_document_media_type(&media_type) else {
                return vec![tool_document_placeholder(&format!(
                    "unsupported media type {media_type}"
                ))];
            };
            if let Err(reason) = validate_inline(&data, max_media_bytes(false)) {
                return vec![tool_document_placeholder(reason)];
            }
            let Ok(data) = normalize_base64(data) else {
                return vec![tool_document_placeholder("invalid base64")];
            };
            oc_tools::ToolResultContentPart::File {
                uri: None,
                data: Some(data),
                mime: mime.to_owned(),
                filename: title,
            }
        }
        MediaSource::Text { data, media_type } => {
            if media_type_essence(&media_type) != "text/plain" {
                return vec![tool_document_placeholder(&format!(
                    "unsupported media type {media_type}"
                ))];
            }
            if data.is_empty() {
                return vec![tool_document_placeholder("empty text")];
            }
            if data.len() > MAX_MEDIA_DOCUMENT_BYTES {
                return vec![tool_document_placeholder("exceeds size limit")];
            }
            oc_tools::ToolResultContentPart::File {
                uri: None,
                data: Some(encode_base64(data.as_bytes())),
                mime: "text/plain".to_owned(),
                filename: title,
            }
        }
        MediaSource::Url { url } => {
            if validate_media_url(&url).is_err() {
                return vec![tool_document_placeholder("unsupported url")];
            }
            oc_tools::ToolResultContentPart::File {
                uri: Some(url),
                data: None,
                mime: "application/pdf".to_owned(),
                filename: title,
            }
        }
        MediaSource::File { file_id } => {
            return vec![placeholder_tool_part(
                document_file_unavailable_placeholder(&file_id),
            )];
        }
    };
    let mut parts = Vec::with_capacity(1 + annotations.len());
    parts.push(file);
    parts.extend(annotations);
    parts
}

fn tool_content_part(
    part: UserContentPart,
    capabilities: MediaCapabilities,
) -> Vec<oc_tools::ToolResultContentPart> {
    match part {
        UserContentPart::Text(text) => {
            vec![oc_tools::ToolResultContentPart::Text { text: text.text }]
        }
        UserContentPart::Image(image) => vec![tool_image(image, capabilities)],
        UserContentPart::Document(document) => tool_document_parts(document, capabilities),
    }
}

pub(super) fn to_oc_tool_result_value(
    value: ma_harness::model::ToolResultValue,
    capabilities: MediaCapabilities,
) -> oc_tools::ToolResultValue {
    match value {
        ma_harness::model::ToolResultValue::Text { text } => oc_tools::ToolResultValue::text(text),
        ma_harness::model::ToolResultValue::Error { text } => {
            oc_tools::ToolResultValue::error(text)
        }
        ma_harness::model::ToolResultValue::Content { content } => {
            let parts: Vec<oc_tools::ToolResultContentPart> = content
                .into_iter()
                .flat_map(|part| tool_content_part(part, capabilities))
                .collect();
            if parts.is_empty() {
                oc_tools::ToolResultValue::text("")
            } else {
                oc_tools::ToolResultValue::content(parts)
            }
        }
    }
}
