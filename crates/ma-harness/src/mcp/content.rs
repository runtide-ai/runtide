// SPDX-License-Identifier: Apache-2.0

//! Deterministic mapping from MCP tool result content blocks to canonical content blocks.

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD_NO_PAD, URL_SAFE_NO_PAD};
use rmcp::model::{ContentBlock, ResourceContents};
use serde_json::{Value, json};

use crate::media::{
    MAX_MEDIA_BLOCKS_PER_CONTENT, MAX_MEDIA_IMAGE_BYTES, MAX_MEDIA_TOTAL_BYTES_PER_CONTENT,
    decoded_base64_len, supported_image_media_type,
};

fn text_block(text: String) -> Value {
    json!({"type": "text", "text": text})
}

struct MediaBudget {
    blocks: usize,
    bytes: usize,
    max_blocks: usize,
    max_bytes: usize,
}

impl MediaBudget {
    fn new(max_blocks: usize, max_bytes: usize) -> Self {
        Self {
            blocks: 0,
            bytes: 0,
            max_blocks,
            max_bytes,
        }
    }

    fn admit(&mut self, decoded: usize) -> bool {
        if self.blocks >= self.max_blocks || self.bytes.saturating_add(decoded) > self.max_bytes {
            return false;
        }
        self.blocks += 1;
        self.bytes += decoded;
        true
    }
}

enum ImageCheck {
    Admitted(&'static str),
    Unsupported,
    LimitExceeded,
}

/// Enough base64 symbols to decode the 12-byte magic prefix of every supported image format.
const IMAGE_PREFIX_SYMBOLS: usize = 16;
/// Longest image magic prefix inspected (WebP needs 12 bytes).
const IMAGE_PREFIX_BYTES: usize = 12;

fn decode_image_prefix(data: &str) -> Option<([u8; IMAGE_PREFIX_BYTES], usize)> {
    let mut symbols = [0u8; IMAGE_PREFIX_SYMBOLS];
    let mut count = 0usize;
    let mut url_safe = false;
    for byte in data.bytes() {
        if byte.is_ascii_whitespace() || byte == b'=' {
            continue;
        }
        if matches!(byte, b'-' | b'_') {
            url_safe = true;
        }
        if count == IMAGE_PREFIX_SYMBOLS {
            break;
        }
        symbols[count] = byte;
        count += 1;
    }
    if count == 0 {
        return None;
    }
    let text = std::str::from_utf8(&symbols[..count]).ok()?;
    let decoded = if url_safe {
        URL_SAFE_NO_PAD.decode(text).ok()?
    } else {
        STANDARD_NO_PAD.decode(text).ok()?
    };
    let mut prefix = [0u8; IMAGE_PREFIX_BYTES];
    let copy_len = decoded.len().min(IMAGE_PREFIX_BYTES);
    prefix[..copy_len].copy_from_slice(&decoded[..copy_len]);
    Some((prefix, copy_len))
}

fn matches_image_magic(data: &str, media_type: &str) -> bool {
    let Some((prefix, len)) = decode_image_prefix(data) else {
        return false;
    };
    let bytes = &prefix[..len];
    match media_type {
        "image/png" => bytes.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]),
        "image/jpeg" => bytes.starts_with(&[0xFF, 0xD8, 0xFF]),
        "image/gif" => bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a"),
        "image/webp" => {
            bytes.len() >= IMAGE_PREFIX_BYTES
                && bytes.starts_with(b"RIFF")
                && &bytes[8..IMAGE_PREFIX_BYTES] == b"WEBP"
        }
        _ => false,
    }
}

fn check_image(data: &str, mime_type: &str, budget: &mut MediaBudget) -> ImageCheck {
    let Some(media_type) = supported_image_media_type(mime_type) else {
        return ImageCheck::Unsupported;
    };
    let Ok(decoded) = decoded_base64_len(data) else {
        return ImageCheck::Unsupported;
    };
    if decoded > MAX_MEDIA_IMAGE_BYTES || !matches_image_magic(data, media_type) {
        return ImageCheck::Unsupported;
    }
    if !budget.admit(decoded) {
        return ImageCheck::LimitExceeded;
    }
    ImageCheck::Admitted(media_type)
}

fn image_value(data: String, media_type: &str) -> Value {
    let mut block = json!({
        "type": "image",
        "source": {"type": "base64", "media_type": media_type},
    });
    block["source"]["data"] = Value::String(data);
    block
}

fn unsupported(kind: &str) -> Value {
    text_block(format!("[unsupported MCP content: {kind}]"))
}

fn media_limit_exceeded() -> Value {
    text_block("[MCP image omitted: media limit exceeded]".to_owned())
}

fn resource_block(resource: ResourceContents, budget: &mut MediaBudget) -> Value {
    match resource {
        ResourceContents::TextResourceContents {
            uri,
            text,
            mime_type,
            ..
        } => {
            if let Some(mime) = mime_type.as_deref()
                && supported_image_media_type(mime).is_some()
            {
                match check_image(&text, mime, budget) {
                    ImageCheck::Admitted(media_type) => return image_value(text, media_type),
                    ImageCheck::LimitExceeded => return media_limit_exceeded(),
                    ImageCheck::Unsupported => {
                        return text_block(format!("[binary resource {uri} ({mime}) omitted]"));
                    }
                }
            }
            if text.is_empty() {
                text_block(format!("[empty MCP resource: {uri}]"))
            } else {
                text_block(text)
            }
        }
        ResourceContents::BlobResourceContents {
            uri,
            blob,
            mime_type,
            ..
        } => {
            if let Some(mime) = mime_type.as_deref() {
                match check_image(&blob, mime, budget) {
                    ImageCheck::Admitted(media_type) => return image_value(blob, media_type),
                    ImageCheck::LimitExceeded => return media_limit_exceeded(),
                    ImageCheck::Unsupported => {}
                }
            }
            let mime = mime_type.as_deref().unwrap_or("unknown type");
            text_block(format!("[binary resource {uri} ({mime}) omitted]"))
        }
        _ => unsupported("resource"),
    }
}

fn convert_block(block: ContentBlock, budget: &mut MediaBudget) -> Value {
    match block {
        ContentBlock::Text(text) => text_block(text.text),
        ContentBlock::Image(image) => match check_image(&image.data, &image.mime_type, budget) {
            ImageCheck::Admitted(media_type) => image_value(image.data, media_type),
            ImageCheck::Unsupported => unsupported("image"),
            ImageCheck::LimitExceeded => media_limit_exceeded(),
        },
        ContentBlock::Audio(audio) => text_block(format!("[audio {} omitted]", audio.mime_type)),
        ContentBlock::ResourceLink(link) => text_block(format!("{}: {}", link.name, link.uri)),
        ContentBlock::Resource(resource) => resource_block(resource.resource, budget),
        _ => unsupported("unknown"),
    }
}

/// Converts an MCP tool result's content blocks with the API-equivalent per-content media limits.
///
/// Images and embedded image resources become real `image` blocks with base64 sources; text and
/// embedded text resources stay text; every other MCP content variant becomes a short
/// deterministic text placeholder instead of a JSON dump.
pub(crate) fn blocks_to_canonical(blocks: impl IntoIterator<Item = ContentBlock>) -> Vec<Value> {
    blocks_to_canonical_with_limits(
        blocks,
        MAX_MEDIA_BLOCKS_PER_CONTENT,
        MAX_MEDIA_TOTAL_BYTES_PER_CONTENT,
    )
}

pub(crate) fn blocks_to_canonical_with_limits(
    blocks: impl IntoIterator<Item = ContentBlock>,
    max_blocks: usize,
    max_bytes: usize,
) -> Vec<Value> {
    let mut budget = MediaBudget::new(max_blocks, max_bytes);
    blocks
        .into_iter()
        .map(|block| convert_block(block, &mut budget))
        .collect()
}
