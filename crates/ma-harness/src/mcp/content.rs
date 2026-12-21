// SPDX-License-Identifier: Apache-2.0

//! Deterministic mapping from MCP tool result content blocks to canonical content blocks.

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

enum ImageBlock {
    Image(Value),
    Unsupported,
    LimitExceeded,
}

fn image_block(data: &str, mime_type: &str, budget: &mut MediaBudget) -> ImageBlock {
    let Some(media_type) = supported_image_media_type(mime_type) else {
        return ImageBlock::Unsupported;
    };
    let Ok(decoded) = decoded_base64_len(data) else {
        return ImageBlock::Unsupported;
    };
    if decoded > MAX_MEDIA_IMAGE_BYTES {
        return ImageBlock::Unsupported;
    }
    if !budget.admit(decoded) {
        return ImageBlock::LimitExceeded;
    }
    ImageBlock::Image(json!({
        "type": "image",
        "source": {"type": "base64", "media_type": media_type, "data": data},
    }))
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
            if let Some(mime) = mime_type {
                match image_block(&text, &mime, budget) {
                    ImageBlock::Image(image) => return image,
                    ImageBlock::LimitExceeded => return media_limit_exceeded(),
                    ImageBlock::Unsupported => {}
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
                match image_block(&blob, mime, budget) {
                    ImageBlock::Image(image) => return image,
                    ImageBlock::LimitExceeded => return media_limit_exceeded(),
                    ImageBlock::Unsupported => {}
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
        ContentBlock::Image(image) => match image_block(&image.data, &image.mime_type, budget) {
            ImageBlock::Image(image) => image,
            ImageBlock::Unsupported => unsupported("image"),
            ImageBlock::LimitExceeded => media_limit_exceeded(),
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
