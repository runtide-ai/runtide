// SPDX-License-Identifier: Apache-2.0

//! Optional Runtide thinking-content extension boundary (ADR 0059).
//!
//! Readable reasoning text is extracted only from normalized
//! [`AssistantContentPart::Reasoning`] blocks. Non-displayable provider fields
//! (encrypted payloads, signatures, cache markers, native metadata, and raw
//! provider JSON) are never read into extension payloads or preview frames.

use ma_api::ids::{IdPrefix, new_id};
use serde_json::Value;

use crate::events::RUNTIDE_THINKING_EVENT_TYPE;
use crate::model::AssistantContentPart;

/// Immutable thinking-content policy captured when a model attempt starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThinkingContentPolicy {
    /// Whether this deployment opted in to `runtide.thinking` output.
    pub enabled: bool,
    /// Maximum UTF-8 bytes persisted and previewed per readable block.
    pub max_bytes: usize,
}

impl ThinkingContentPolicy {
    /// Default per-block UTF-8 byte cap (`MA_THINKING_CONTENT_MAX_BYTES`).
    pub const DEFAULT_MAX_BYTES: usize = 65_536;
    /// Minimum accepted `MA_THINKING_CONTENT_MAX_BYTES`.
    pub const MIN_MAX_BYTES: usize = 1_024;
    /// Maximum accepted `MA_THINKING_CONTENT_MAX_BYTES`.
    pub const MAX_MAX_BYTES: usize = 1_048_576;

    /// Returns the disabled default policy.
    #[must_use]
    pub const fn disabled() -> Self {
        Self {
            enabled: false,
            max_bytes: Self::DEFAULT_MAX_BYTES,
        }
    }
}

impl Default for ThinkingContentPolicy {
    fn default() -> Self {
        Self::disabled()
    }
}

/// One completed readable reasoning block ready for canonical commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThinkingContentBlock {
    /// Preallocated preview event id reused by the canonical `runtide.thinking` event.
    pub event_id: String,
    /// Normalized readable text, truncated to the policy byte limit.
    pub text: String,
    /// Whether the text was truncated at the policy byte limit.
    pub truncated: bool,
}

/// Returns whether a preview frame carries extension thinking content.
///
/// Used by hosts to enforce the disabled policy at the preview boundary even
/// for custom drivers; official `agent.thinking` start frames are not matched.
#[must_use]
pub fn is_thinking_content_preview(event: &str, data: &Value) -> bool {
    match event {
        "event_start" => {
            data.get("event")
                .and_then(|event| event.get("type"))
                .and_then(Value::as_str)
                == Some(RUNTIDE_THINKING_EVENT_TYPE)
        }
        "event_delta" => {
            data.get("delta")
                .and_then(|delta| delta.get("content"))
                .and_then(|content| content.get("type"))
                .and_then(Value::as_str)
                == Some("thinking")
        }
        _ => false,
    }
}

/// Returns the largest valid UTF-8 prefix within `max_bytes` and whether it was truncated.
#[must_use]
pub fn truncate_utf8_bytes(text: &str, max_bytes: usize) -> (&str, bool) {
    if text.len() <= max_bytes {
        return (text, false);
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    (&text[..end], true)
}

/// Extracts completed readable reasoning blocks in normalized block order.
///
/// `event_ids` is aligned with normalized reasoning-block order and carries the
/// preview event id preallocated for each block. Empty, encrypted-only, opaque,
/// or native-metadata-only blocks produce no block. The input content is never
/// mutated; truncation operates on copies.
#[must_use]
pub fn extract_thinking_blocks(
    content: &[AssistantContentPart],
    event_ids: &[String],
    policy: ThinkingContentPolicy,
) -> Vec<ThinkingContentBlock> {
    extract_completed_thinking_blocks(content, event_ids, &[], policy)
}

/// Extracts completed readable reasoning blocks, skipping blocks not marked complete.
///
/// `completed` is aligned with normalized reasoning-block order; entries beyond
/// its length are treated as complete. Used by drivers with explicit block-end
/// signals so partial/incomplete blocks never become canonical events.
#[must_use]
pub fn extract_completed_thinking_blocks(
    content: &[AssistantContentPart],
    event_ids: &[String],
    completed: &[bool],
    policy: ThinkingContentPolicy,
) -> Vec<ThinkingContentBlock> {
    if !policy.enabled {
        return Vec::new();
    }
    let mut blocks = Vec::new();
    let mut ordinal = 0usize;
    for part in content {
        let AssistantContentPart::Reasoning(reasoning) = part else {
            continue;
        };
        let event_id = event_ids
            .get(ordinal)
            .cloned()
            .unwrap_or_else(|| new_id(IdPrefix::Event));
        let is_completed = completed.get(ordinal).copied().unwrap_or(true);
        ordinal += 1;
        if !is_completed || reasoning.text.is_empty() {
            continue;
        }
        let (text, truncated) = truncate_utf8_bytes(&reasoning.text, policy.max_bytes);
        if text.is_empty() {
            continue;
        }
        blocks.push(ThinkingContentBlock {
            event_id,
            text: text.to_owned(),
            truncated,
        });
    }
    blocks
}
