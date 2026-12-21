// SPDX-License-Identifier: Apache-2.0

//! Shared outcome feedback envelope helpers and explanation normalization.

use serde_json::Value;

/// Opening prefix of the server-written outcome feedback `user.message` text.
pub const OUTCOME_FEEDBACK_PREFIX: &str = "<outcome_feedback iteration=\"";
/// Closing suffix of the server-written outcome feedback `user.message` text.
pub const OUTCOME_FEEDBACK_SUFFIX: &str = "</outcome_feedback>";
/// Maximum normalized explanation characters stored on end spans and injected feedback.
pub const MAX_OUTCOME_EXPLANATION_CHARS: usize = 4096;

/// Trims surrounding whitespace and deterministically caps explanation length.
#[must_use]
pub fn normalize_outcome_explanation(text: &str) -> String {
    text.trim()
        .chars()
        .take(MAX_OUTCOME_EXPLANATION_CHARS)
        .collect()
}

/// Formats the server-injected revision feedback message text.
#[must_use]
pub fn outcome_feedback_text(iteration: i64, explanation: &str) -> String {
    let normalized = normalize_outcome_explanation(explanation);
    let explanation = if normalized.is_empty() {
        "(no explanation)"
    } else {
        normalized.as_str()
    };
    format!(
        "{OUTCOME_FEEDBACK_PREFIX}{iteration}\">\n{explanation}\n\nAddress the feedback and try again.\n{OUTCOME_FEEDBACK_SUFFIX}"
    )
}

/// Returns whether a `user.message` payload is server-injected outcome feedback.
#[must_use]
pub fn is_outcome_feedback_message(data: &Value) -> bool {
    if data.get("type").and_then(Value::as_str) != Some("user.message") {
        return false;
    }
    let Some(blocks) = data.get("content").and_then(Value::as_array) else {
        return false;
    };
    if blocks.len() != 1 {
        return false;
    }
    let Some(block) = blocks.first() else {
        return false;
    };
    if block.get("type").and_then(Value::as_str) != Some("text") {
        return false;
    }
    let Some(text) = block.get("text").and_then(Value::as_str) else {
        return false;
    };
    text.starts_with(OUTCOME_FEEDBACK_PREFIX) && text.trim_end().ends_with(OUTCOME_FEEDBACK_SUFFIX)
}
