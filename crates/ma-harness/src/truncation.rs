// SPDX-License-Identifier: Apache-2.0

//! Bounded, UTF-8-safe truncation for projected tool results and tool-input error diagnostics.
//!
//! Projection truncation happens only on the path into [`crate::provider::ModelRequest`];
//! canonical `session_events` rows are never rewritten. Malformed tool arguments are bounded
//! when their error text is constructed so the raw provider argument string never enters
//! canonical events or model requests.

/// Maximum bytes of one projected tool result sent to the model.
pub const MAX_PROJECTED_TOOL_RESULT_BYTES: usize = 64 * 1024;
/// Maximum bytes of error text written to a canonical tool-result event for malformed tool
/// arguments.
pub const MAX_TOOL_ERROR_TEXT_BYTES: usize = 2 * 1024;
/// Maximum bytes of a tool name embedded in malformed-argument diagnostics.
const MAX_TOOL_NAME_BYTES: usize = 128;
/// Maximum bytes of the parser summary embedded in malformed-argument diagnostics.
const MAX_PARSE_SUMMARY_BYTES: usize = 512;
/// Upper bound reserved for the truncation marker inside `max_bytes`.
const MARKER_RESERVE_BYTES: usize = 128;

/// Builds the bounded diagnostic error message for malformed tool arguments.
///
/// The message names the tool and includes a safe parser summary produced by re-parsing the
/// argument string; raw argument text is never echoed. The result is deterministic, valid UTF-8,
/// and middle-truncated with an explicit marker when it exceeds [`MAX_TOOL_ERROR_TEXT_BYTES`].
#[must_use]
pub fn tool_input_error_message(tool_name: &str, raw: &str) -> String {
    let name = utf8_prefix(tool_name, MAX_TOOL_NAME_BYTES);
    let message = match serde_json::from_str::<serde::de::IgnoredAny>(raw) {
        Err(error) => {
            let summary = truncate_middle(&error.to_string(), MAX_PARSE_SUMMARY_BYTES);
            format!("Invalid tool arguments for tool {name:?}: input is not valid JSON ({summary})")
        }
        Ok(_) => format!("Invalid tool arguments for tool {name:?}: input must be a JSON object"),
    };
    truncate_tool_error_text(&message)
}

/// Bounds an error result text for malformed tool arguments to [`MAX_TOOL_ERROR_TEXT_BYTES`]
/// using UTF-8-safe middle truncation with an explicit marker.
#[must_use]
pub fn truncate_tool_error_text(text: &str) -> String {
    truncate_middle(text, MAX_TOOL_ERROR_TEXT_BYTES)
}

/// Truncates an oversized tool result while keeping its head and tail.
///
/// Results within [`MAX_PROJECTED_TOOL_RESULT_BYTES`] are returned unchanged so small
/// outputs remain byte-identical for prompt caching.
#[must_use]
pub fn truncate_tool_result(text: &str) -> String {
    truncate_middle(text, MAX_PROJECTED_TOOL_RESULT_BYTES)
}

/// Keeps the head and tail of `text` within `max_bytes`, inserting a truncation marker.
#[must_use]
pub fn truncate_middle(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    let total = text.len();
    let reserve = MARKER_RESERVE_BYTES.min(max_bytes / 2);
    let content_budget = max_bytes.saturating_sub(reserve);
    let head_budget = content_budget / 2;
    let tail_budget = content_budget - head_budget;
    let head = utf8_prefix(text, head_budget);
    let tail = utf8_suffix(text, tail_budget);
    let omitted = total.saturating_sub(head.len()).saturating_sub(tail.len());
    let marker = format!("\n[... truncated {omitted} of {total} bytes ...]\n");
    let combined = format!("{head}{marker}{tail}");
    if combined.len() <= max_bytes {
        combined
    } else {
        utf8_prefix(text, max_bytes).to_owned()
    }
}

/// Returns the longest prefix of `text` that is at most `max_bytes` long on a char boundary.
#[must_use]
pub fn utf8_prefix(text: &str, max_bytes: usize) -> &str {
    if max_bytes >= text.len() {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// Returns the longest suffix of `text` that is at most `max_bytes` long on a char boundary.
#[must_use]
pub fn utf8_suffix(text: &str, max_bytes: usize) -> &str {
    if max_bytes >= text.len() {
        return text;
    }
    let mut start = text.len().saturating_sub(max_bytes);
    while start < text.len() && !text.is_char_boundary(start) {
        start += 1;
    }
    &text[start..]
}
