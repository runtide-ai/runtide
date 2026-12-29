// SPDX-License-Identifier: Apache-2.0

//! Size-bounded rendering for stateless ACP replay prompts.
//!
//! ACP sends one `session/prompt` request with the entire replay transcript, and the transport
//! rejects any frame above [`MAX_STEP_FRAME_BYTES`]. This module keeps the rendered prompt inside
//! that frame cap by preserving the system instructions and newest transcript sections and
//! replacing older sections with a deterministic omission marker.

use std::borrow::Cow;

use crate::acp::protocol::MAX_STEP_FRAME_BYTES;

/// Headroom reserved for the JSON-RPC request envelope, session id, and content block wrapper.
const FRAME_OVERHEAD_BYTES: usize = 8 * 1024;
/// Maximum JSON-escaped bytes of the rendered replay prompt text.
const MAX_PROMPT_TEXT_BYTES: usize = MAX_STEP_FRAME_BYTES - FRAME_OVERHEAD_BYTES;
/// Escaped-byte reserve for the transcript omission marker inserted while degrading.
const OMISSION_MARKER_RESERVE_BYTES: usize = 256;
/// Escaped-byte reserve for the middle-truncation marker inserted into an oversized section.
const TRUNCATION_MARKER_RESERVE_BYTES: usize = 256;

/// Bounds one rendered prompt text (fast path) to the ACP replay frame budget.
pub(super) fn bounded_prompt_text(text: &str) -> String {
    truncate_escaped_middle(text, MAX_PROMPT_TEXT_BYTES)
}

/// Assembles a bounded replay prompt from the rendered system and message sections.
///
/// Returns the transcript unchanged when it fits. Otherwise keeps the system section (reserving
/// a fair share when messages are present) and the newest messages that fit, replacing older
/// messages with a deterministic omission marker.
pub(super) fn assemble_prompt(system: Option<&str>, messages: Vec<String>) -> String {
    let messages_total = messages.iter().fold(0usize, |total, section| {
        total.saturating_add(escaped_len(section))
    });
    let escaped_total = system.map_or(0, escaped_len).saturating_add(messages_total);
    if escaped_total <= MAX_PROMPT_TEXT_BYTES {
        let mut text = String::with_capacity(escaped_total.min(MAX_PROMPT_TEXT_BYTES));
        if let Some(system) = system {
            text.push_str(system);
        }
        for section in &messages {
            text.push_str(section);
        }
        return text;
    }

    let mut text = String::new();
    let system_budget = if messages.is_empty() {
        MAX_PROMPT_TEXT_BYTES
    } else {
        MAX_PROMPT_TEXT_BYTES
            .saturating_sub(messages_total)
            .max(MAX_PROMPT_TEXT_BYTES / 4)
    };
    if let Some(system) = system {
        let bounded = truncate_escaped_middle(system, system_budget);
        text.push_str(&bounded);
    }

    let mut available = MAX_PROMPT_TEXT_BYTES.saturating_sub(escaped_len(&text));
    let must_omit = messages_total > available;
    if must_omit {
        available = available.saturating_sub(OMISSION_MARKER_RESERVE_BYTES);
    }

    let mut cursor = messages.len();
    let mut included: Vec<Cow<'_, str>> = Vec::new();
    while cursor > 0 {
        let section = &messages[cursor - 1];
        let cost = escaped_len(section);
        if cost <= available {
            available -= cost;
            included.push(Cow::Borrowed(section.as_str()));
            cursor -= 1;
            continue;
        }
        if included.is_empty() && available > 0 {
            let truncated = truncate_escaped_middle(section, available);
            if !truncated.is_empty() {
                included.push(Cow::Owned(truncated));
            }
            cursor -= 1;
        }
        break;
    }

    let omitted_count = cursor;
    if omitted_count > 0 {
        let omitted_bytes = messages[..omitted_count]
            .iter()
            .fold(0usize, |total, section| total.saturating_add(section.len()));
        text.push_str(&format!(
            "[... earlier transcript omitted: {omitted_count} messages, {omitted_bytes} bytes ...]\n\n"
        ));
    }
    for section in included.iter().rev() {
        text.push_str(section);
    }
    if escaped_len(&text) > MAX_PROMPT_TEXT_BYTES {
        return truncate_escaped_middle(&text, MAX_PROMPT_TEXT_BYTES);
    }
    text
}

/// Computes the JSON-string-escaped byte length serde_json produces for `text`.
fn escaped_len(text: &str) -> usize {
    text.chars().map(char_escaped_len).sum()
}

fn char_escaped_len(character: char) -> usize {
    match character {
        '"' | '\\' | '\n' | '\r' | '\t' | '\u{0008}' | '\u{000c}' => 2,
        control if control.is_ascii_control() => 6,
        other => other.len_utf8(),
    }
}

fn escaped_prefix(text: &str, max_escaped: usize) -> &str {
    let mut used = 0usize;
    for (index, character) in text.char_indices() {
        let cost = char_escaped_len(character);
        if used.saturating_add(cost) > max_escaped {
            return &text[..index];
        }
        used += cost;
    }
    text
}

fn escaped_suffix(text: &str, max_escaped: usize) -> &str {
    let mut used = 0usize;
    let mut start = text.len();
    for (index, character) in text.char_indices().rev() {
        let cost = char_escaped_len(character);
        if used.saturating_add(cost) > max_escaped {
            break;
        }
        used += cost;
        start = index;
    }
    &text[start..]
}

/// Keeps head and tail of `text` within `max_escaped` JSON-escaped bytes with a marker.
fn truncate_escaped_middle(text: &str, max_escaped: usize) -> String {
    let total_escaped = escaped_len(text);
    if total_escaped <= max_escaped {
        return text.to_owned();
    }
    let reserve = TRUNCATION_MARKER_RESERVE_BYTES.min(max_escaped / 2);
    let content = max_escaped.saturating_sub(reserve);
    let head = escaped_prefix(text, content / 2);
    let tail = escaped_suffix(text, content.saturating_sub(escaped_len(head)));
    let omitted = text
        .len()
        .saturating_sub(head.len())
        .saturating_sub(tail.len());
    let marker = format!("\n[... truncated {omitted} of {} bytes ...]\n", text.len());
    let combined = format!("{head}{marker}{tail}");
    if escaped_len(&combined) <= max_escaped {
        combined
    } else {
        escaped_prefix(text, max_escaped).to_owned()
    }
}
