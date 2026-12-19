// SPDX-License-Identifier: Apache-2.0

//! Deterministic prompt-cache breakpoint selection over projected model context.
//!
//! The harness owns *where* stable breakpoints sit; provider adapters own *how* those
//! breakpoints map to wire markers (Anthropic `cache_control: {"type": "ephemeral"}`).

use crate::model::{Message, ToolEntry};
use crate::provider::CacheBreakpoints;

/// Maximum explicit cache breakpoints accepted by Anthropic Messages.
pub const MAX_PROMPT_CACHE_BREAKPOINTS: usize = 4;

/// Returns the index of the last stable user or tool-result message boundary.
///
/// `messages` are projected append-only in chronological order. The newest complete user
/// input or tool-result batch is the stable boundary; assistant output and its thinking
/// tail are never chosen, so the marker always lands on a complete content block. The
/// selected index slides forward as new turns append, matching Anthropic's lookback cache.
#[must_use]
pub fn stable_message_breakpoint(messages: &[Message]) -> Option<usize> {
    messages
        .iter()
        .enumerate()
        .rev()
        .find_map(|(index, message)| match message {
            Message::User(user) if !user.content.is_empty() => Some(index),
            Message::Tool(tool) if !tool.content.is_empty() => Some(index),
            _ => None,
        })
}

/// Computes the provider-neutral breakpoints for one projected model request.
///
/// Order is fixed by the request shape: the system block, the tool catalog boundary, and
/// one message boundary. Empty system or tool catalogs are skipped; the result never
/// exceeds [`MAX_PROMPT_CACHE_BREAKPOINTS`].
#[must_use]
pub fn request_cache_breakpoints(
    system: &str,
    tools: &[ToolEntry],
    messages: &[Message],
) -> CacheBreakpoints {
    CacheBreakpoints {
        system: !system.is_empty(),
        tools: !tools.is_empty(),
        message_index: stable_message_breakpoint(messages),
    }
}
