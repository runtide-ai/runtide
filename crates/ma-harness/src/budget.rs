// SPDX-License-Identifier: Apache-2.0

//! Usage-anchored output token budgeting for model requests.
//!
//! Providers reject requests whose prompt plus `max_tokens` exceeds the model context window.
//! The newest trustworthy `span.model_request_end` usage anchors the prompt size reported by
//! the provider; only messages appended after that anchor are estimated locally with a
//! tokenizer-error margin and per-message template framing.

use serde_json::Value;

use crate::StoredEvent;
use crate::model::{AssistantContentPart, Message, ToolEntry, ToolResultValue, UserContentPart};

/// Smallest output cap the budget requests before declaring context overflow.
pub const MIN_FITTED_OUTPUT_TOKENS: u64 = 1024;
/// Absolute per-request headway reserved for generation framing.
pub const OUTPUT_FIT_HEADWAY_TOKENS: u64 = 64;
/// Chat-template framing charged per locally counted message.
pub const MESSAGE_FRAMING_TOKENS: u64 = 16;
/// Local content estimates are padded by 1/this divisor for tokenizer disagreement.
pub const PROMPT_ESTIMATE_MARGIN_DIVISOR: u64 = 10;
/// Output cap assumed when the request does not set one (matches the SDK default).
pub const DEFAULT_OUTPUT_TOKENS: u64 = 32_000;
/// Context window shared by the Claude 4.5-generation and earlier 4.x model families.
pub const KNOWN_CLAUDE_CONTEXT_WINDOW: u64 = 200_000;
/// Context window shared by the Claude 4.6-4.8 and 5-series model families.
const EXTENDED_CLAUDE_CONTEXT_WINDOW: u64 = 1_000_000;
/// Fixed token estimate for one projected image part (inline base64 is never counted as text).
pub const IMAGE_TOKEN_ESTIMATE: u64 = 1_600;
/// Fixed token estimate for one projected document part.
pub const DOCUMENT_TOKEN_ESTIMATE: u64 = 2_000;

/// Provider-reported prompt size and the projected prefix accounted by that usage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsageAnchor {
    /// Inclusive prompt size (non-cached + cache read + cache creation) plus
    /// output tokens of the newest anchored request.
    pub tokens: u64,
    /// Number of leading projected messages accounted by `tokens` (including the
    /// anchored assistant output counted inside `output_tokens`).
    pub prefix_message_count: usize,
}

/// Location of the newest trustworthy usage anchor in the committed event stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageAnchorSource {
    /// Inclusive prompt size (non-cached + cache read + cache creation) plus
    /// output tokens.
    pub tokens: u64,
    /// Event index of the matching `span.model_request_start`.
    pub start_event_index: usize,
}

/// Output token budget decision for one model request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputBudget {
    /// Request fits the context window; send this `max_tokens` value.
    Fit {
        /// Value to send (`None` keeps the provider default).
        max_tokens: Option<u64>,
        /// Estimated prompt tokens used for the decision.
        prompt_tokens: u64,
        /// Context window used for the decision (`0` when unknown).
        context_window: u64,
    },
    /// The prompt leaves less than [`MIN_FITTED_OUTPUT_TOKENS`] for output.
    ContextOverflow {
        /// Estimated prompt tokens.
        prompt_tokens: u64,
        /// Context window that was exceeded.
        context_window: u64,
    },
}

/// Finds the newest trustworthy usage anchor in committed events.
///
/// Anchors must be successful `span.model_request_end` events carrying numeric
/// `model_usage.input_tokens` (non-zero) and `model_usage.output_tokens`, with a matching
/// `span.model_request_start` in the same event slice.
#[must_use]
pub fn latest_usage_anchor(events: &[StoredEvent]) -> Option<UsageAnchorSource> {
    latest_usage_anchor_filtered(events, None)
}

/// Finds the newest trustworthy usage anchor belonging to `thread_id`.
#[must_use]
pub fn latest_usage_anchor_for_thread(
    events: &[StoredEvent],
    thread_id: &str,
) -> Option<UsageAnchorSource> {
    latest_usage_anchor_filtered(events, Some(thread_id))
}

fn latest_usage_anchor_filtered(
    events: &[StoredEvent],
    thread_id: Option<&str>,
) -> Option<UsageAnchorSource> {
    for (end_index, event) in events.iter().enumerate().rev() {
        if let (Some(target), Some(event_thread)) = (thread_id, event.thread_id.as_deref())
            && event_thread != target
        {
            continue;
        }
        if event.event_type != "span.model_request_end" {
            continue;
        }
        let Some(tokens) = usage_tokens(&event.data) else {
            continue;
        };
        let Some(start_id) = event
            .data
            .get("model_request_start_id")
            .and_then(Value::as_str)
        else {
            continue;
        };
        if let Some(start_event_index) = events.iter().take(end_index).position(|candidate| {
            thread_id
                .is_none_or(|target| candidate.thread_id.as_deref().is_none_or(|t| t == target))
                && candidate.event_type == "span.model_request_start"
                && candidate.id == start_id
        }) {
            return Some(UsageAnchorSource {
                tokens,
                start_event_index,
            });
        }
    }
    None
}

// `model_usage.input_tokens` is non-cached input; cache read/write tokens are separate.
// Context-window estimation uses the inclusive prompt total (all input components), so
// cached and uncached input are each counted once.
fn usage_tokens(data: &Value) -> Option<u64> {
    if data
        .get("is_error")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return None;
    }
    let usage = data.get("model_usage")?;
    let input = usage.get("input_tokens")?.as_u64()?;
    let output = usage.get("output_tokens")?.as_u64()?;
    let cache_read = usage
        .get("cache_read_input_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let prompt = input
        .checked_add(cache_read)?
        .checked_add(cache_creation_tokens(usage))?;
    if prompt == 0 {
        return None;
    }
    prompt.checked_add(output)
}

fn cache_creation_tokens(usage: &Value) -> u64 {
    if let Some(tokens) = usage
        .get("cache_creation_input_tokens")
        .and_then(Value::as_u64)
    {
        return tokens;
    }
    let Some(nested) = usage.get("cache_creation") else {
        return 0;
    };
    let field = |name: &str| nested.get(name).and_then(Value::as_u64).unwrap_or(0);
    field("ephemeral_5m_input_tokens").saturating_add(field("ephemeral_1h_input_tokens"))
}

/// Context-window table for Claude model ids and families (`*` matches any suffix).
///
/// Ordered most-specific first. The entries cover every model id in the pinned
/// `spec/anthropic/openapi.json` `Model` enum and the pinned `opencode-ai` Anthropic catalog.
const CLAUDE_CONTEXT_WINDOWS: &[(&str, u64)] = &[
    // 5-series families (fable, mythos, opus, sonnet, haiku).
    ("claude-fable-5*", EXTENDED_CLAUDE_CONTEXT_WINDOW),
    ("claude-mythos-*", EXTENDED_CLAUDE_CONTEXT_WINDOW),
    ("claude-opus-5*", EXTENDED_CLAUDE_CONTEXT_WINDOW),
    ("claude-sonnet-5*", EXTENDED_CLAUDE_CONTEXT_WINDOW),
    ("claude-haiku-5*", EXTENDED_CLAUDE_CONTEXT_WINDOW),
    // 4.6-4.8 generations.
    ("claude-opus-4-8*", EXTENDED_CLAUDE_CONTEXT_WINDOW),
    ("claude-opus-4-7*", EXTENDED_CLAUDE_CONTEXT_WINDOW),
    ("claude-opus-4-6*", EXTENDED_CLAUDE_CONTEXT_WINDOW),
    ("claude-sonnet-4-6*", EXTENDED_CLAUDE_CONTEXT_WINDOW),
    // 4.5 generation and earlier 4.x families.
    ("claude-opus-4-5*", KNOWN_CLAUDE_CONTEXT_WINDOW),
    ("claude-sonnet-4-5*", KNOWN_CLAUDE_CONTEXT_WINDOW),
    ("claude-haiku-4-5*", KNOWN_CLAUDE_CONTEXT_WINDOW),
    ("claude-opus-4*", KNOWN_CLAUDE_CONTEXT_WINDOW),
    ("claude-sonnet-4*", KNOWN_CLAUDE_CONTEXT_WINDOW),
    ("claude-haiku-4*", KNOWN_CLAUDE_CONTEXT_WINDOW),
    ("claude-4*", KNOWN_CLAUDE_CONTEXT_WINDOW),
];

fn matches_model_pattern(pattern: &str, model: &str) -> bool {
    pattern
        .strip_suffix('*')
        .map_or(pattern == model, |prefix| model.starts_with(prefix))
}

/// Returns the context window for known model ids and families, or `None` for unknown models.
///
/// The harness never guesses a window for unknown model ids; callers can supply an explicit
/// override through [`crate::driver::HarnessHost::context_window_override`], and resolved
/// routes expose catalog limits through [`crate::provider::ModelProviderRoute::context_window`].
#[must_use]
pub fn known_context_window(wire_model: &str) -> Option<u64> {
    let model = wire_model.trim().to_ascii_lowercase();
    CLAUDE_CONTEXT_WINDOWS
        .iter()
        .find(|(pattern, _)| matches_model_pattern(pattern, &model))
        .map(|(_, window)| *window)
}

/// Fits `requested_max_tokens` inside the model context window.
///
/// Unknown windows pass the request through unchanged. When the remaining room after the
/// prompt and [`OUTPUT_FIT_HEADWAY_TOKENS`] is below [`MIN_FITTED_OUTPUT_TOKENS`], returns
/// [`OutputBudget::ContextOverflow`] instead of sending an over-window request.
#[must_use]
pub fn fit_output_tokens(
    context_window: Option<u64>,
    system: &str,
    tools: &[ToolEntry],
    messages: &[Message],
    requested_max_tokens: Option<u64>,
    anchor: Option<UsageAnchor>,
) -> OutputBudget {
    let Some(window) = context_window.filter(|window| *window > 0) else {
        return OutputBudget::Fit {
            max_tokens: requested_max_tokens,
            prompt_tokens: 0,
            context_window: 0,
        };
    };
    let prompt_tokens = estimate_prompt_tokens(system, tools, messages, anchor);
    fit_output_tokens_for_prompt(Some(window), prompt_tokens, requested_max_tokens)
}

/// Fits `requested_max_tokens` using an already-estimated prompt token count.
pub(crate) fn fit_output_tokens_for_prompt(
    context_window: Option<u64>,
    prompt_tokens: u64,
    requested_max_tokens: Option<u64>,
) -> OutputBudget {
    let Some(window) = context_window.filter(|window| *window > 0) else {
        return OutputBudget::Fit {
            max_tokens: requested_max_tokens,
            prompt_tokens: 0,
            context_window: 0,
        };
    };
    let room = window
        .saturating_sub(prompt_tokens)
        .saturating_sub(OUTPUT_FIT_HEADWAY_TOKENS);
    if room < MIN_FITTED_OUTPUT_TOKENS {
        return OutputBudget::ContextOverflow {
            prompt_tokens,
            context_window: window,
        };
    }
    let assumed = requested_max_tokens.unwrap_or(DEFAULT_OUTPUT_TOKENS);
    let max_tokens = if room >= assumed {
        requested_max_tokens
    } else {
        Some(room)
    };
    OutputBudget::Fit {
        max_tokens,
        prompt_tokens,
        context_window: window,
    }
}

/// Estimates the prompt token count for one projected request.
pub(crate) fn estimate_prompt_tokens(
    system: &str,
    tools: &[ToolEntry],
    messages: &[Message],
    anchor: Option<UsageAnchor>,
) -> u64 {
    if let Some(anchor) = anchor {
        let tail_start = anchor.prefix_message_count.min(messages.len());
        let tail: u64 = messages[tail_start..]
            .iter()
            .map(estimate_message_tokens)
            .sum();
        let tail_count = (messages.len() - tail_start) as u64;
        return anchor
            .tokens
            .saturating_add(with_margin(tail))
            .saturating_add(tail_count.saturating_mul(MESSAGE_FRAMING_TOKENS));
    }
    let mut scratch = Vec::new();
    let framing = estimate_text_tokens(system).saturating_add(
        tools
            .iter()
            .map(|entry| estimate_tool_tokens(entry, &mut scratch))
            .sum::<u64>(),
    );
    let content = framing.saturating_add(messages.iter().map(estimate_message_tokens).sum::<u64>());
    with_margin(content)
        .saturating_add((messages.len() as u64).saturating_mul(MESSAGE_FRAMING_TOKENS))
}

/// Estimates prompt tokens for one system prompt and one single-text user message.
pub(crate) fn estimate_user_text_prompt_tokens(
    system: &str,
    text_bytes: u64,
    text_chars: u64,
) -> u64 {
    let content = estimate_text_tokens(system)
        .saturating_add(estimate_text_tokens_for_counts(text_bytes, text_chars));
    with_margin(content).saturating_add(MESSAGE_FRAMING_TOKENS)
}

fn estimate_tool_tokens(entry: &ToolEntry, scratch: &mut Vec<u8>) -> u64 {
    let ToolEntry::Tool(definition) = entry;
    scratch.clear();
    if serde_json::to_writer(&mut *scratch, &definition.input_schema).is_err() {
        scratch.clear();
    }
    let schema_tokens = std::str::from_utf8(scratch).map_or(0, estimate_text_tokens);
    estimate_text_tokens(&definition.name)
        .saturating_add(estimate_text_tokens(&definition.description))
        .saturating_add(schema_tokens)
}

fn estimate_message_tokens(message: &Message) -> u64 {
    match message {
        Message::System(system) => estimate_text_tokens(&system.content),
        Message::User(user) => user.content.iter().map(estimate_user_part_tokens).sum(),
        Message::Assistant(assistant) => assistant
            .content
            .iter()
            .map(|part| match part {
                AssistantContentPart::Text(text) => estimate_text_tokens(&text.text),
                AssistantContentPart::Reasoning(reasoning) => estimate_text_tokens(&reasoning.text)
                    .saturating_add(
                        reasoning
                            .encrypted
                            .as_deref()
                            .map_or(0, estimate_text_tokens),
                    ),
                AssistantContentPart::ToolCall(call) => estimate_text_tokens(&call.name)
                    .saturating_add(estimate_text_tokens(&call.input.to_string())),
                AssistantContentPart::Other => 0,
            })
            .sum(),
        Message::Tool(tool) => tool
            .content
            .iter()
            .map(|part| {
                let value_tokens = match &part.value {
                    ToolResultValue::Text { text } | ToolResultValue::Error { text } => {
                        estimate_text_tokens(text)
                    }
                    ToolResultValue::Content { content } => {
                        content.iter().map(estimate_user_part_tokens).sum()
                    }
                };
                estimate_text_tokens(&part.id)
                    .saturating_add(estimate_text_tokens(&part.name))
                    .saturating_add(value_tokens)
            })
            .sum(),
    }
}

fn estimate_user_part_tokens(part: &UserContentPart) -> u64 {
    match part {
        UserContentPart::Text(text) => estimate_text_tokens(&text.text),
        UserContentPart::Image(_) => IMAGE_TOKEN_ESTIMATE,
        UserContentPart::Document(_) => DOCUMENT_TOKEN_ESTIMATE,
    }
}

/// Estimates token count for plain text from byte and character length.
///
/// Uses the same conservative heuristic as harness output budgeting so
/// auxiliary callers (for example legacy completions) share one estimator.
/// Pure ASCII text short-circuits the character scan; both paths apply the same heuristic.
#[must_use]
pub fn estimate_text_tokens(text: &str) -> u64 {
    if text.is_ascii() {
        return (text.len() as u64).div_ceil(2);
    }
    let bytes = text.len() as u64;
    let chars = text.chars().count() as u64;
    estimate_text_tokens_for_counts(bytes, chars)
}

/// Applies the text token heuristic to precomputed byte and character counts.
pub(crate) fn estimate_text_tokens_for_counts(bytes: u64, chars: u64) -> u64 {
    bytes.div_ceil(4).max(chars.div_ceil(2))
}

fn with_margin(local_tokens: u64) -> u64 {
    local_tokens.saturating_add(local_tokens.div_ceil(PROMPT_ESTIMATE_MARGIN_DIVISOR))
}
