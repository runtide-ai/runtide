// SPDX-License-Identifier: Apache-2.0

//! Budget-aware summarization request construction and transcript chunking.

use crate::budget::{OUTPUT_FIT_HEADWAY_TOKENS, OutputBudget, fit_output_tokens};
use crate::model::{Message, ModelUsage};
use crate::provider::{CacheBreakpoints, ModelRequest};

use super::transcript::escape_boundary_tags;
use super::{COMPACTION_SYSTEM_PROMPT, CompactionPlan};

/// Maximum output cap requested from summarization model calls.
pub const COMPACTION_MAX_OUTPUT_TOKENS: u64 = 4096;
/// Minimum output cap for small context windows.
const COMPACTION_MIN_OUTPUT_TOKENS: u64 = 256;
/// Conservative window used to bound summary input when the model window is unknown.
const DEFAULT_COMPACTION_WINDOW_TOKENS: u64 = 64 * 1024;

/// Returns the summarization output cap for a context window.
///
/// Known windows reserve at most a quarter of the window (clamped to the configured limits) so
/// the summary request itself leaves input room. Unknown windows use the standard cap.
#[must_use]
pub fn compaction_max_output_tokens(context_window: Option<u64>) -> u64 {
    match context_window.filter(|window| *window > 0) {
        Some(window) => window
            .saturating_div(4)
            .clamp(COMPACTION_MIN_OUTPUT_TOKENS, COMPACTION_MAX_OUTPUT_TOKENS),
        None => COMPACTION_MAX_OUTPUT_TOKENS,
    }
}

/// Returns the effective window used to bound summarization requests.
#[must_use]
pub(super) fn compaction_window(context_window: Option<u64>) -> u64 {
    context_window
        .filter(|window| *window > 0)
        .unwrap_or(DEFAULT_COMPACTION_WINDOW_TOKENS)
}

/// Builds the summarization model request for a plan using the default output cap.
#[must_use]
pub fn build_compaction_request(plan: &CompactionPlan, session_id: &str) -> ModelRequest {
    build_compaction_request_for(
        plan.previous_summary.as_deref(),
        &plan.transcript,
        session_id,
        COMPACTION_MAX_OUTPUT_TOKENS,
    )
}

/// Builds one summarization request over a transcript chunk and prior summary.
#[must_use]
pub(super) fn build_compaction_request_for(
    previous_summary: Option<&str>,
    transcript: &str,
    session_id: &str,
    max_tokens: u64,
) -> ModelRequest {
    let mut content = String::new();
    if let Some(previous) = previous_summary {
        content.push_str("<previous-summary>\n");
        content.push_str(&escape_boundary_tags(previous));
        content.push_str("\n</previous-summary>\n\n");
    }
    content.push_str(
        "Update the structured handoff summary using the conversation below. \
         Respond with the summary text only.\n\n<conversation>\n",
    );
    content.push_str(transcript);
    content.push_str("\n</conversation>");
    ModelRequest {
        system: COMPACTION_SYSTEM_PROMPT.to_owned(),
        messages: vec![Message::user(content)],
        tools: Vec::new(),
        max_tokens: Some(max_tokens),
        session_id: Some(session_id.to_owned()),
        cache: CacheBreakpoints::default(),
    }
}

/// Returns whether a summarization request over `candidate` fits `window`.
///
/// Bounds the prompt plus the requested output cap (and generation headroom) against the
/// window, using the running prior summary so later chunks shrink after the summary grows.
#[must_use]
pub(super) fn chunk_fits(
    previous_summary: Option<&str>,
    candidate: &str,
    session_id: &str,
    window: u64,
    max_tokens: u64,
) -> bool {
    let request = build_compaction_request_for(previous_summary, candidate, session_id, max_tokens);
    let Some(requested) = request.max_tokens else {
        return true;
    };
    match fit_output_tokens(
        Some(window),
        &request.system,
        &request.tools,
        &request.messages,
        Some(requested),
        None,
    ) {
        OutputBudget::Fit {
            prompt_tokens,
            context_window,
            ..
        } => {
            prompt_tokens
                .saturating_add(requested)
                .saturating_add(OUTPUT_FIT_HEADWAY_TOKENS)
                <= context_window
        }
        OutputBudget::ContextOverflow { .. } => false,
    }
}

/// Finds the largest UTF-8 prefix of `text` whose summarization request fits.
#[must_use]
pub(super) fn largest_fitting_prefix(text: &str, fits: &impl Fn(&str) -> bool) -> Option<usize> {
    let first_len = text.chars().next()?.len_utf8();
    if !fits(&text[..first_len]) {
        return None;
    }
    let mut best = first_len;
    let mut high = text.len();
    while best < high {
        let mid = best + (high - best).div_ceil(2);
        let prefix = crate::truncation::utf8_prefix(text, mid);
        let end = prefix.len();
        if end > best && fits(prefix) {
            best = end;
        } else if end <= best {
            let next_end = best + text[best..].chars().next().map_or(0, char::len_utf8);
            if next_end <= high && next_end > best && fits(&text[..next_end]) {
                best = next_end;
            } else {
                high = best;
            }
        } else {
            high = end.saturating_sub(1);
        }
    }
    Some(best)
}

/// Adds `part` usage into `total`, saturating each token counter.
pub(super) fn merge_usage(total: &mut ModelUsage, part: &ModelUsage) {
    fn add(total: &mut Option<u64>, part: Option<u64>) {
        if let Some(value) = part {
            *total = Some(total.unwrap_or(0).saturating_add(value));
        }
    }
    add(&mut total.input_tokens, part.input_tokens);
    add(&mut total.output_tokens, part.output_tokens);
    add(
        &mut total.cache_read_input_tokens,
        part.cache_read_input_tokens,
    );
    add(
        &mut total.cache_write_input_tokens,
        part.cache_write_input_tokens,
    );
}
