// SPDX-License-Identifier: Apache-2.0

//! Budget-aware summarization request construction and transcript chunking.

use crate::budget::{
    OUTPUT_FIT_HEADWAY_TOKENS, OutputBudget, estimate_user_text_prompt_tokens,
    fit_output_tokens_for_prompt,
};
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

const COMPACTION_PROMPT_PREFIX: &str = "Update the structured handoff summary using the conversation below. \
     Respond with the summary text only.\n\n<conversation>\n";
const COMPACTION_PROMPT_SUFFIX: &str = "\n</conversation>";

fn content_prefix(previous_summary: Option<&str>) -> String {
    let mut prefix = String::new();
    if let Some(previous) = previous_summary {
        prefix.push_str("<previous-summary>\n");
        prefix.push_str(&escape_boundary_tags(previous));
        prefix.push_str("\n</previous-summary>\n\n");
    }
    prefix.push_str(COMPACTION_PROMPT_PREFIX);
    prefix
}

fn char_count(text: &str) -> u64 {
    if text.is_ascii() {
        text.len() as u64
    } else {
        text.chars().count() as u64
    }
}

/// Precomputed compaction request overhead for repeated chunk-fit probes.
pub(super) struct ChunkBudget {
    window: u64,
    max_tokens: u64,
    prefix_bytes: u64,
    prefix_chars: u64,
    suffix_bytes: u64,
    suffix_chars: u64,
}

impl ChunkBudget {
    pub(super) fn new(previous_summary: Option<&str>, window: u64, max_tokens: u64) -> Self {
        let prefix = content_prefix(previous_summary);
        Self {
            window,
            max_tokens,
            prefix_bytes: prefix.len() as u64,
            prefix_chars: char_count(&prefix),
            suffix_bytes: COMPACTION_PROMPT_SUFFIX.len() as u64,
            suffix_chars: char_count(COMPACTION_PROMPT_SUFFIX),
        }
    }

    /// Returns whether a summarization request over `candidate` fits `window`.
    pub(super) fn fits(&self, candidate: &str) -> bool {
        let bytes = self
            .prefix_bytes
            .saturating_add(candidate.len() as u64)
            .saturating_add(self.suffix_bytes);
        let chars = self
            .prefix_chars
            .saturating_add(char_count(candidate))
            .saturating_add(self.suffix_chars);
        let prompt_tokens =
            estimate_user_text_prompt_tokens(COMPACTION_SYSTEM_PROMPT, bytes, chars);
        match fit_output_tokens_for_prompt(Some(self.window), prompt_tokens, Some(self.max_tokens))
        {
            OutputBudget::Fit {
                prompt_tokens,
                context_window,
                ..
            } => {
                prompt_tokens
                    .saturating_add(self.max_tokens)
                    .saturating_add(OUTPUT_FIT_HEADWAY_TOKENS)
                    <= context_window
            }
            OutputBudget::ContextOverflow { .. } => false,
        }
    }
}

/// Builds one summarization request over a transcript chunk and prior summary.
#[must_use]
pub(super) fn build_compaction_request_for(
    previous_summary: Option<&str>,
    transcript: &str,
    session_id: &str,
    max_tokens: u64,
) -> ModelRequest {
    let mut content = content_prefix(previous_summary);
    content.push_str(transcript);
    content.push_str(COMPACTION_PROMPT_SUFFIX);
    ModelRequest {
        system: COMPACTION_SYSTEM_PROMPT.to_owned(),
        messages: vec![Message::user(content)],
        tools: Vec::new(),
        max_tokens: Some(max_tokens),
        session_id: Some(session_id.to_owned()),
        cache: CacheBreakpoints::default(),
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
