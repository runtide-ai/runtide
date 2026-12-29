// SPDX-License-Identifier: Apache-2.0

//! Layered context compaction: budget trigger, safe transcript, summary request, and model call.
//!
//! Compaction never mutates canonical session events. It produces a structured Markdown summary
//! and a complete-turn boundary that the host persists as an append-only checkpoint event
//! (ADR 0039).

mod request;
mod transcript;

use std::sync::Arc;
use std::time::Duration;

use crate::StoredEvent;
use crate::budget::{OutputBudget, estimate_prompt_tokens, fit_output_tokens_for_prompt};
use crate::context::{CompactionCheckpoint, ModelContext, latest_compaction_checkpoint};
use crate::driver::{CompactionTrigger, DriverError, HarnessHost};
use crate::model::{
    AssistantMessage, FinishDetails, FinishReason, ModelStreamEvent, ModelUsage, TextDeltaEvent,
    TextEndEvent, TextStartEvent,
};
use crate::provider::{ModelProviderRoute, ModelRequest, ProviderFailure};

pub use self::request::{
    COMPACTION_MAX_OUTPUT_TOKENS, build_compaction_request, compaction_max_output_tokens,
};
pub use self::transcript::{
    escape_boundary_tags, is_complete_turn_boundary, latest_safe_boundary, serialize_transcript,
};

use self::request::{
    ChunkBudget, build_compaction_request_for, compaction_window, largest_fitting_prefix,
    merge_usage,
};

/// Proactive compaction threshold as a percentage of the context window.
pub const COMPACTION_TRIGGER_PERCENT: u64 = 80;
/// Maximum bytes of each summarized tool result sent to the summarizer (~2 KiB).
pub const COMPACTED_TOOL_RESULT_MAX_BYTES: usize = 2 * 1024;
/// Maximum bytes of each summarized tool-call input sent to the summarizer (~2 KiB).
pub const COMPACTED_TOOL_INPUT_MAX_BYTES: usize = 2 * 1024;
/// Poll interval for interrupt and lease checks while summarizing.
const COMPACTION_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// System prompt for structured handoff summaries.
pub const COMPACTION_SYSTEM_PROMPT: &str = "\
You summarize earlier conversation context for another model that must continue the work. \
The earlier messages will be replaced by your summary, so anything you omit may be lost. \
Do not call any tools. Respond with the summary text only.

Use EXACTLY this Markdown structure (omit empty sections):

## Goal
[What the user is trying to accomplish]

## Constraints & Preferences
- [Constraints, requirements, or preferences mentioned]

## Progress
### Done
- [Completed work]
### In Progress
- [Current work]
### Blocked
- [Blockers]

## Key Decisions
- **[Decision]**: [Brief rationale]

## Next Steps
1. [Ordered next actions]

Preserve exact file paths, function names, tool names, and error messages. Build on any
previous summary instead of duplicating it.";

/// A planned compaction: complete-turn boundary plus serialized prefix transcript.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionPlan {
    /// Sequence of the last canonical event covered by the summary.
    pub boundary_seq: i64,
    /// Id of the last covered event, when available.
    pub boundary_event_id: Option<String>,
    /// Previous checkpoint summary, if any, for cumulative updates.
    pub previous_summary: Option<String>,
    /// Escaped transcript of events being summarized.
    pub transcript: String,
    /// Estimated prompt tokens before compaction.
    pub tokens_before: u64,
    /// Reason compaction was triggered.
    pub trigger: CompactionTrigger,
}

/// Result of attempting a compaction model call.
#[derive(Debug)]
pub enum CompactionRun {
    /// Summary produced successfully.
    Summarized {
        /// Structured Markdown summary text.
        summary: String,
        /// Usage reported by the summarization call.
        usage: ModelUsage,
        /// Boundary and transcript plan used.
        plan: CompactionPlan,
    },
    /// No safe complete-turn boundary exists to summarize.
    NotApplicable,
    /// Interrupt arrived before the summary completed.
    Interrupted,
    /// The summarization call failed or produced an unusable summary.
    Failed(ProviderFailure),
}

/// Returns estimated prompt tokens when projection crosses the compaction trigger.
///
/// Uses `output-budget`: either the output fit reports context overflow or the prompt reaches
/// [`COMPACTION_TRIGGER_PERCENT`] of a known window. Unknown windows return `None`; providers
/// still trigger fallback compaction through `ContextOverflow`.
#[must_use]
pub fn compaction_pressure(context_window: Option<u64>, context: &ModelContext) -> Option<u64> {
    context_window.filter(|window| *window > 0)?;
    let prompt_tokens = estimate_prompt_tokens(
        &context.system,
        &context.tools.tools,
        &context.messages,
        context.usage_anchor,
    );
    compaction_pressure_for_prompt(context_window, prompt_tokens)
}

/// Returns estimated prompt tokens when an already-estimated prompt crosses the trigger.
pub(crate) fn compaction_pressure_for_prompt(
    context_window: Option<u64>,
    prompt_tokens: u64,
) -> Option<u64> {
    let window = context_window.filter(|window| *window > 0)?;
    match fit_output_tokens_for_prompt(Some(window), prompt_tokens, None) {
        OutputBudget::ContextOverflow { prompt_tokens, .. } => Some(prompt_tokens),
        OutputBudget::Fit {
            prompt_tokens,
            context_window,
            ..
        } => {
            if prompt_tokens.saturating_mul(100)
                >= context_window.saturating_mul(COMPACTION_TRIGGER_PERCENT)
            {
                Some(prompt_tokens)
            } else {
                None
            }
        }
    }
}

/// Plans compaction over the effective events after the latest checkpoint.
///
/// Keeps the newest complete turn verbatim and summarizes everything before it. Returns `None`
/// when there is no safe boundary or nothing to summarize.
#[must_use]
pub fn plan_compaction(
    events: &[StoredEvent],
    thread_id: &str,
    tokens_before: u64,
    trigger: CompactionTrigger,
) -> Option<CompactionPlan> {
    let checkpoint = latest_compaction_checkpoint(events, thread_id);
    let after_seq = checkpoint
        .as_ref()
        .map_or(0, |checkpoint| checkpoint.boundary_seq);
    let effective = transcript::effective_events(events, thread_id, after_seq);
    let split = latest_safe_boundary(&effective)?;
    let prefix = &effective[..split];
    let transcript = serialize_transcript(prefix);
    if transcript.trim().is_empty() {
        return None;
    }
    let last = prefix.last()?;
    Some(CompactionPlan {
        boundary_seq: last.seq,
        boundary_event_id: Some(last.id.clone()),
        previous_summary: checkpoint.map(|checkpoint| checkpoint.summary),
        transcript,
        tokens_before,
        trigger,
    })
}

/// Runs trigger planning, the summarization model call(s), and validation in one operation.
///
/// Long prefixes are split into window-bounded transcript chunks and summarized sequentially,
/// carrying the prior summary forward. Usage from all calls is aggregated into one result. The
/// caller persists the returned summary via [`HarnessHost::commit_compaction`] and updates its
/// projection; canonical events are never modified.
#[allow(clippy::too_many_arguments)]
pub async fn run_compaction(
    host: &dyn HarnessHost,
    route: &dyn ModelProviderRoute,
    events: &[StoredEvent],
    thread_id: &str,
    session_id: &str,
    trigger: CompactionTrigger,
    tokens_before: u64,
    timeout: Duration,
) -> Result<CompactionRun, DriverError> {
    let Some(plan) = plan_compaction(events, thread_id, tokens_before, trigger) else {
        return Ok(CompactionRun::NotApplicable);
    };
    let context_window = host
        .context_window_override(route.provider_id(), route.wire_model())
        .or_else(|| route.context_window())
        .or_else(|| crate::budget::known_context_window(route.wire_model()));
    let max_tokens = compaction_max_output_tokens(context_window);
    let window = compaction_window(context_window);
    let call = summarize_chunks(host, route, &plan, session_id, window, max_tokens);
    let outcome = match tokio::time::timeout(timeout, call).await {
        Ok(result) => result?,
        Err(_) => Err(ProviderFailure {
            message: "context compaction request timed out".to_owned(),
            retryable: false,
            retry_after: None,
            error_type: "model_request_failed_error".to_owned(),
            context_overflow: false,
        }),
    };
    match outcome {
        Ok(Some((summary, usage))) => Ok(CompactionRun::Summarized {
            summary,
            usage,
            plan,
        }),
        Ok(None) => Ok(CompactionRun::Interrupted),
        Err(failure) => Ok(CompactionRun::Failed(failure)),
    }
}

async fn summarize_chunks(
    host: &dyn HarnessHost,
    route: &dyn ModelProviderRoute,
    plan: &CompactionPlan,
    session_id: &str,
    window: u64,
    max_tokens: u64,
) -> Result<Result<Option<(String, ModelUsage)>, ProviderFailure>, DriverError> {
    let mut previous = plan.previous_summary.clone();
    let mut total_usage = ModelUsage::default();
    let mut final_summary = None;
    let mut remaining = plan.transcript.as_str();
    while !remaining.is_empty() {
        let budget = ChunkBudget::new(previous.as_deref(), window, max_tokens);
        let fits = |candidate: &str| budget.fits(candidate);
        let end = if fits(remaining) {
            remaining.len()
        } else {
            let Some(end) = largest_fitting_prefix(remaining, &fits) else {
                return Ok(Err(ProviderFailure {
                    message: "context window too small to fit context compaction input".to_owned(),
                    retryable: false,
                    retry_after: None,
                    error_type: "model_request_failed_error".to_owned(),
                    context_overflow: true,
                }));
            };
            end
        };
        let chunk = &remaining[..end];
        let request = Arc::new(build_compaction_request_for(
            previous.as_deref(),
            chunk,
            session_id,
            max_tokens,
        ));
        match stream_summary(host, route, request).await? {
            Ok(Some((summary, usage))) => {
                merge_usage(&mut total_usage, &usage);
                previous = Some(summary.clone());
                final_summary = Some(summary);
            }
            Ok(None) => return Ok(Ok(None)),
            Err(failure) => return Ok(Err(failure)),
        }
        remaining = remaining[end..].trim_start_matches('\n');
    }
    match final_summary {
        Some(summary) => Ok(Ok(Some((summary, total_usage)))),
        None => Ok(Err(ProviderFailure {
            message: "context compaction produced no chunks".to_owned(),
            retryable: false,
            retry_after: None,
            error_type: "model_request_failed_error".to_owned(),
            context_overflow: false,
        })),
    }
}

/// Builds the checkpoint override for projection after a successful compaction.
#[must_use]
pub fn checkpoint_for(plan: &CompactionPlan, summary: &str) -> CompactionCheckpoint {
    CompactionCheckpoint {
        summary: summary.to_owned(),
        boundary_seq: plan.boundary_seq,
    }
}

#[derive(Default)]
struct SummaryAccumulator {
    blocks: Vec<(String, String)>,
    usage: Option<ModelUsage>,
    finish: Option<FinishDetails>,
    message: Option<AssistantMessage>,
}

impl SummaryAccumulator {
    fn apply(&mut self, event: ModelStreamEvent) {
        match event {
            ModelStreamEvent::TextStart(TextStartEvent { id, .. }) => {
                self.blocks.push((id, String::new()));
            }
            ModelStreamEvent::TextDelta(TextDeltaEvent { id, text, .. }) => {
                let slot = self.slot(&id);
                if let Some((_, value)) = self.blocks.get_mut(slot) {
                    value.push_str(&text);
                }
            }
            ModelStreamEvent::TextEnd(TextEndEvent {
                id,
                text: Some(text),
                ..
            }) => {
                let slot = self.slot(&id);
                if let Some((_, value)) = self.blocks.get_mut(slot) {
                    *value = text;
                }
            }
            ModelStreamEvent::StepFinish(ev) => {
                if ev.usage.is_some() {
                    self.usage = ev.usage;
                }
            }
            ModelStreamEvent::Finish(ev) => {
                if ev.usage.is_some() {
                    self.usage = ev.usage;
                }
                if ev.message.is_some() {
                    self.message = ev.message;
                }
                self.finish = Some(ev.finish);
            }
            _ => {}
        }
    }

    fn slot(&mut self, id: &str) -> usize {
        if let Some(index) = self.blocks.iter().position(|(block_id, _)| block_id == id) {
            return index;
        }
        self.blocks.push((id.to_owned(), String::new()));
        self.blocks.len() - 1
    }

    fn finish(self) -> Result<(String, ModelUsage), ProviderFailure> {
        let Some(finish) = self.finish else {
            return Err(ProviderFailure {
                message: "context compaction stream ended without terminal finish event".to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            });
        };
        if finish.reason == FinishReason::Length {
            return Err(ProviderFailure {
                message: "context compaction summary ended incomplete (output length limit)"
                    .to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            });
        }
        let mut text = self
            .blocks
            .into_iter()
            .map(|(_, text)| text)
            .collect::<Vec<_>>()
            .join("");
        if text.trim().is_empty()
            && let Some(message) = &self.message
        {
            text = message.text();
        }
        let summary = text.trim();
        if summary.is_empty() {
            return Err(ProviderFailure {
                message: "context compaction returned an empty summary".to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            });
        }
        Ok((summary.to_owned(), self.usage.unwrap_or_default()))
    }
}

async fn stream_summary(
    host: &dyn HarnessHost,
    route: &dyn ModelProviderRoute,
    request: Arc<ModelRequest>,
) -> Result<Result<Option<(String, ModelUsage)>, ProviderFailure>, DriverError> {
    let mut interrupt_check = tokio::time::interval(COMPACTION_POLL_INTERVAL);
    interrupt_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interrupt_check.tick().await;
    let mut lease_renew = tokio::time::interval(host.lease_renew_interval());
    lease_renew.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    lease_renew.tick().await;

    let mut stream = {
        let connect = route.stream(request);
        tokio::pin!(connect);
        loop {
            tokio::select! {
                result = &mut connect => match result {
                    Ok(stream) => break stream,
                    Err(failure) => return Ok(Err(failure)),
                },
                _ = interrupt_check.tick() => {
                    if host.check_interrupt().await? {
                        return Ok(Ok(None));
                    }
                }
                _ = lease_renew.tick() => {
                    if !host.renew_lease().await? {
                        return Err(DriverError::LeaseLost {
                            stage: "while connecting compaction request",
                            usage: None,
                        });
                    }
                }
            }
        }
    };

    let mut accumulator = SummaryAccumulator::default();
    loop {
        let next = tokio::select! {
            item = stream.next() => item,
            _ = interrupt_check.tick() => {
                if host.check_interrupt().await? {
                    return Ok(Ok(None));
                }
                continue;
            }
            _ = lease_renew.tick() => {
                if !host.renew_lease().await? {
                    return Err(DriverError::LeaseLost {
                        stage: "while summarizing context",
                        usage: None,
                    });
                }
                continue;
            }
        };
        let Some(item) = next else {
            break;
        };
        match item {
            Ok(event) => accumulator.apply(event),
            Err(failure) => return Ok(Err(failure)),
        }
    }
    match accumulator.finish() {
        Ok((summary, usage)) => Ok(Ok(Some((summary, usage)))),
        Err(failure) => Ok(Err(failure)),
    }
}
