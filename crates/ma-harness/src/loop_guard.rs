// SPDX-License-Identifier: Apache-2.0

//! Runaway tool-loop detection over committed canonical session events.

mod events;

use std::collections::HashMap;

use self::events::ToolCall;
use crate::StoredEvent;

/// Loop guard thresholds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoopGuardConfig {
    /// Consecutive identical tool calls that trigger a corrective hint.
    pub repeat_soft: usize,
    /// Consecutive identical tool calls that stop the step.
    pub repeat_hard: usize,
    /// Consecutive all-error tool rounds that trigger a corrective hint.
    pub error_rounds_soft: usize,
    /// Consecutive all-error tool rounds that stop the step.
    pub error_rounds_hard: usize,
}

impl Default for LoopGuardConfig {
    fn default() -> Self {
        Self {
            repeat_soft: 3,
            repeat_hard: 5,
            error_rounds_soft: 5,
            error_rounds_hard: 7,
        }
    }
}

/// Decision returned by [`evaluate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoopGuardDecision {
    /// No runaway pattern detected.
    Allow,
    /// Inject a corrective hint at the end of the projected context.
    Soft {
        /// Deterministic description of the detected pattern.
        reason: String,
    },
    /// Stop the step terminally before starting another model attempt.
    Stop {
        /// Deterministic description of the detected pattern.
        reason: String,
    },
}

impl LoopGuardDecision {
    /// Returns the corrective hint appended to the projected context for soft hits.
    #[must_use]
    pub fn hint(&self) -> Option<String> {
        match self {
            Self::Soft { reason } => Some(format!(
                "Loop guard: {reason}. Change your approach instead of repeating the same tool call or failing command."
            )),
            _ => None,
        }
    }
}

fn streaks<'a>(
    rounds: &'a [Vec<ToolCall>],
    results: &HashMap<String, bool>,
) -> (usize, Option<&'a str>, usize) {
    let mut last_signature: Option<&str> = None;
    let mut last_name: Option<&str> = None;
    let mut repeat_streak = 0usize;
    let mut error_streak = 0usize;
    for round in rounds {
        if round.is_empty() {
            error_streak = 0;
            repeat_streak = 0;
            last_signature = None;
            last_name = None;
            continue;
        }
        if round
            .iter()
            .all(|call| results.get(&call.id) == Some(&true))
        {
            error_streak += 1;
        } else {
            error_streak = 0;
        }
        for call in round {
            if last_signature == Some(call.signature.as_str()) {
                repeat_streak += 1;
            } else {
                repeat_streak = 1;
                last_signature = Some(&call.signature);
                last_name = Some(&call.name);
            }
        }
    }
    (repeat_streak, last_name, error_streak)
}

/// Evaluates the trailing tool-call history across all threads.
#[must_use]
pub fn evaluate(events: &[StoredEvent], config: &LoopGuardConfig) -> LoopGuardDecision {
    evaluate_scoped(events, None, config)
}

/// Evaluates the trailing tool-call history for one thread, ignoring foreign threads.
#[must_use]
pub fn evaluate_for_thread(
    events: &[StoredEvent],
    thread_id: &str,
    config: &LoopGuardConfig,
) -> LoopGuardDecision {
    evaluate_scoped(events, Some(thread_id), config)
}

fn evaluate_scoped(
    events: &[StoredEvent],
    thread_id: Option<&str>,
    config: &LoopGuardConfig,
) -> LoopGuardDecision {
    let repeat_soft = config.repeat_soft.max(1);
    let repeat_hard = config.repeat_hard.max(repeat_soft);
    let error_soft = config.error_rounds_soft.max(1);
    let error_hard = config.error_rounds_hard.max(error_soft);
    let trailing_rounds = repeat_hard.max(error_hard);
    let (rounds, results) = events::collect(events, thread_id, trailing_rounds);
    let (repeat_streak, last_name, error_streak) = streaks(&rounds, &results);
    let repeat_reason = || {
        format!(
            "repeated identical tool call {} {repeat_streak} times in a row",
            last_name.unwrap_or("tool")
        )
    };
    let error_reason = || format!("{error_streak} consecutive tool rounds failed with no progress");
    if repeat_streak >= repeat_hard {
        return LoopGuardDecision::Stop {
            reason: repeat_reason(),
        };
    }
    if error_streak >= error_hard {
        return LoopGuardDecision::Stop {
            reason: error_reason(),
        };
    }
    if repeat_streak >= repeat_soft {
        return LoopGuardDecision::Soft {
            reason: repeat_reason(),
        };
    }
    if error_streak >= error_soft {
        return LoopGuardDecision::Soft {
            reason: error_reason(),
        };
    }
    LoopGuardDecision::Allow
}
