// SPDX-License-Identifier: Apache-2.0

//! Compaction trigger and checkpoint types for the harness driver contract.

use crate::model::ModelUsage;

/// Why context compaction was triggered for a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionTrigger {
    /// Pre-step output budgeting crossed the compaction threshold.
    Threshold,
    /// The provider rejected the request with a context-overflow failure.
    ContextOverflow,
}

impl CompactionTrigger {
    /// Stable wire/checkpoint identifier.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Threshold => "threshold",
            Self::ContextOverflow => "context_overflow",
        }
    }
}

/// Completed context compaction checkpoint handed to [`crate::driver::HarnessHost::commit_compaction`].
#[derive(Debug, Clone)]
pub struct DriverCompaction {
    /// Structured Markdown summary replacing earlier context in future projections.
    pub summary: String,
    /// Sequence of the last canonical event covered by `summary`.
    pub boundary_seq: i64,
    /// Id of the last covered event, when available.
    pub boundary_event_id: Option<String>,
    /// Estimated prompt tokens before compaction.
    pub tokens_before: u64,
    /// Reason compaction ran.
    pub trigger: CompactionTrigger,
    /// Provider id for the compaction model call.
    pub provider_id: String,
    /// Wire model id for the compaction model call.
    pub wire_model: String,
    /// Token usage reported by the compaction model call.
    pub usage: ModelUsage,
}
