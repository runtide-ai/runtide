// SPDX-License-Identifier: Apache-2.0

//! Usage-anchor selection with system/tool manifest validation.

use std::collections::HashMap;

use crate::StoredEvent;
use crate::budget::{UsageAnchorSource, latest_usage_anchor_for_thread};
use crate::manifest::{system_sha256, tools_sha256};
use crate::model::ToolEntry;

use super::AttemptState;

/// Selects the newest post-checkpoint usage anchor whose recorded request manifest matches the
/// rendered system prompt and exposed tool catalog.
///
/// A mismatched or missing manifest discards the anchor so budgeting falls back to the full local
/// prompt estimate instead of under-counting a changed prompt. Anchors that started before the
/// checkpoint floor are also discarded because their usage counted the summarized prefix.
pub(super) fn select_usage_anchor(
    slice: &[StoredEvent],
    thread_id: &str,
    attempts: &HashMap<String, AttemptState>,
    anchor_floor_seq: Option<i64>,
    system: &str,
    tools: &[ToolEntry],
) -> Option<UsageAnchorSource> {
    let source = latest_usage_anchor_for_thread(slice, thread_id)?;
    if let Some(floor) = anchor_floor_seq {
        let post_checkpoint = slice
            .get(source.start_event_index)
            .is_some_and(|event| event.seq > floor);
        if !post_checkpoint {
            return None;
        }
    }
    let start_event = slice.get(source.start_event_index)?;
    let manifest = attempts.get(&start_event.id)?.manifest.as_ref()?;
    let current_system = system_sha256(system);
    let current_tools = tools_sha256(tools);
    if !manifest.matches(&current_system, tools.len(), &current_tools) {
        return None;
    }
    Some(source)
}
