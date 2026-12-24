// SPDX-License-Identifier: Apache-2.0

//! Deterministic re-injection of task-critical context after a compaction checkpoint.

use std::collections::HashMap;

use crate::StoredEvent;
use crate::media::ResolvedMediaFile;
use crate::model::Message;
use crate::outcome::{find_active_outcome, render_outcome_message};

use super::CompactionCheckpoint;
use super::projection::user_content;

fn visible_in_thread(event: &StoredEvent, thread_id: &str) -> bool {
    event
        .thread_id
        .as_deref()
        .is_none_or(|thread| thread == thread_id)
}

/// Re-injects the active primary-thread outcome definition and any child-thread delegated task
/// prompt that the checkpoint boundary summarized.
///
/// Only events at or before the checkpoint boundary are re-injected; content still present in the
/// kept suffix is never duplicated. Active-outcome derivation filters definitions that were
/// superseded by a later user message, interrupted, or already evaluated to a terminal verdict.
pub(super) fn reinject_checkpoint_context(
    messages: &mut Vec<Message>,
    events: &[StoredEvent],
    thread_id: &str,
    checkpoint: &CompactionCheckpoint,
    resolved_files: &HashMap<String, ResolvedMediaFile>,
) {
    if let Some(outcome) = find_active_outcome(events, thread_id)
        && let Some(event) = events.iter().find(|event| event.id == outcome.event_id)
        && event.seq <= checkpoint.boundary_seq
        && visible_in_thread(event, thread_id)
        && let Some(text) = render_outcome_message(&event.data)
    {
        messages.push(Message::user(text));
    }
    let delegation = events.iter().rev().find(|event| {
        event.seq <= checkpoint.boundary_seq
            && visible_in_thread(event, thread_id)
            && event.event_type == "agent.thread_message_received"
            && event.data.get("from_agent_name").is_none()
    });
    if let Some(event) = delegation {
        let content = user_content(event.data.get("content"), resolved_files);
        if !content.is_empty() {
            messages.push(Message::user_parts(content));
        }
    }
}
