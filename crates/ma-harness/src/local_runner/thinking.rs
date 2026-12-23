// SPDX-License-Identifier: Apache-2.0

//! Canonical `runtide.thinking` drafts for the embedded local runner.

use crate::EventDraft;
use crate::driver::{DriverStepOutput, HarnessHost};
use crate::events;
use crate::local_runner::InMemoryHost;
use crate::thinking::{ThinkingContentPolicy, truncate_utf8_bytes};

use super::runner::apply_event_id;

/// Appends canonical extension event drafts from completed readable blocks.
///
/// The attempt's policy snapshot gates emission, and text is re-bounded on a
/// copy without mutating the driver output.
pub(super) fn append_drafts(
    drafts: &mut Vec<EventDraft>,
    step: &DriverStepOutput,
    host: &InMemoryHost,
    ts: &str,
) {
    let policy: ThinkingContentPolicy = host.thinking_content_policy();
    if !policy.enabled {
        return;
    }
    for block in &step.thinking_blocks {
        let (text, cut) = truncate_utf8_bytes(&block.text, policy.max_bytes);
        if text.is_empty() {
            continue;
        }
        let mut draft = events::runtide_thinking(text, block.truncated || cut, ts);
        apply_event_id(&mut draft, &block.event_id);
        drafts.push(draft);
    }
}
