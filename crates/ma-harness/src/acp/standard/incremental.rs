// SPDX-License-Identifier: Apache-2.0

//! Incremental prompt rendering for persistent ACP session reuse.

use agent_client_protocol_schema::v1::{ContentBlock, TextContent};

use crate::driver::DriverStepInput;

/// Renders the trailing user-message delta for reusing a persistent ACP session.
///
/// Returns `None` when the trailing event run is empty or is not purely `user.message`
/// events; callers then fall back to full stateless replay on a fresh ACP session.
#[must_use]
pub fn render_acp_incremental_prompt(input: &DriverStepInput) -> Option<Vec<ContentBlock>> {
    let mut blocks = Vec::new();
    for event in input.events.iter().rev() {
        if event.event_type != "user.message" {
            break;
        }
        let text = crate::events::user_message_texts(&event.data).concat();
        if !text.is_empty() {
            blocks.push(ContentBlock::Text(TextContent::new(text)));
        }
    }
    if blocks.is_empty() {
        return None;
    }
    blocks.reverse();
    Some(blocks)
}
