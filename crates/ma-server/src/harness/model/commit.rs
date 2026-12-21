// SPDX-License-Identifier: Apache-2.0

//! Model output commit model and event/attempt helpers.

use std::collections::HashMap;

use ma_harness::events;
use ma_harness::policy::ToolCatalog;
use ma_harness::provider::ModelOutput;
use ma_store::harness::{HarnessAttemptWrite, HarnessLease};
use ma_store::sessions::NewSessionEvent;
use serde_json::{Value, json};

use crate::harness::mcp_exposure::McpThreadExposure;
use crate::harness::subagent::ThreadContext;
use crate::harness::support::{apply_event_id, new_event};

pub(in crate::harness) struct ModelOutputCommit<'a> {
    pub(super) lease: &'a HarnessLease,
    pub(super) ctx: &'a ThreadContext,
    pub(super) tools: &'a ToolCatalog,
    pub(super) provider_id: &'a str,
    pub(super) wire_model: &'a str,
    pub(super) start_id: &'a str,
    pub(super) attempt_id: &'a str,
    pub(super) manifest: &'a Value,
    pub(super) output: ModelOutput,
    pub(super) thinking_event_id: Option<String>,
    pub(super) message_event_id: Option<String>,
    pub(super) invalid_tool_inputs: &'a HashMap<String, String>,
    pub(super) mcp_exposure: Option<&'a McpThreadExposure>,
}

pub(super) fn output_events(
    output: &ModelOutput,
    thinking_event_id: Option<&str>,
    message_event_id: Option<&str>,
    ts: &str,
) -> Vec<NewSessionEvent> {
    let mut evs = Vec::new();
    if output.has_reasoning {
        let mut draft = events::agent_thinking(ts);
        apply_event_id(&mut draft, thinking_event_id);
        evs.push(new_event(draft));
    }
    if !output.texts.is_empty() {
        let mut draft = events::agent_message(&output.texts, ts);
        apply_event_id(&mut draft, message_event_id);
        evs.push(new_event(draft));
    }
    evs
}

pub(super) fn completed_attempt(
    commit: &ModelOutputCommit<'_>,
    usage_value: Value,
) -> HarnessAttemptWrite {
    let provider_state = serde_json::to_value(&commit.output.provider_message)
        .map(|message| json!({"message": message}))
        .unwrap_or_else(|_| json!({}));
    HarnessAttemptWrite {
        id: commit.attempt_id.to_owned(),
        start_event_id: commit.start_id.to_owned(),
        provider_id: commit.provider_id.to_owned(),
        wire_model: commit.wire_model.to_owned(),
        request_manifest: commit.manifest.clone(),
        state: "completed".to_owned(),
        provider_state,
        usage: usage_value,
        error: None,
    }
}
