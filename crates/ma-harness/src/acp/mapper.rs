// SPDX-License-Identifier: Apache-2.0

//! Standard Zed ACP v1 streaming update mapping and deterministic assistant output assembly.

use std::collections::HashMap;

use agent_client_protocol_schema::v1::{ContentBlock, SessionUpdate, ToolCallStatus};
use ma_api::ids::{IdPrefix, new_id};
use serde_json::{Value, json};

use crate::events::RUNTIDE_THINKING_EVENT_TYPE;
use crate::model::{
    AssistantContentPart, AssistantMessage, FinishDetails, ModelUsage, ReasoningPart, TextPart,
};
use crate::provider::{ModelOutput, extract_model_output};
use crate::thinking::{
    ThinkingContentBlock, ThinkingContentPolicy, extract_thinking_blocks, truncate_utf8_bytes,
};

use super::protocol::AcpProtocolError;

/// Ephemeral SSE preview frame emitted for a streamed ACP delta.
#[derive(Debug, Clone, PartialEq)]
pub struct AcpPreview {
    /// Preview event name (`event_start` or `event_delta`).
    pub event: String,
    /// Preview payload.
    pub data: Value,
}

/// Context-window occupancy reported by standard ACP `usage_update` (`used` / `size`).
///
/// This is context occupancy diagnostics, never billable input/output token usage; it must not be
/// added to `ModelUsage`, the usage ledger, or token budgets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AcpContextUsage {
    /// Tokens currently occupying the agent context window (`usage_update.used`).
    pub used_tokens: u64,
    /// Total context window size (`usage_update.size`).
    pub window_tokens: u64,
}

/// Structured diagnostic observation of one external ACP tool call.
///
/// Standard ACP Agents execute their own internal tool loop, so these observations are
/// acp-scoped diagnostics and are never projected into canonical
/// `agent.tool_use` / `agent.tool_result` events, which keeps every canonical tool call paired.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcpToolCallObservation {
    /// Agent-scoped tool call id.
    pub tool_call_id: String,
    /// Human-readable title.
    pub title: String,
    /// Programmatic tool name, if reported.
    pub name: Option<String>,
    /// Standard ACP tool kind (`read`, `edit`, ...).
    pub kind: String,
    /// Last observed standard ACP tool status (`pending`, `in_progress`, `completed`, `failed`).
    pub status: String,
    /// Whether a `tool_call` start update was observed.
    pub started: bool,
    /// Whether a terminal status (`completed` or `failed`) was observed.
    pub terminal: bool,
    /// Whether raw input was observed.
    pub has_input: bool,
    /// Whether raw output was observed.
    pub has_output: bool,
    /// Number of content items in the latest observed tool call content.
    pub content_items: usize,
}

/// Assembled model output from an ACP prompt turn.
#[derive(Debug, Clone)]
pub struct AcpAssembledOutput {
    /// Provider-neutral model output, including optional `session/prompt` usage when reported.
    pub output: ModelOutput,
    /// Pre-allocated thinking event id, if any.
    pub thinking_event_id: Option<String>,
    /// Completed readable reasoning blocks for optional `runtide.thinking` commits.
    pub thinking_blocks: Vec<ThinkingContentBlock>,
    /// Pre-allocated message event id, if any.
    pub message_event_id: Option<String>,
    /// Malformed tool calls (reserved; standard ACP tool calls are diagnostic only).
    pub invalid_tool_inputs: HashMap<String, String>,
    /// Context-window occupancy diagnostics from `usage_update`; never billing usage.
    pub context_usage: Option<AcpContextUsage>,
    /// Structured diagnostic observations of external ACP tool calls, in first-seen order.
    pub tool_calls: Vec<AcpToolCallObservation>,
}

/// Stateful assembler for incoming standard ACP updates on one prompt turn.
#[derive(Debug, Default)]
pub struct AcpStreamMapper {
    content: Vec<AssistantContentPart>,
    text_index: Option<usize>,
    thinking_index: Option<usize>,
    message_event_id: Option<String>,
    thinking_event_id: Option<String>,
    thinking_content_event_id: Option<String>,
    thinking_preview_bytes: usize,
    thinking_policy: ThinkingContentPolicy,
    context_usage: Option<AcpContextUsage>,
    tool_calls: Vec<AcpToolCallObservation>,
    usage: Option<ModelUsage>,
    finish: Option<FinishDetails>,
}

impl AcpStreamMapper {
    /// Creates an empty mapper with the thinking-content extension disabled.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the attempt's immutable thinking-content policy snapshot.
    #[must_use]
    pub fn with_thinking_policy(mut self, policy: ThinkingContentPolicy) -> Self {
        self.thinking_policy = policy;
        self
    }

    /// Applies one standard Zed ACP v1 `session/update` payload.
    pub fn apply_standard_update(
        &mut self,
        update: SessionUpdate,
    ) -> Result<Vec<AcpPreview>, AcpProtocolError> {
        match update {
            SessionUpdate::AgentMessageChunk(chunk) => match chunk.content {
                ContentBlock::Text(text) => self.push_text(text.text),
                _ => self.push_text("[unsupported ACP content block omitted]".to_owned()),
            },
            SessionUpdate::AgentThoughtChunk(chunk) => match chunk.content {
                ContentBlock::Text(text) => self.push_thinking(text.text),
                _ => {
                    tracing::debug!("ignoring non-text ACP agent thought chunk");
                    Ok(Vec::new())
                }
            },
            SessionUpdate::UsageUpdate(usage) => {
                self.context_usage = Some(AcpContextUsage {
                    used_tokens: usage.used,
                    window_tokens: usage.size,
                });
                tracing::debug!(
                    context_used_tokens = usage.used,
                    context_window_tokens = usage.size,
                    "ACP context occupancy update"
                );
                Ok(Vec::new())
            }
            SessionUpdate::ToolCall(tool) => {
                tracing::debug!(
                    tool_call_id = %tool.tool_call_id.0,
                    title = %tool.title,
                    status = %tool_status_label(tool.status),
                    "ACP tool call observed"
                );
                let observation = AcpToolCallObservation {
                    tool_call_id: tool.tool_call_id.0.to_string(),
                    title: tool.title,
                    name: tool.name,
                    kind: tool_kind_label(tool.kind).to_owned(),
                    status: tool_status_label(tool.status).to_owned(),
                    started: true,
                    terminal: tool_status_terminal(tool.status),
                    has_input: tool.raw_input.is_some(),
                    has_output: tool.raw_output.is_some(),
                    content_items: tool.content.len(),
                };
                match self
                    .tool_calls
                    .iter_mut()
                    .find(|existing| existing.tool_call_id == observation.tool_call_id)
                {
                    Some(existing) => *existing = observation,
                    None => self.tool_calls.push(observation),
                }
                Ok(Vec::new())
            }
            SessionUpdate::ToolCallUpdate(update) => {
                self.observe_tool_call_update(update);
                Ok(Vec::new())
            }
            _ => {
                tracing::debug!("ignoring unsupported ACP session update");
                Ok(Vec::new())
            }
        }
    }

    /// Applies a parsed standard `session/prompt` finish reason.
    pub fn apply_finish(&mut self, finish: FinishDetails) {
        self.finish = Some(finish);
    }

    /// Applies a parsed `session/prompt` response including optional reported usage.
    pub fn apply_prompt_result(&mut self, result: super::standard::AcpPromptResult) {
        self.finish = Some(result.finish);
        self.usage = result.usage;
    }

    /// Returns whether a terminal finish update was observed.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.finish.is_some()
    }

    /// Consumes the mapper and builds the provider-neutral model output.
    pub fn finish(self) -> Result<AcpAssembledOutput, AcpProtocolError> {
        let finish = self.finish.ok_or(AcpProtocolError::MissingFinish)?;
        let thinking_ids: Vec<String> = self.thinking_content_event_id.iter().cloned().collect();
        let thinking_blocks =
            extract_thinking_blocks(&self.content, &thinking_ids, self.thinking_policy);
        let output = extract_model_output(AssistantMessage::new(self.content), self.usage, finish);
        Ok(AcpAssembledOutput {
            output,
            thinking_event_id: self.thinking_event_id,
            thinking_blocks,
            message_event_id: self.message_event_id,
            invalid_tool_inputs: HashMap::new(),
            context_usage: self.context_usage,
            tool_calls: self.tool_calls,
        })
    }

    fn observe_tool_call_update(
        &mut self,
        update: agent_client_protocol_schema::v1::ToolCallUpdate,
    ) {
        let id = update.tool_call_id.0.to_string();
        let index = match self
            .tool_calls
            .iter()
            .position(|existing| existing.tool_call_id == id)
        {
            Some(index) => index,
            None => {
                self.tool_calls.push(AcpToolCallObservation {
                    tool_call_id: id,
                    title: String::new(),
                    name: None,
                    kind: "other".to_owned(),
                    status: "pending".to_owned(),
                    started: false,
                    terminal: false,
                    has_input: false,
                    has_output: false,
                    content_items: 0,
                });
                self.tool_calls.len().saturating_sub(1)
            }
        };
        let Some(observation) = self.tool_calls.get_mut(index) else {
            return;
        };
        if let Some(title) = update.fields.title {
            observation.title = title;
        }
        if let Some(name) = update.fields.name {
            observation.name = Some(name);
        }
        if let Some(kind) = update.fields.kind {
            observation.kind = tool_kind_label(kind).to_owned();
        }
        if let Some(status) = update.fields.status {
            observation.status = tool_status_label(status).to_owned();
            observation.terminal = tool_status_terminal(status);
        }
        if let Some(content) = update.fields.content {
            observation.content_items = content.len();
        }
        if update.fields.raw_input.is_some() {
            observation.has_input = true;
        }
        if update.fields.raw_output.is_some() {
            observation.has_output = true;
        }
        if tracing::enabled!(tracing::Level::DEBUG) {
            tracing::debug!(
                tool_call_id = %observation.tool_call_id,
                status = %observation.status,
                terminal = observation.terminal,
                "ACP tool call update observed"
            );
        }
    }

    fn push_text(&mut self, text: String) -> Result<Vec<AcpPreview>, AcpProtocolError> {
        if text.is_empty() {
            return Ok(Vec::new());
        }
        let mut previews = Vec::new();
        let index = match self.text_index {
            Some(index) => index,
            None => {
                let index = self.content.len();
                self.content
                    .push(AssistantContentPart::Text(TextPart::new("")));
                self.text_index = Some(index);
                let event_id = self.ensure_event_id(false);
                previews.push(acp_event_start(&event_id, "agent.message"));
                index
            }
        };
        if let Some(AssistantContentPart::Text(part)) = self.content.get_mut(index) {
            part.text.push_str(&text);
        }
        let event_id = self.ensure_event_id(false);
        previews.push(acp_event_delta(&event_id, 0, "text", &text));
        Ok(previews)
    }

    fn push_thinking(&mut self, text: String) -> Result<Vec<AcpPreview>, AcpProtocolError> {
        if text.is_empty() {
            return Ok(Vec::new());
        }
        let mut previews = Vec::new();
        let index = match self.thinking_index {
            Some(index) => index,
            None => {
                let index = self.content.len();
                self.content
                    .push(AssistantContentPart::Reasoning(ReasoningPart::new("")));
                self.thinking_index = Some(index);
                let event_id = self.ensure_event_id(true);
                previews.push(acp_event_start(&event_id, "agent.thinking"));
                index
            }
        };
        if let Some(AssistantContentPart::Reasoning(part)) = self.content.get_mut(index) {
            part.text.push_str(&text);
        }
        // Official `agent.thinking` previews are start-only; readable content is
        // streamed exclusively under the opt-in `runtide.thinking` extension.
        if self.thinking_policy.enabled {
            let remaining = self
                .thinking_policy
                .max_bytes
                .saturating_sub(self.thinking_preview_bytes);
            if remaining > 0 {
                let (piece, _) = truncate_utf8_bytes(&text, remaining);
                if !piece.is_empty() {
                    let event_id = self
                        .thinking_content_event_id
                        .get_or_insert_with(|| new_id(IdPrefix::Event))
                        .clone();
                    if self.thinking_preview_bytes == 0 {
                        previews.push(acp_event_start(&event_id, RUNTIDE_THINKING_EVENT_TYPE));
                    }
                    self.thinking_preview_bytes =
                        self.thinking_preview_bytes.saturating_add(piece.len());
                    previews.push(acp_event_delta(&event_id, 0, "thinking", piece));
                }
            }
        }
        Ok(previews)
    }

    fn ensure_event_id(&mut self, thinking: bool) -> String {
        let slot = if thinking {
            &mut self.thinking_event_id
        } else {
            &mut self.message_event_id
        };
        slot.get_or_insert_with(|| new_id(IdPrefix::Event)).clone()
    }
}

impl Default for AcpToolCallObservation {
    fn default() -> Self {
        Self {
            tool_call_id: String::new(),
            title: String::new(),
            name: None,
            kind: "other".to_owned(),
            status: "pending".to_owned(),
            started: false,
            terminal: false,
            has_input: false,
            has_output: false,
            content_items: 0,
        }
    }
}

fn tool_kind_label(kind: agent_client_protocol_schema::v1::ToolKind) -> &'static str {
    use agent_client_protocol_schema::v1::ToolKind;
    match kind {
        ToolKind::Read => "read",
        ToolKind::Edit => "edit",
        ToolKind::Delete => "delete",
        ToolKind::Move => "move",
        ToolKind::Search => "search",
        ToolKind::Execute => "execute",
        ToolKind::Think => "think",
        ToolKind::Fetch => "fetch",
        ToolKind::SwitchMode => "switch_mode",
        _ => "other",
    }
}

fn tool_status_label(status: ToolCallStatus) -> &'static str {
    match status {
        ToolCallStatus::Pending => "pending",
        ToolCallStatus::InProgress => "in_progress",
        ToolCallStatus::Completed => "completed",
        ToolCallStatus::Failed => "failed",
        _ => "unknown",
    }
}

fn tool_status_terminal(status: ToolCallStatus) -> bool {
    matches!(status, ToolCallStatus::Completed | ToolCallStatus::Failed)
}

fn acp_event_start(event_id: &str, event_type: &str) -> AcpPreview {
    AcpPreview {
        event: "event_start".to_owned(),
        data: json!({
            "type": "event_start",
            "event": {"id": event_id, "type": event_type},
        }),
    }
}

fn acp_event_delta(event_id: &str, index: usize, content_type: &str, text: &str) -> AcpPreview {
    AcpPreview {
        event: "event_delta".to_owned(),
        data: json!({
            "type": "event_delta",
            "event_id": event_id,
            "delta": {
                "type": "content_delta",
                "index": index,
                "content": {"type": content_type, "text": text},
            },
        }),
    }
}
