// SPDX-License-Identifier: Apache-2.0

//! Standard Zed ACP v1 protocol payloads, permission selection, and prompt rendering.

use std::path::{Path, PathBuf};

use agent_client_protocol_schema::ProtocolVersion;
use agent_client_protocol_schema::v1::{
    CancelNotification, ClientCapabilities, ContentBlock, Implementation, InitializeRequest,
    InitializeResponse, NewSessionRequest, PermissionOption, PermissionOptionId,
    PermissionOptionKind, RequestPermissionOutcome, RequestPermissionRequest,
    RequestPermissionResponse, SelectedPermissionOutcome, SessionId, SessionNotification,
    SessionUpdate, TextContent, ToolCallId, ToolCallUpdate, ToolCallUpdateFields,
};
use serde_json::Value;

use crate::context::derive_model_context_with_resources;
use crate::driver::DriverStepInput;
use crate::model::{AssistantContentPart, Message, ToolResultValue};

use super::protocol::{AcpProtocolError, JsonRpcFrame, JsonRpcRequest, RequestId};

mod budget;
mod incremental;
mod model;
mod prompt;
mod session;

pub use incremental::render_acp_incremental_prompt;
pub use model::build_set_model_request;
pub use prompt::{AcpPromptResult, parse_prompt_response};
pub use session::{initialize_capabilities, parse_new_session, parse_new_session_response};

/// Standard Zed ACP v1 protocol version.
pub const ACP_PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;

/// Permission policy for agent-to-client `session/request_permission` requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AcpPermissionMode {
    /// Fail closed: select a reject option when offered, otherwise return `cancelled`.
    #[default]
    Deny,
    /// Explicitly select an allow option when offered, otherwise return `cancelled`.
    AllowOnce,
}

fn protocol_error(message: impl Into<String>) -> AcpProtocolError {
    AcpProtocolError::Malformed(message.into())
}

fn request_frame(id: RequestId, method: &str, params: Value) -> JsonRpcFrame {
    JsonRpcFrame::Request(JsonRpcRequest {
        id,
        method: method.to_owned(),
        params: Some(params),
    })
}

/// Builds standard ACP `initialize` request with integer `protocolVersion: 1`, no fs/terminal
/// client capabilities, and Runtide client info.
pub fn build_initialize_request(id: RequestId) -> Result<JsonRpcFrame, AcpProtocolError> {
    let request = InitializeRequest::new(ACP_PROTOCOL_VERSION)
        .client_capabilities(ClientCapabilities::default())
        .client_info(Implementation::new("runtide", env!("CARGO_PKG_VERSION")));
    let params = serde_json::to_value(request)
        .map_err(|error| protocol_error(format!("encode ACP initialize: {error}")))?;
    Ok(request_frame(id, "initialize", params))
}

/// Parses a standard `initialize` response and verifies protocol v1 compatibility.
///
/// The returned [`InitializeResponse`] retains the Agent's advertised capabilities
/// (`agent_capabilities`, including `load_session`).
pub fn parse_initialize_response(result: &Value) -> Result<InitializeResponse, AcpProtocolError> {
    let response: InitializeResponse = serde_json::from_value(result.clone())
        .map_err(|error| protocol_error(format!("invalid ACP initialize result: {error}")))?;
    if response.protocol_version != ACP_PROTOCOL_VERSION {
        return Err(protocol_error(format!(
            "unsupported ACP protocol version {}",
            response.protocol_version
        )));
    }
    Ok(response)
}

/// Builds standard ACP `session/new` request with an absolute `cwd` and no MCP servers.
pub fn build_new_session_request(
    id: RequestId,
    cwd: &str,
) -> Result<JsonRpcFrame, AcpProtocolError> {
    if cwd.trim().is_empty() || !Path::new(cwd).is_absolute() {
        return Err(protocol_error("ACP session cwd must be an absolute path"));
    }
    let request = NewSessionRequest::new(PathBuf::from(cwd)).mcp_servers(Vec::new());
    let params = serde_json::to_value(request)
        .map_err(|error| protocol_error(format!("encode ACP session/new: {error}")))?;
    Ok(request_frame(id, "session/new", params))
}

/// Borrowed `session/prompt` request params so a shared prompt need not be cloned to encode it.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct PromptRequestRef<'a> {
    session_id: &'a SessionId,
    prompt: &'a [ContentBlock],
}

/// Builds standard ACP `session/prompt` request with camelCase `sessionId` and content blocks.
pub fn build_prompt_request(
    id: RequestId,
    session_id: &SessionId,
    prompt: &[ContentBlock],
) -> Result<JsonRpcFrame, AcpProtocolError> {
    if session_id.0.trim().is_empty() {
        return Err(protocol_error("ACP prompt sessionId must not be empty"));
    }
    let request = PromptRequestRef { session_id, prompt };
    let params = serde_json::to_value(&request)
        .map_err(|error| protocol_error(format!("encode ACP session/prompt: {error}")))?;
    Ok(request_frame(id, "session/prompt", params))
}

/// Renders deterministic prompt content blocks from system instructions, memory stores, and
/// canonical session events for stateless replay across fresh ACP processes.
pub fn render_acp_prompt(input: &DriverStepInput) -> Result<Vec<ContentBlock>, AcpProtocolError> {
    let context = derive_model_context_with_resources(
        &input.events,
        &input.agent_snapshot,
        &input.thread_id,
        &input.attempts,
        "runtide-acp",
        "runtide-acp",
        &input.discovered_mcp,
        &input.memory_stores,
    )
    .map_err(|error| protocol_error(format!("render ACP prompt: {error}")))?;
    if context.system.is_empty()
        && let [Message::User(user)] = context.messages.as_slice()
    {
        let text = budget::bounded_prompt_text(&user_text(user));
        return Ok(vec![ContentBlock::Text(TextContent::new(text))]);
    }
    let system = (!context.system.is_empty()).then(|| format!("System:\n{}\n\n", context.system));
    let sections = context
        .messages
        .iter()
        .map(render_message_section)
        .collect();
    let text = budget::assemble_prompt(system.as_deref(), sections);
    Ok(vec![ContentBlock::Text(TextContent::new(text))])
}

fn render_message_section(message: &Message) -> String {
    let mut text = String::new();
    match message {
        Message::System(system) => {
            text.push_str("System:\n");
            text.push_str(&system.content);
            text.push('\n');
        }
        Message::User(user) => {
            text.push_str("User:\n");
            text.push_str(&user_text(user));
            text.push('\n');
        }
        Message::Assistant(assistant) => {
            text.push_str("Assistant:\n");
            for part in &assistant.content {
                match part {
                    AssistantContentPart::Text(part) => {
                        text.push_str(&part.text);
                        text.push('\n');
                    }
                    AssistantContentPart::Reasoning(part) => {
                        if !part.text.is_empty() {
                            text.push_str("[thinking] ");
                            text.push_str(&part.text);
                            text.push('\n');
                        }
                    }
                    AssistantContentPart::ToolCall(call) => {
                        text.push_str("[tool call ");
                        text.push_str(&call.name);
                        text.push_str("] ");
                        text.push_str(&call.input.to_string());
                        text.push('\n');
                    }
                    AssistantContentPart::Other => {}
                }
            }
        }
        Message::Tool(tool) => {
            text.push_str("Tool results:\n");
            for result in &tool.content {
                text.push_str("- ");
                text.push_str(&result.name);
                text.push_str(": ");
                match &result.value {
                    ToolResultValue::Text { text: value } => text.push_str(value),
                    ToolResultValue::Error { text: value } => {
                        text.push_str("[error] ");
                        text.push_str(value);
                    }
                    ToolResultValue::Content { content } => {
                        for (index, part) in content.iter().enumerate() {
                            if index > 0 {
                                text.push('\n');
                            }
                            text.push_str(&crate::content::render_part_text(part));
                        }
                    }
                }
                text.push('\n');
            }
        }
    }
    text.push('\n');
    text
}

fn user_text(user: &crate::model::UserMessage) -> String {
    let mut text = String::new();
    for part in &user.content {
        text.push_str(&crate::content::render_part_text(part));
    }
    text
}

/// Builds standard ACP `session/cancel` notification with camelCase `sessionId`.
pub fn build_cancel_notification(session_id: &SessionId) -> Result<JsonRpcFrame, AcpProtocolError> {
    let params = serde_json::to_value(CancelNotification::new(session_id.clone()))
        .map_err(|error| protocol_error(format!("encode ACP session/cancel: {error}")))?;
    Ok(JsonRpcFrame::Notification {
        method: "session/cancel".to_owned(),
        params: Some(params),
    })
}

fn known_session_update(name: &str) -> bool {
    matches!(
        name,
        "user_message_chunk"
            | "agent_message_chunk"
            | "agent_thought_chunk"
            | "tool_call"
            | "tool_call_update"
            | "plan"
            | "plan_update"
            | "plan_removed"
            | "available_commands_update"
            | "current_mode_update"
            | "config_option_update"
            | "session_info_update"
            | "usage_update"
            | "notice"
            | "compaction_update"
            | "compaction_summary_chunk"
            | "subagent_update"
            | "session_message"
            | "session_message_chunk"
    )
}

/// Parses a standard `session/update` notification payload. Unknown or malformed observational
/// updates are ignored for forward compatibility; malformed core text/thinking chunks fail closed.
pub fn parse_session_notification(
    params: &Value,
    expected_session_id: &str,
) -> Result<Option<SessionUpdate>, AcpProtocolError> {
    let session_id = params
        .get("sessionId")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| protocol_error("session/update missing sessionId"))?;
    if session_id != expected_session_id {
        return Err(protocol_error("session/update targets a different session"));
    }
    let update_name = params
        .get("update")
        .and_then(|update| update.get("sessionUpdate"))
        .and_then(Value::as_str)
        .ok_or_else(|| protocol_error("session/update missing update.sessionUpdate"))?;
    if !known_session_update(update_name) {
        tracing::debug!(
            session_update = update_name,
            "ignoring unknown ACP session update"
        );
        return Ok(None);
    }
    let notification: SessionNotification = match serde_json::from_value(params.clone()) {
        Ok(notification) => notification,
        Err(error) if matches!(update_name, "agent_message_chunk" | "agent_thought_chunk") => {
            return Err(protocol_error(format!(
                "invalid ACP session/update: {error}"
            )));
        }
        Err(error) => {
            tracing::debug!(
                session_update = update_name,
                %error,
                "ignoring malformed observational ACP session update"
            );
            return Ok(None);
        }
    };
    if notification.session_id.0.as_ref() != expected_session_id {
        return Err(protocol_error("session/update targets a different session"));
    }
    Ok(Some(notification.update))
}

/// Builds a standard ACP `session/update` notification for tests and clients.
pub fn build_session_update_notification(
    session_id: &SessionId,
    update: SessionUpdate,
) -> Result<JsonRpcFrame, AcpProtocolError> {
    let params = serde_json::to_value(SessionNotification::new(session_id.clone(), update))
        .map_err(|error| protocol_error(format!("encode ACP session/update: {error}")))?;
    Ok(JsonRpcFrame::Notification {
        method: "session/update".to_owned(),
        params: Some(params),
    })
}

/// Parses an agent-to-client `session/request_permission` params payload.
pub fn parse_permission_request(
    params: &Value,
) -> Result<RequestPermissionRequest, AcpProtocolError> {
    let object = params
        .as_object()
        .ok_or_else(|| protocol_error("session/request_permission params must be an object"))?;
    let session_id = object
        .get("sessionId")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| protocol_error("session/request_permission missing sessionId"))?;
    let tool_call = object
        .get("toolCall")
        .and_then(|value| serde_json::from_value::<ToolCallUpdate>(value.clone()).ok())
        .unwrap_or_else(|| {
            ToolCallUpdate::new(ToolCallId::new("unknown"), ToolCallUpdateFields::new())
        });
    let raw_options = object
        .get("options")
        .and_then(Value::as_array)
        .ok_or_else(|| protocol_error("session/request_permission missing options"))?;
    let mut options = Vec::with_capacity(raw_options.len());
    for raw in raw_options {
        let option_id = raw
            .get("optionId")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| protocol_error("permission option missing optionId"))?;
        let name = raw.get("name").and_then(Value::as_str).unwrap_or(option_id);
        let lower = option_id.to_ascii_lowercase();
        let kind = match raw.get("kind").and_then(Value::as_str) {
            Some("allow_once") => PermissionOptionKind::AllowOnce,
            Some("allow_always") => PermissionOptionKind::AllowAlways,
            Some("reject_once") => PermissionOptionKind::RejectOnce,
            Some("reject_always") => PermissionOptionKind::RejectAlways,
            Some(_) => PermissionOptionKind::RejectOnce,
            None if lower.contains("allow") => PermissionOptionKind::AllowOnce,
            None => PermissionOptionKind::RejectOnce,
        };
        options.push(PermissionOption::new(
            PermissionOptionId::new(option_id),
            name,
            kind,
        ));
    }
    Ok(RequestPermissionRequest::new(
        SessionId::new(session_id),
        tool_call,
        options,
    ))
}

/// Selects a standard permission response according to the configured policy.
pub fn resolve_permission_request(
    request: &RequestPermissionRequest,
    mode: AcpPermissionMode,
) -> RequestPermissionResponse {
    let selected = match mode {
        AcpPermissionMode::Deny => request
            .options
            .iter()
            .find(|option| option.kind == PermissionOptionKind::RejectOnce)
            .or_else(|| {
                request
                    .options
                    .iter()
                    .find(|option| option.kind == PermissionOptionKind::RejectAlways)
            })
            .or_else(|| {
                request.options.iter().find(|option| {
                    let id = option.option_id.0.to_ascii_lowercase();
                    id.contains("reject") || id.contains("deny")
                })
            }),
        AcpPermissionMode::AllowOnce => request
            .options
            .iter()
            .find(|option| option.kind == PermissionOptionKind::AllowOnce)
            .or_else(|| {
                request
                    .options
                    .iter()
                    .find(|option| option.kind == PermissionOptionKind::AllowAlways)
            })
            .or_else(|| {
                request
                    .options
                    .iter()
                    .find(|option| option.option_id.0.to_ascii_lowercase().contains("allow"))
            }),
    };
    match selected {
        Some(option) => RequestPermissionResponse::new(RequestPermissionOutcome::Selected(
            SelectedPermissionOutcome::new(option.option_id.clone()),
        )),
        None => RequestPermissionResponse::new(RequestPermissionOutcome::Cancelled),
    }
}

/// Builds the standard JSON-RPC response frame for a `session/request_permission` request.
pub fn permission_response_frame(
    id: RequestId,
    request: &RequestPermissionRequest,
    mode: AcpPermissionMode,
) -> Result<JsonRpcFrame, AcpProtocolError> {
    let response = resolve_permission_request(request, mode);
    let result = serde_json::to_value(response)
        .map_err(|error| protocol_error(format!("encode ACP permission response: {error}")))?;
    Ok(JsonRpcFrame::Response { id, result })
}

/// Builds the standard unsupported-client-method JSON-RPC error response.
#[must_use]
pub fn unsupported_method_response(id: RequestId, method: &str) -> JsonRpcFrame {
    JsonRpcFrame::Error {
        id,
        error: super::protocol::JsonRpcError {
            code: -32601,
            message: format!("method not supported by client: {method}"),
            data: None,
        },
    }
}
