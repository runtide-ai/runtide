// SPDX-License-Identifier: Apache-2.0

//! Reserved `multiagent_20261001` orchestration tool definitions and session snapshot inspection
//! (ADR 0072).

use ma_domain::multiagent::{
    LIST_AGENTS_TOOL, SEND_TO_AGENT_TOOL, SPAWN_INLINE_AGENT_TOOL, SessionMultiagent,
    SessionRosterMember, SessionSubagents, is_orchestration_tool_name as domain_is_orchestration,
};
use serde_json::{Value, json};

use crate::model::ToolDefinition;

/// Re-exported reserved orchestration tool name constants.
pub use ma_domain::multiagent::{
    LIST_AGENTS_TOOL as LIST_AGENTS_TOOL_NAME, RESERVED_ORCHESTRATION_TOOL_NAMES,
    SEND_TO_AGENT_TOOL as SEND_TO_AGENT_TOOL_NAME,
    SPAWN_INLINE_AGENT_TOOL as SPAWN_INLINE_AGENT_TOOL_NAME,
};

/// Returns whether `name` is one of the reserved server-internal orchestration tools.
#[must_use]
pub fn is_orchestration_tool_name(name: &str) -> bool {
    domain_is_orchestration(name)
}

/// Parses a materialized `SessionMultiagent` from a session snapshot, returning `None` when
/// absent, `null`, or not a valid session-materialized `multiagent_20261001` object.
#[must_use]
pub fn parse_session_multiagent(snapshot: &Value) -> Option<SessionMultiagent> {
    snapshot
        .get("multiagent")
        .filter(|value| !value.is_null())
        .and_then(|value| SessionMultiagent::from_json(value).ok())
}

/// Returns whether a session snapshot has a valid `multiagent_20261001` configuration with
/// `subagents` enabled.
#[must_use]
pub fn is_multiagent_subagents_enabled(snapshot: &Value) -> bool {
    parse_session_multiagent(snapshot).is_some_and(|m| m.subagents_enabled())
}

/// Extracts materialized predefined roster members from a session snapshot.
#[must_use]
pub fn resolved_predefined_agents(snapshot: &Value) -> Vec<SessionRosterMember> {
    parse_session_multiagent(snapshot)
        .map(|m| m.predefined_agents().to_vec())
        .unwrap_or_default()
}

/// Builds the reserved orchestration tool definitions for a resolved `multiagent_20261001` session
/// snapshot. Returns an empty vector when `subagents` is disabled or absent.
#[must_use]
pub fn orchestration_tool_definitions(snapshot: &Value) -> Vec<ToolDefinition> {
    let Some(multiagent) = parse_session_multiagent(snapshot) else {
        return Vec::new();
    };
    let SessionSubagents::Enabled {
        inline_agents,
        predefined_agents,
    } = multiagent.subagents
    else {
        return Vec::new();
    };
    let mut defs = Vec::with_capacity(if inline_agents { 3 } else { 2 });
    defs.push(list_agents_definition());
    defs.push(send_to_agent_definition(&predefined_agents));
    if inline_agents {
        defs.push(spawn_inline_agent_definition());
    }
    defs
}

fn list_agents_definition() -> ToolDefinition {
    ToolDefinition::new(
        LIST_AGENTS_TOOL,
        "List predefined subagents configured for this session, whether inline subagents are \
         enabled, and currently non-archived child threads available for follow-up.",
        json!({
            "type": "object",
            "properties": {},
            "additionalProperties": false
        }),
    )
}

/// Maximum UTF-8 bytes of a roster member description embedded in a tool description.
const MAX_ROSTER_DESCRIPTION_BYTES: usize = 512;

/// Sanitizes and bounds a roster member description before embedding it in a line-oriented tool
/// description: control characters become spaces so a description cannot forge extra roster lines,
/// and the result is truncated on a character boundary to [`MAX_ROSTER_DESCRIPTION_BYTES`].
fn roster_hint_description(text: &str) -> String {
    let sanitized: String = text
        .chars()
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect();
    if sanitized.len() <= MAX_ROSTER_DESCRIPTION_BYTES {
        return sanitized;
    }
    let mut end = MAX_ROSTER_DESCRIPTION_BYTES;
    while end > 0 && !sanitized.is_char_boundary(end) {
        end -= 1;
    }
    sanitized[..end].to_owned()
}

fn send_to_agent_definition(members: &[SessionRosterMember]) -> ToolDefinition {
    let mut description = String::from(
        "Send a task or follow-up message to a subagent. Provide exactly one of `agent_id` \
         (to spawn a new child thread from a predefined agent) or `session_thread_id` (to send a \
         follow-up message to an existing idle, non-archived child thread).",
    );
    if !members.is_empty() {
        description.push_str("\n\nPredefined agents:");
        for member in members {
            description.push_str("\n- ");
            description.push_str(&member.id);
            description.push_str(" (");
            description.push_str(&member.name);
            description.push(')');
            if let Some(desc) = &member.description {
                description.push_str(": ");
                description.push_str(&roster_hint_description(desc));
            }
        }
    }
    ToolDefinition::new(
        SEND_TO_AGENT_TOOL,
        description,
        json!({
            "type": "object",
            "properties": {
                "agent_id": {
                    "type": "string",
                    "description": "ID of a predefined agent to spawn in a new child thread."
                },
                "session_thread_id": {
                    "type": "string",
                    "description": "ID of an existing idle, non-archived child thread to send a follow-up message to."
                },
                "message": {
                    "type": "string",
                    "description": "Task instructions or follow-up message for the subagent."
                }
            },
            "required": ["message"],
            "additionalProperties": false
        }),
    )
}

fn spawn_inline_agent_definition() -> ToolDefinition {
    ToolDefinition::new(
        SPAWN_INLINE_AGENT_TOOL,
        "Spawn an ad-hoc inline subagent in a new child thread. The inline subagent inherits this \
         agent's model, tools, MCP servers, skills, execution identity, and (unless overridden) \
         system prompt, executes independently, and returns its final result.",
        json!({
            "type": "object",
            "properties": {
                "name": {
                    "type": "string",
                    "description": "Display name for this inline subagent (1-256 characters)."
                },
                "description": {
                    "anyOf": [{ "type": "string" }, { "type": "null" }],
                    "description": "Optional short description of this inline subagent's role."
                },
                "system": {
                    "anyOf": [{ "type": "string" }, { "type": "null" }],
                    "description": "Optional system prompt overriding the primary agent's system prompt."
                },
                "message": {
                    "type": "string",
                    "description": "Task instructions to send to the inline subagent."
                }
            },
            "required": ["name", "message"],
            "additionalProperties": false
        }),
    )
}
