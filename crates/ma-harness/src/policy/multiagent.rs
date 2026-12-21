// SPDX-License-Identifier: Apache-2.0

//! Reserved coordinator delegation tool definition and roster inspection (ADR 0045).

use serde_json::{Value, json};

use crate::model::ToolDefinition;

/// Reserved server-internal tool name exposed only on multiagent coordinator primary threads.
pub const DELEGATE_TO_AGENT_TOOL: &str = ma_api::resources::RESERVED_DELEGATE_TOOL_NAME;

/// Returns whether `name` is the reserved coordinator delegation tool name.
#[must_use]
pub fn is_delegation_tool_name(name: &str) -> bool {
    name == DELEGATE_TO_AGENT_TOOL
}

/// One resolved member in a session coordinator snapshot's `multiagent.agents` array.
#[derive(Debug, Clone)]
pub struct RosterMember {
    /// Pinned member agent id.
    pub id: String,
    /// Display name of the member agent.
    pub name: String,
    /// Optional description of the member agent.
    pub description: Option<String>,
    /// Full resolved `SessionThreadAgent` snapshot (without `multiagent`).
    pub snapshot: Value,
}

/// Returns whether an agent snapshot has a resolved coordinator `multiagent` configuration.
#[must_use]
pub fn is_coordinator_snapshot(snapshot: &Value) -> bool {
    !resolved_roster_members(snapshot).is_empty()
}

/// Validates one resolved roster member and returns its `(id, name)` when it matches the
/// executable `SessionThreadAgent` snapshot shape shared by admission validation and delegation.
pub(crate) fn resolved_member_shape(entry: &Value) -> Option<(&str, &str)> {
    let object = entry.as_object()?;
    if object.get("type").and_then(Value::as_str) != Some("agent") {
        return None;
    }
    let id = object
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())?;
    if !object
        .get("version")
        .and_then(Value::as_i64)
        .is_some_and(|version| version >= 1)
    {
        return None;
    }
    let name = object
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())?;
    if !object.contains_key("model") || !object.get("multiagent").is_none_or(Value::is_null) {
        return None;
    }
    Some((id, name))
}

/// Extracts resolved `SessionThreadAgent` entries from a session coordinator snapshot.
///
/// Entries that do not match the shared resolved member shape (including unresolved references
/// without `name`/`model` and malformed nested rosters) are ignored so the delegation tool is
/// never exposed for unresolved agent snapshots.
#[must_use]
pub fn resolved_roster_members(snapshot: &Value) -> Vec<RosterMember> {
    let Some(multiagent) = snapshot.get("multiagent").and_then(Value::as_object) else {
        return Vec::new();
    };
    if multiagent.get("type").and_then(Value::as_str) != Some("coordinator") {
        return Vec::new();
    }
    let Some(agents) = multiagent.get("agents").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut members = Vec::with_capacity(agents.len());
    for entry in agents {
        let Some((id, name)) = resolved_member_shape(entry) else {
            continue;
        };
        let description = entry
            .get("description")
            .and_then(Value::as_str)
            .filter(|desc| !desc.is_empty())
            .map(str::to_owned);
        members.push(RosterMember {
            id: id.to_owned(),
            name: name.to_owned(),
            description,
            snapshot: entry.clone(),
        });
    }
    members
}

/// Builds the reserved `delegate_to_agent` tool definition for a resolved coordinator snapshot.
#[must_use]
pub fn delegation_tool_definition(snapshot: &Value) -> Option<ToolDefinition> {
    let members = resolved_roster_members(snapshot);
    if members.is_empty() {
        return None;
    }
    let enum_ids: Vec<Value> = members
        .iter()
        .map(|member| Value::String(member.id.clone()))
        .collect();
    let mut description = String::from(
        "Delegate a task to a subagent in this coordinator's roster. Each call spawns a new \
         child thread that executes independently and returns its final text result.\n\n\
         Available agents:",
    );
    for member in &members {
        description.push_str("\n- ");
        description.push_str(&member.id);
        description.push_str(" (");
        description.push_str(&member.name);
        description.push(')');
        if let Some(desc) = &member.description {
            description.push_str(": ");
            description.push_str(desc);
        }
    }
    let input_schema = json!({
        "type": "object",
        "properties": {
            "agent_id": {
                "type": "string",
                "enum": enum_ids,
                "description": "ID of the roster agent to delegate to."
            },
            "message": {
                "type": "string",
                "description": "Task instructions to send to the subagent."
            }
        },
        "required": ["agent_id", "message"],
        "additionalProperties": false
    });
    Some(ToolDefinition::new(
        DELEGATE_TO_AGENT_TOOL,
        description,
        input_schema,
    ))
}
