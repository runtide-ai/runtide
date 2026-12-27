// SPDX-License-Identifier: Apache-2.0

//! Codecs for resolved agent configs, materialized session snapshots, and thread agents.

use std::collections::HashSet;

use serde_json::{Map, Value, json};

use super::parse::{reject_unknown_keys, require_non_empty_str, require_object, validate_agent_id};
use super::{
    DisabledOnly, MAX_INLINE_DESCRIPTION_CHARS, MAX_INLINE_NAME_CHARS, MAX_INLINE_SYSTEM_CHARS,
    MAX_PREDEFINED_AGENTS, MULTIAGENT_TYPE_20261001, MultiagentError, RESERVED_ADVISOR_NAME,
    ResolvedAgentMultiagent, ResolvedAgentRef, ResolvedSubagents, SessionMultiagent,
    SessionRosterMember, SessionSubagents, ThreadAgent, inline_agents_to_json,
};

impl ResolvedAgentMultiagent {
    /// Serializes to the canonical `agent_versions.config.multiagent` JSON object.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let subagents = match &self.subagents {
            ResolvedSubagents::Disabled => DisabledOnly.to_json(),
            ResolvedSubagents::Enabled {
                inline_agents,
                predefined_agents,
            } => {
                let refs: Vec<Value> = predefined_agents
                    .iter()
                    .map(|entry| {
                        json!({
                            "type": "agent",
                            "id": entry.id,
                            "version": entry.version,
                        })
                    })
                    .collect();
                json!({
                    "type": "enabled",
                    "inline_agents": inline_agents_to_json(*inline_agents),
                    "predefined_agents": refs,
                })
            }
        };
        json!({
            "type": MULTIAGENT_TYPE_20261001,
            "subagents": subagents,
            "workflows": self.workflows.to_json(),
            "advisor": self.advisor.to_json(),
        })
    }

    /// Parses a persisted `agent_versions.config.multiagent` JSON object fail-closed.
    pub fn from_json(value: &Value) -> Result<Self, MultiagentError> {
        let object = require_object(value, "multiagent")?;
        validate_resolved_type(object)?;
        reject_unknown_keys(
            object,
            &["type", "subagents", "workflows", "advisor"],
            "multiagent",
        )?;
        validate_resolved_flags(object)?;
        let subagents_val = object
            .get("subagents")
            .ok_or_else(|| MultiagentError::new("multiagent.subagents is required"))?;
        let subagents = parse_resolved_subagents(subagents_val)?;
        Ok(Self {
            subagents,
            workflows: DisabledOnly,
            advisor: DisabledOnly,
        })
    }
}

impl SessionMultiagent {
    /// Serializes to the canonical `sessions.agent_snapshot.multiagent` JSON object.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let subagents = match &self.subagents {
            SessionSubagents::Disabled => DisabledOnly.to_json(),
            SessionSubagents::Enabled {
                inline_agents,
                predefined_agents,
            } => {
                let members: Vec<Value> = predefined_agents
                    .iter()
                    .map(|member| member.snapshot.clone())
                    .collect();
                json!({
                    "type": "enabled",
                    "inline_agents": inline_agents_to_json(*inline_agents),
                    "predefined_agents": members,
                })
            }
        };
        json!({
            "type": MULTIAGENT_TYPE_20261001,
            "subagents": subagents,
            "workflows": self.workflows.to_json(),
            "advisor": self.advisor.to_json(),
        })
    }

    /// Parses a materialized `sessions.agent_snapshot.multiagent` JSON object fail-closed.
    pub fn from_json(value: &Value) -> Result<Self, MultiagentError> {
        let object = require_object(value, "multiagent")?;
        validate_resolved_type(object)?;
        reject_unknown_keys(
            object,
            &["type", "subagents", "workflows", "advisor"],
            "multiagent",
        )?;
        validate_resolved_flags(object)?;
        let subagents_val = object
            .get("subagents")
            .ok_or_else(|| MultiagentError::new("multiagent.subagents is required"))?;
        let subagents = parse_session_subagents(subagents_val)?;
        Ok(Self {
            subagents,
            workflows: DisabledOnly,
            advisor: DisabledOnly,
        })
    }

    /// Parses an optional `multiagent` field from a session snapshot (`None`/`null` -> `Ok(None)`).
    pub fn from_optional_json(value: Option<&Value>) -> Result<Option<Self>, MultiagentError> {
        match value {
            None | Some(Value::Null) => Ok(None),
            Some(other) => Self::from_json(other).map(Some),
        }
    }
}

impl ThreadAgent {
    /// Parses a `session_threads.agent_snapshot` JSON object into a validated [`ThreadAgent`].
    pub fn from_snapshot(snapshot: &Value) -> Result<Self, MultiagentError> {
        let object = require_object(snapshot, "thread.agent")?;
        if object.contains_key("multiagent") {
            return Err(MultiagentError::new(
                "thread agent snapshot must not carry multiagent",
            ));
        }
        validate_canonical_thread_agent_fields(object)?;
        let kind = require_non_empty_str(object, "type", "thread.agent")?;
        let name = require_non_empty_str(object, "name", "thread.agent")?.to_owned();
        match kind {
            "agent" => {
                let id = require_non_empty_str(object, "id", "thread.agent")?;
                validate_agent_id(id, "thread.agent.id")?;
                let version = parse_positive_version(object.get("version"), "thread.agent")?;
                Ok(Self::Saved {
                    id: id.to_owned(),
                    version,
                    name,
                    snapshot: snapshot.clone(),
                })
            }
            "inline" => {
                if object.contains_key("id") || object.contains_key("version") {
                    return Err(MultiagentError::new(
                        "inline thread agent snapshot must not contain id or version",
                    ));
                }
                Ok(Self::Inline {
                    name,
                    snapshot: snapshot.clone(),
                })
            }
            other => Err(MultiagentError::new(format!(
                "thread.agent.type {other:?} is not supported"
            ))),
        }
    }
}

fn validate_canonical_thread_agent_fields(
    object: &Map<String, Value>,
) -> Result<(), MultiagentError> {
    match object.get("description") {
        Some(Value::Null | Value::String(_)) => {}
        _ => {
            return Err(MultiagentError::new(
                "thread agent snapshot must contain description as string or null",
            ));
        }
    }
    match object.get("model") {
        Some(Value::String(id)) if !id.is_empty() => {}
        Some(Value::Object(model))
            if model
                .get("id")
                .and_then(Value::as_str)
                .is_some_and(|id| !id.is_empty()) => {}
        _ => {
            return Err(MultiagentError::new(
                "thread agent snapshot must contain a valid model",
            ));
        }
    }
    if !matches!(object.get("system"), Some(Value::String(_))) {
        return Err(MultiagentError::new(
            "thread agent snapshot must contain system string",
        ));
    }
    for array_key in ["tools", "mcp_servers", "skills"] {
        if !matches!(object.get(array_key), Some(Value::Array(_))) {
            return Err(MultiagentError::new(format!(
                "thread agent snapshot must contain {array_key} array"
            )));
        }
    }
    let exec_identity = object
        .get("execution_identity")
        .and_then(Value::as_object)
        .and_then(|obj| obj.get("type"))
        .and_then(Value::as_str)
        .filter(|kind| !kind.is_empty());
    if exec_identity.is_none() {
        return Err(MultiagentError::new(
            "thread agent snapshot must contain execution_identity",
        ));
    }
    Ok(())
}

/// Validated input for constructing an ad-hoc inline thread agent snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineAgentInput<'a> {
    /// Raw requested display name (trimmed during construction).
    pub name: &'a str,
    /// Optional description (`None` when omitted or `null`).
    pub description: Option<&'a str>,
    /// Optional system prompt override (`None` inherits primary's `system`).
    pub system: Option<&'a str>,
}

/// Constructs a validated `{"type": "inline", ...}` child thread snapshot inheriting
/// `model`, `system` (unless overridden), `tools`, `mcp_servers`, `skills`, and
/// `execution_identity` from `primary_snapshot`, while stripping `id`, `version`, and
/// `multiagent`.
pub fn build_inline_agent_snapshot(
    primary_snapshot: &Value,
    input: InlineAgentInput<'_>,
) -> Result<ThreadAgent, MultiagentError> {
    let trimmed_name = input.name.trim();
    if trimmed_name.is_empty() || trimmed_name.chars().count() > MAX_INLINE_NAME_CHARS {
        return Err(MultiagentError::new(format!(
            "inline agent name must be 1-{MAX_INLINE_NAME_CHARS} characters"
        )));
    }
    if trimmed_name.eq_ignore_ascii_case(RESERVED_ADVISOR_NAME) {
        return Err(MultiagentError::new(format!(
            "inline agent name {RESERVED_ADVISOR_NAME:?} is reserved"
        )));
    }
    if let Some(desc) = input.description
        && desc.chars().count() > MAX_INLINE_DESCRIPTION_CHARS
    {
        return Err(MultiagentError::new(format!(
            "inline agent description must be at most {MAX_INLINE_DESCRIPTION_CHARS} characters"
        )));
    }
    if let Some(sys) = input.system
        && sys.chars().count() > MAX_INLINE_SYSTEM_CHARS
    {
        return Err(MultiagentError::new(format!(
            "inline agent system must be at most {MAX_INLINE_SYSTEM_CHARS} characters"
        )));
    }
    let primary = require_object(primary_snapshot, "primary agent snapshot")?;
    let system = match input.system {
        Some(override_system) => Value::String(override_system.to_owned()),
        None => primary.get("system").cloned().unwrap_or_else(|| json!("")),
    };
    let description = match input.description {
        Some(desc) => Value::String(desc.to_owned()),
        None => Value::Null,
    };
    let snapshot = json!({
        "type": "inline",
        "name": trimmed_name,
        "description": description,
        "model": primary.get("model").cloned().unwrap_or(Value::Null),
        "system": system,
        "tools": primary.get("tools").cloned().unwrap_or_else(|| json!([])),
        "mcp_servers": primary.get("mcp_servers").cloned().unwrap_or_else(|| json!([])),
        "skills": primary.get("skills").cloned().unwrap_or_else(|| json!([])),
        "execution_identity": primary
            .get("execution_identity")
            .cloned()
            .unwrap_or_else(|| json!({"type": "service_account"})),
    });
    Ok(ThreadAgent::Inline {
        name: trimmed_name.to_owned(),
        snapshot,
    })
}

fn validate_resolved_type(object: &Map<String, Value>) -> Result<(), MultiagentError> {
    let kind = require_non_empty_str(object, "type", "multiagent")?;
    if kind != MULTIAGENT_TYPE_20261001 {
        return Err(MultiagentError::new(
            "multiagent configuration must be resolved multiagent_20261001; \
             create a new agent version",
        ));
    }
    Ok(())
}

fn validate_resolved_flags(object: &Map<String, Value>) -> Result<(), MultiagentError> {
    parse_disabled_object(object.get("workflows"), "multiagent.workflows")?;
    parse_disabled_object(object.get("advisor"), "multiagent.advisor")?;
    Ok(())
}

fn parse_disabled_object(raw: Option<&Value>, path: &str) -> Result<DisabledOnly, MultiagentError> {
    let value = raw.ok_or_else(|| MultiagentError::new(format!("{path} is required")))?;
    let object = require_object(value, path)?;
    reject_unknown_keys(object, &["type"], path)?;
    let kind = require_non_empty_str(object, "type", path)?;
    if kind != "disabled" {
        return Err(MultiagentError::new(format!(
            "{path}.type must be \"disabled\""
        )));
    }
    Ok(DisabledOnly)
}

fn parse_inline_agents_resolved(raw: Option<&Value>) -> Result<bool, MultiagentError> {
    let path = "multiagent.subagents.inline_agents";
    let value = raw.ok_or_else(|| MultiagentError::new(format!("{path} is required")))?;
    let object = require_object(value, path)?;
    reject_unknown_keys(object, &["type"], path)?;
    match require_non_empty_str(object, "type", path)? {
        "enabled" => Ok(true),
        "disabled" => Ok(false),
        other => Err(MultiagentError::new(format!(
            "{path}.type {other:?} is not supported"
        ))),
    }
}

fn parse_subagents_raw(value: &Value) -> Result<Option<(bool, &[Value])>, MultiagentError> {
    let object = require_object(value, "multiagent.subagents")?;
    let kind = require_non_empty_str(object, "type", "multiagent.subagents")?;
    match kind {
        "disabled" => {
            reject_unknown_keys(object, &["type"], "multiagent.subagents")?;
            Ok(None)
        }
        "enabled" => {
            reject_unknown_keys(
                object,
                &["type", "inline_agents", "predefined_agents"],
                "multiagent.subagents",
            )?;
            let inline_agents = parse_inline_agents_resolved(object.get("inline_agents"))?;
            let entries = object
                .get("predefined_agents")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    MultiagentError::new("multiagent.subagents.predefined_agents must be an array")
                })?;
            if entries.len() > MAX_PREDEFINED_AGENTS {
                return Err(MultiagentError::new(format!(
                    "multiagent.subagents.predefined_agents must contain at most \
                     {MAX_PREDEFINED_AGENTS} entries"
                )));
            }
            if !inline_agents && entries.is_empty() {
                return Err(MultiagentError::new(
                    "multiagent.subagents.predefined_agents must contain 1-20 entries when \
                     inline_agents is disabled",
                ));
            }
            Ok(Some((inline_agents, entries.as_slice())))
        }
        other => Err(MultiagentError::new(format!(
            "multiagent.subagents.type {other:?} is not supported"
        ))),
    }
}

fn check_unique_id(
    seen: &mut HashSet<String>,
    id: &str,
    path: &str,
) -> Result<(), MultiagentError> {
    if !seen.insert(id.to_owned()) {
        return Err(MultiagentError::new(format!(
            "{path} references duplicate agent id {id:?}"
        )));
    }
    Ok(())
}

fn parse_resolved_subagents(value: &Value) -> Result<ResolvedSubagents, MultiagentError> {
    let Some((inline_agents, entries)) = parse_subagents_raw(value)? else {
        return Ok(ResolvedSubagents::Disabled);
    };
    let mut predefined_agents = Vec::with_capacity(entries.len());
    let mut seen = HashSet::with_capacity(entries.len());
    for (index, entry) in entries.iter().enumerate() {
        let path = format!("multiagent.subagents.predefined_agents[{index}]");
        let item = parse_resolved_entry(entry, &path)?;
        check_unique_id(&mut seen, &item.id, &path)?;
        predefined_agents.push(item);
    }
    Ok(ResolvedSubagents::Enabled {
        inline_agents,
        predefined_agents,
    })
}

fn parse_resolved_entry(entry: &Value, path: &str) -> Result<ResolvedAgentRef, MultiagentError> {
    let entry_obj = require_object(entry, path)?;
    reject_unknown_keys(entry_obj, &["type", "id", "version"], path)?;
    if require_non_empty_str(entry_obj, "type", path)? != "agent" {
        return Err(MultiagentError::new(format!(
            "{path} must be a resolved agent reference"
        )));
    }
    let id = require_non_empty_str(entry_obj, "id", path)?;
    validate_agent_id(id, path)?;
    let version = parse_positive_version(entry_obj.get("version"), path)?;
    Ok(ResolvedAgentRef {
        id: id.to_owned(),
        version,
    })
}

fn parse_session_subagents(value: &Value) -> Result<SessionSubagents, MultiagentError> {
    let Some((inline_agents, entries)) = parse_subagents_raw(value)? else {
        return Ok(SessionSubagents::Disabled);
    };
    let mut predefined_agents = Vec::with_capacity(entries.len());
    let mut seen = HashSet::with_capacity(entries.len());
    for (index, entry) in entries.iter().enumerate() {
        let path = format!("multiagent.subagents.predefined_agents[{index}]");
        let member = parse_session_member(entry, &path)?;
        check_unique_id(&mut seen, &member.id, &path)?;
        predefined_agents.push(member);
    }
    Ok(SessionSubagents::Enabled {
        inline_agents,
        predefined_agents,
    })
}

fn parse_session_member(entry: &Value, path: &str) -> Result<SessionRosterMember, MultiagentError> {
    let agent = ThreadAgent::from_snapshot(entry).map_err(|_| {
        MultiagentError::new(format!(
            "{path} must be a materialized SessionThreadAgent definition"
        ))
    })?;
    let ThreadAgent::Saved {
        id,
        version,
        name,
        snapshot,
    } = agent
    else {
        return Err(MultiagentError::new(format!(
            "{path} must have type \"agent\""
        )));
    };
    let description = snapshot
        .get("description")
        .and_then(Value::as_str)
        .filter(|desc| !desc.is_empty())
        .map(str::to_owned);
    Ok(SessionRosterMember {
        id,
        version,
        name,
        description,
        snapshot,
    })
}

fn parse_positive_version(raw: Option<&Value>, path: &str) -> Result<i32, MultiagentError> {
    let max_version = u64::try_from(i32::MAX).unwrap_or(0);
    let Some(num) = raw.and_then(Value::as_u64) else {
        return Err(MultiagentError::new(format!(
            "{path}.version must be a positive integer"
        )));
    };
    if !(1..=max_version).contains(&num) {
        return Err(MultiagentError::new(format!(
            "{path}.version must be a positive integer"
        )));
    }
    Ok(i32::try_from(num).unwrap_or(i32::MAX))
}
