// SPDX-License-Identifier: Apache-2.0

//! Agent selection and `multiagent_20261001` session snapshot resolution (ADR 0072).

use std::collections::{BTreeMap, HashSet};

use ma_domain::multiagent::{
    DisabledOnly, ResolvedAgentMultiagent, ResolvedSubagents, SessionMultiagent,
    SessionRosterMember, SessionSubagents, is_orchestration_tool_name,
};
use serde_json::{Map, Value, json};
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::{AgentSelection, StoreError};

pub(super) struct BaseAgentSnapshot {
    pub(super) id: String,
    pub(super) version: i32,
    pub(super) snapshot: Value,
    pub(super) harness_id: String,
    pub(super) harness_version: i32,
}

async fn load_agent_snapshot(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    selection: &AgentSelection,
) -> Result<BaseAgentSnapshot, StoreError> {
    let agent: Option<(String, Option<OffsetDateTime>, i32)> = sqlx::query_as(
        "SELECT name, archived_at, latest_version FROM agents \
         WHERE workspace_id = $1 AND id = $2 FOR SHARE",
    )
    .bind(workspace_id)
    .bind(&selection.id)
    .fetch_optional(&mut **tx)
    .await?;
    let (name, archived_at, latest_version) = agent.ok_or(StoreError::NotFound)?;
    if archived_at.is_some() {
        return Err(StoreError::Invalid(
            "agent is archived and cannot start a session".to_owned(),
        ));
    }
    let version = selection.version.unwrap_or(latest_version);
    let config: Option<(Value, String, i32)> = sqlx::query_as(
        "SELECT config, harness_id, harness_version FROM agent_versions \
         WHERE workspace_id = $1 AND agent_id = $2 AND version = $3",
    )
    .bind(workspace_id)
    .bind(&selection.id)
    .bind(version)
    .fetch_optional(&mut **tx)
    .await?;
    let (config, harness_id, harness_version) = config.ok_or(StoreError::NotFound)?;
    let mut config = config.as_object().cloned().unwrap_or_default();
    apply_overrides(&mut config, selection.overrides.as_ref());
    let snapshot = build_snapshot(
        &selection.id,
        version,
        &name,
        &config,
        config.get("multiagent").cloned().unwrap_or(Value::Null),
    );
    Ok(BaseAgentSnapshot {
        id: selection.id.clone(),
        version,
        snapshot,
        harness_id,
        harness_version,
    })
}

fn apply_overrides(config: &mut Map<String, Value>, overrides: Option<&Value>) {
    let Some(overrides) = overrides.and_then(Value::as_object) else {
        return;
    };
    for key in ["model", "system", "tools", "mcp_servers", "skills"] {
        if let Some(value) = overrides.get(key) {
            if key == "system" && value.is_null() {
                config.insert("system".to_owned(), json!(""));
            } else if key == "model"
                && let Some(id) = value.as_str()
            {
                config.insert("model".to_owned(), json!({"id": id}));
            } else {
                config.insert(key.to_owned(), value.clone());
            }
        }
    }
}

fn build_snapshot(
    id: &str,
    version: i32,
    fallback_name: &str,
    config: &Map<String, Value>,
    multiagent: Value,
) -> Value {
    json!({
        "type": "agent",
        "id": id,
        "version": version,
        "name": config.get("name").cloned().unwrap_or_else(|| Value::String(fallback_name.to_owned())),
        "description": config.get("description").cloned().unwrap_or(Value::Null),
        "model": config.get("model").cloned().unwrap_or(Value::Null),
        "system": config.get("system").cloned().unwrap_or(json!("")),
        "tools": config.get("tools").cloned().unwrap_or(json!([])),
        "mcp_servers": config.get("mcp_servers").cloned().unwrap_or(json!([])),
        "skills": config.get("skills").cloned().unwrap_or(json!([])),
        "multiagent": multiagent,
        "execution_identity": config
            .get("execution_identity")
            .cloned()
            .unwrap_or_else(|| json!({"type": "service_account"})),
    })
}

fn strip_multiagent(mut snapshot: Value) -> Value {
    if let Some(object) = snapshot.as_object_mut() {
        object.remove("multiagent");
    }
    snapshot
}

fn tool_reserved_conflict(entry: &Value) -> Option<String> {
    match entry.get("type").and_then(Value::as_str) {
        Some("custom") => entry
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| is_orchestration_tool_name(name))
            .map(str::to_owned),
        Some("mcp_toolset") => {
            let server_name = entry
                .get("mcp_server_name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            entry
                .get("configs")
                .and_then(Value::as_array)
                .and_then(|configs| {
                    configs.iter().find_map(|config| {
                        let name = config.get("name").and_then(Value::as_str)?;
                        if is_orchestration_tool_name(name) {
                            return Some(name.to_owned());
                        }
                        let flattened = format!("{server_name}_{name}");
                        is_orchestration_tool_name(&flattened).then_some(flattened)
                    })
                })
        }
        _ => None,
    }
}

/// Rejects snapshots that declare a custom or MCP tool using a reserved orchestration name.
pub(super) fn reject_reserved_tool_names(snapshot: &Value, label: &str) -> Result<(), StoreError> {
    if let Some(conflict) = snapshot
        .get("tools")
        .and_then(Value::as_array)
        .and_then(|tools| tools.iter().find_map(tool_reserved_conflict))
    {
        return Err(StoreError::Invalid(format!(
            "{label} must not define a custom or MCP tool named {conflict:?}"
        )));
    }
    Ok(())
}

fn reject_conflicting_roster_skills(
    coordinator: &Value,
    members: &[SessionRosterMember],
) -> Result<(), StoreError> {
    let mut versions: BTreeMap<String, String> = BTreeMap::new();
    for agent in std::iter::once(coordinator).chain(members.iter().map(|m| &m.snapshot)) {
        let Some(skills) = agent.get("skills").and_then(Value::as_array) else {
            continue;
        };
        for skill in skills {
            if skill.get("type").and_then(Value::as_str) == Some("anthropic") {
                continue;
            }
            let Some(skill_id) = skill.get("skill_id").and_then(Value::as_str) else {
                continue;
            };
            let version = match skill.get("version") {
                Some(Value::String(v)) => v.clone(),
                Some(Value::Number(n)) => n.to_string(),
                None | Some(Value::Null) => "latest".to_owned(),
                Some(_) => continue,
            };
            if let Some(existing) = versions.get(skill_id) {
                if existing != &version {
                    return Err(StoreError::Invalid(format!(
                        "conflicting skill versions across multiagent roster for skill {skill_id:?} ({existing} vs {version})"
                    )));
                }
            } else {
                versions.insert(skill_id.to_owned(), version);
            }
        }
    }
    Ok(())
}

/// Resolves an agent selection into the session snapshot, including full `predefined_agents`.
pub(super) async fn resolve_session_agent(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    selection: &AgentSelection,
) -> Result<BaseAgentSnapshot, StoreError> {
    let mut base = load_agent_snapshot(tx, workspace_id, selection).await?;
    reject_reserved_tool_names(&base.snapshot, "agent snapshot")?;
    let Some(raw_multiagent) = base
        .snapshot
        .get("multiagent")
        .filter(|value| !value.is_null())
    else {
        return Ok(base);
    };
    let resolved = ResolvedAgentMultiagent::from_json(raw_multiagent)
        .map_err(|error| StoreError::Invalid(error.to_string()))?;

    let session_subagents = match resolved.subagents {
        ResolvedSubagents::Disabled => SessionSubagents::Disabled,
        ResolvedSubagents::Enabled {
            inline_agents,
            predefined_agents,
        } => {
            let members =
                resolve_predefined_members_tx(tx, workspace_id, &base, &predefined_agents).await?;
            reject_conflicting_roster_skills(&base.snapshot, &members)?;
            SessionSubagents::Enabled {
                inline_agents,
                predefined_agents: members,
            }
        }
    };

    let materialized = SessionMultiagent {
        subagents: session_subagents,
        workflows: DisabledOnly,
        advisor: DisabledOnly,
    }
    .to_json();
    if let Some(object) = base.snapshot.as_object_mut() {
        object.insert("multiagent".to_owned(), materialized);
    }
    Ok(base)
}

/// Validates primary and predefined-member session snapshots through the caller's admission gate.
pub(super) fn validate_multiagent_admission<F>(
    harness_id: &str,
    harness_version: i32,
    agent_snapshot: &Value,
    validate_multiagent: &F,
) -> Result<(), StoreError>
where
    F: Fn(&str, i32, &Value) -> Result<(), String>,
{
    let Some(multiagent) = agent_snapshot
        .get("multiagent")
        .filter(|value| !value.is_null())
    else {
        return Ok(());
    };
    validate_multiagent(harness_id, harness_version, agent_snapshot)
        .map_err(StoreError::Invalid)?;
    if let Some(members) = multiagent
        .get("subagents")
        .and_then(|value| value.get("predefined_agents"))
        .and_then(Value::as_array)
    {
        for member in members {
            validate_multiagent(harness_id, harness_version, member)
                .map_err(StoreError::Invalid)?;
        }
    }
    Ok(())
}

async fn resolve_predefined_members_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    base: &BaseAgentSnapshot,
    predefined: &[ma_domain::multiagent::ResolvedAgentRef],
) -> Result<Vec<SessionRosterMember>, StoreError> {
    let mut sorted_member_ids: Vec<String> = predefined
        .iter()
        .map(|entry| entry.id.clone())
        .filter(|id| id != &base.id)
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    sorted_member_ids.sort();
    let mut locked = BTreeMap::new();
    for member_id in &sorted_member_ids {
        let row: Option<(String, Option<OffsetDateTime>)> = sqlx::query_as(
            "SELECT name, archived_at FROM agents \
             WHERE workspace_id = $1 AND id = $2 FOR KEY SHARE",
        )
        .bind(workspace_id)
        .bind(member_id)
        .fetch_optional(&mut **tx)
        .await?;
        let Some((name, archived_at)) = row else {
            return Err(StoreError::Invalid(format!(
                "multiagent predefined_agents references agent {member_id:?}, which does not exist in this workspace"
            )));
        };
        if archived_at.is_some() {
            return Err(StoreError::Invalid(format!(
                "multiagent predefined_agents references archived agent {member_id:?}"
            )));
        }
        locked.insert(member_id.clone(), name);
    }
    let mut members = Vec::with_capacity(predefined.len());
    for entry in predefined {
        if entry.id == base.id {
            let stripped = strip_multiagent(base.snapshot.clone());
            let name = stripped
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("agent")
                .to_owned();
            let description = stripped
                .get("description")
                .and_then(Value::as_str)
                .filter(|desc| !desc.is_empty())
                .map(str::to_owned);
            members.push(SessionRosterMember {
                id: base.id.clone(),
                version: base.version,
                name,
                description,
                snapshot: stripped,
            });
            continue;
        }
        let name = locked.get(&entry.id).ok_or_else(|| {
            StoreError::Invalid(format!(
                "multiagent predefined_agents references agent {:?}, which does not exist in this workspace",
                entry.id
            ))
        })?;
        let version_row: Option<(Value, String, i32)> = sqlx::query_as(
            "SELECT config, harness_id, harness_version FROM agent_versions \
             WHERE workspace_id = $1 AND agent_id = $2 AND version = $3",
        )
        .bind(workspace_id)
        .bind(&entry.id)
        .bind(entry.version)
        .fetch_optional(&mut **tx)
        .await?;
        let Some((config, harness_id, harness_version)) = version_row else {
            return Err(StoreError::Invalid(format!(
                "multiagent predefined_agents references missing agent version {:?}@{}",
                entry.id, entry.version
            )));
        };
        if config
            .get("multiagent")
            .is_some_and(|value| !value.is_null())
        {
            return Err(StoreError::Invalid(format!(
                "multiagent predefined_agents member {:?} must not define multiagent (depth limit 1)",
                entry.id
            )));
        }
        if harness_id != base.harness_id || harness_version != base.harness_version {
            return Err(StoreError::Invalid(
                "multiagent predefined_agents members must use the same harness as the primary agent"
                    .to_owned(),
            ));
        }
        let config_object = config.as_object().cloned().unwrap_or_default();
        let definition = strip_multiagent(build_snapshot(
            &entry.id,
            entry.version,
            name,
            &config_object,
            Value::Null,
        ));
        reject_reserved_tool_names(&definition, &format!("roster agent {:?}", entry.id))?;
        let display_name = definition
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or(name)
            .to_owned();
        let description = definition
            .get("description")
            .and_then(Value::as_str)
            .filter(|desc| !desc.is_empty())
            .map(str::to_owned);
        members.push(SessionRosterMember {
            id: entry.id.clone(),
            version: entry.version,
            name: display_name,
            description,
            snapshot: definition,
        });
    }
    Ok(members)
}
