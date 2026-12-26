// SPDX-License-Identifier: Apache-2.0

//! Agent selection and multiagent session snapshot resolution (ADR 0045).

use std::collections::{BTreeMap, HashSet};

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

fn parse_resolved_roster(snapshot: &Value) -> Result<Option<Vec<(String, i32)>>, StoreError> {
    let Some(multiagent) = snapshot.get("multiagent") else {
        return Ok(None);
    };
    if multiagent.is_null() {
        return Ok(None);
    }
    let object = multiagent
        .as_object()
        .ok_or_else(|| StoreError::Invalid("multiagent configuration is invalid".to_owned()))?;
    if object.get("type").and_then(Value::as_str) != Some("coordinator") {
        return Err(StoreError::Invalid(
            "multiagent configuration must be a coordinator".to_owned(),
        ));
    }
    let agents = object
        .get("agents")
        .and_then(Value::as_array)
        .ok_or_else(|| StoreError::Invalid("multiagent roster is invalid".to_owned()))?;
    if agents.is_empty() || agents.len() > 20 {
        return Err(StoreError::Invalid(
            "multiagent roster must contain 1-20 resolved agents".to_owned(),
        ));
    }
    let mut resolved = Vec::with_capacity(agents.len());
    let mut seen = HashSet::with_capacity(agents.len());
    for entry in agents {
        let object = entry.as_object().ok_or_else(|| {
            StoreError::Invalid(
                "multiagent roster contains unresolved entries; create a new agent version"
                    .to_owned(),
            )
        })?;
        if object.len() != 3
            || object.get("type").and_then(Value::as_str) != Some("agent")
            || !object.contains_key("id")
            || !object.contains_key("version")
        {
            return Err(StoreError::Invalid(
                "multiagent roster contains unresolved entries; create a new agent version"
                    .to_owned(),
            ));
        }
        let id = object
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty() && id.chars().count() <= 255)
            .ok_or_else(|| {
                StoreError::Invalid("multiagent roster agent id is invalid".to_owned())
            })?;
        let version = object
            .get("version")
            .and_then(Value::as_i64)
            .and_then(|version| i32::try_from(version).ok())
            .filter(|version| *version >= 1)
            .ok_or_else(|| {
                StoreError::Invalid("multiagent roster agent version is invalid".to_owned())
            })?;
        if !seen.insert(id.to_owned()) {
            return Err(StoreError::Invalid(format!(
                "multiagent roster references duplicate agent id {id:?}"
            )));
        }
        resolved.push((id.to_owned(), version));
    }
    Ok(Some(resolved))
}

fn strip_multiagent(mut snapshot: Value) -> Value {
    if let Some(object) = snapshot.as_object_mut() {
        object.remove("multiagent");
    }
    snapshot
}

const RESERVED_DELEGATION_TOOL: &str = "delegate_to_agent";

fn tool_uses_reserved_name(entry: &Value) -> bool {
    match entry.get("type").and_then(Value::as_str) {
        Some("custom") => {
            entry.get("name").and_then(Value::as_str) == Some(RESERVED_DELEGATION_TOOL)
        }
        Some("mcp_toolset") => {
            let server_name = entry
                .get("mcp_server_name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            entry
                .get("configs")
                .and_then(Value::as_array)
                .is_some_and(|configs| {
                    configs.iter().any(|config| {
                        config
                            .get("name")
                            .and_then(Value::as_str)
                            .is_some_and(|name| {
                                name == RESERVED_DELEGATION_TOOL
                                    || format!("{server_name}_{name}") == RESERVED_DELEGATION_TOOL
                            })
                    })
                })
        }
        _ => false,
    }
}

/// Rejects snapshots that declare a custom or MCP tool using the reserved delegation name.
pub(super) fn reject_reserved_tool_names(snapshot: &Value, label: &str) -> Result<(), StoreError> {
    let conflict = snapshot
        .get("tools")
        .and_then(Value::as_array)
        .is_some_and(|tools| tools.iter().any(tool_uses_reserved_name));
    if conflict {
        return Err(StoreError::Invalid(format!(
            "{label} must not define a custom or MCP tool named \"{RESERVED_DELEGATION_TOOL}\""
        )));
    }
    Ok(())
}

fn reject_conflicting_roster_skills(
    coordinator: &Value,
    members: &[Value],
) -> Result<(), StoreError> {
    let mut versions: BTreeMap<String, String> = BTreeMap::new();
    for agent in std::iter::once(coordinator).chain(members.iter()) {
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

/// Resolves an agent selection into the session snapshot, including full roster definitions.
pub(super) async fn resolve_session_agent(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    selection: &AgentSelection,
) -> Result<BaseAgentSnapshot, StoreError> {
    let mut base = load_agent_snapshot(tx, workspace_id, selection).await?;
    reject_reserved_tool_names(&base.snapshot, "agent snapshot")?;
    let Some(roster) = parse_resolved_roster(&base.snapshot)? else {
        return Ok(base);
    };
    let member_ids: Vec<String> = roster
        .iter()
        .map(|(id, _)| id.clone())
        .filter(|id| id != &base.id)
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let mut sorted_member_ids = member_ids;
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
                "multiagent roster references agent {member_id:?}, which does not exist in this workspace"
            )));
        };
        if archived_at.is_some() {
            return Err(StoreError::Invalid(format!(
                "multiagent roster references archived agent {member_id:?}"
            )));
        }
        locked.insert(member_id.clone(), name);
    }
    let mut definitions = Vec::with_capacity(roster.len());
    for (member_id, member_version) in &roster {
        if member_id == &base.id {
            definitions.push(strip_multiagent(base.snapshot.clone()));
            continue;
        }
        let name = locked.get(member_id).ok_or_else(|| {
            StoreError::Invalid(format!(
                "multiagent roster references agent {member_id:?}, which does not exist in this workspace"
            ))
        })?;
        let version_row: Option<(Value, String, i32)> = sqlx::query_as(
            "SELECT config, harness_id, harness_version FROM agent_versions \
             WHERE workspace_id = $1 AND agent_id = $2 AND version = $3",
        )
        .bind(workspace_id)
        .bind(member_id)
        .bind(member_version)
        .fetch_optional(&mut **tx)
        .await?;
        let Some((config, harness_id, harness_version)) = version_row else {
            return Err(StoreError::Invalid(format!(
                "multiagent roster references missing agent version {member_id:?}@{member_version}"
            )));
        };
        if config
            .get("multiagent")
            .is_some_and(|value| !value.is_null())
        {
            return Err(StoreError::Invalid(format!(
                "multiagent roster agent {member_id:?} must not define multiagent (depth limit 1)"
            )));
        }
        if harness_id != base.harness_id || harness_version != base.harness_version {
            return Err(StoreError::Invalid(
                "multiagent roster agents must use the same harness as the coordinator".to_owned(),
            ));
        }
        let config_object = config.as_object().cloned().unwrap_or_default();
        let definition = build_snapshot(
            member_id,
            *member_version,
            name,
            &config_object,
            Value::Null,
        );
        reject_reserved_tool_names(&definition, &format!("roster agent {member_id:?}"))?;
        definitions.push(strip_multiagent(definition));
    }
    reject_conflicting_roster_skills(&base.snapshot, &definitions)?;
    let full_roster = json!({
        "type": "coordinator",
        "agents": definitions,
    });
    if let Some(object) = base.snapshot.as_object_mut() {
        object.insert("multiagent".to_owned(), full_roster);
    }
    Ok(base)
}
