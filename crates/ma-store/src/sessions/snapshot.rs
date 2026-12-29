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

#[derive(sqlx::FromRow)]
struct BaseAgentSnapshotRow {
    name: String,
    archived_at: Option<OffsetDateTime>,
    version: i32,
    config: Option<Value>,
    harness_id: Option<String>,
    harness_version: Option<i32>,
}

async fn load_agent_snapshot(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    selection: &AgentSelection,
) -> Result<BaseAgentSnapshot, StoreError> {
    let row = sqlx::query_as::<_, BaseAgentSnapshotRow>(
        "SELECT a.name, a.archived_at, \
                COALESCE($3::integer, a.latest_version) AS version, \
                v.config, v.harness_id, v.harness_version \
         FROM agents a \
         LEFT JOIN agent_versions v \
           ON v.workspace_id = a.workspace_id AND v.agent_id = a.id \
          AND v.version = COALESCE($3::integer, a.latest_version) \
         WHERE a.workspace_id = $1 AND a.id = $2 \
         FOR SHARE OF a",
    )
    .bind(workspace_id)
    .bind(&selection.id)
    .bind(selection.version)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound)?;
    let BaseAgentSnapshotRow {
        name,
        archived_at,
        version,
        config,
        harness_id,
        harness_version,
    } = row;
    if archived_at.is_some() {
        return Err(StoreError::Invalid(
            "agent is archived and cannot start a session".to_owned(),
        ));
    }
    let config = config.ok_or(StoreError::NotFound)?;
    let harness_id = harness_id.ok_or(StoreError::NotFound)?;
    let harness_version = harness_version.ok_or(StoreError::NotFound)?;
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
    let agent_rows: Vec<(String, String, Option<OffsetDateTime>)> = sqlx::query_as(
        "SELECT a.id, a.name, a.archived_at \
         FROM unnest($2::text[]) WITH ORDINALITY AS k(id, ord) \
         JOIN agents a ON a.workspace_id = $1 AND a.id = k.id \
         ORDER BY k.ord FOR KEY SHARE OF a",
    )
    .bind(workspace_id)
    .bind(&sorted_member_ids)
    .fetch_all(&mut **tx)
    .await?;
    let mut agents = BTreeMap::new();
    for (id, name, archived_at) in agent_rows {
        agents.insert(id, (name, archived_at));
    }
    let mut locked = BTreeMap::new();
    for member_id in &sorted_member_ids {
        let Some((name, archived_at)) = agents.get(member_id) else {
            return Err(StoreError::Invalid(format!(
                "multiagent predefined_agents references agent {member_id:?}, which does not exist in this workspace"
            )));
        };
        if archived_at.is_some() {
            return Err(StoreError::Invalid(format!(
                "multiagent predefined_agents references archived agent {member_id:?}"
            )));
        }
        locked.insert(member_id.clone(), name.clone());
    }
    let mut pairs: Vec<(String, i32)> = Vec::new();
    let mut seen_pairs = HashSet::new();
    for entry in predefined {
        if entry.id != base.id && seen_pairs.insert((entry.id.clone(), entry.version)) {
            pairs.push((entry.id.clone(), entry.version));
        }
    }
    let mut versions = BTreeMap::new();
    if !pairs.is_empty() {
        let version_agent_ids: Vec<String> = pairs.iter().map(|(id, _)| id.clone()).collect();
        let version_numbers: Vec<i32> = pairs.iter().map(|(_, version)| *version).collect();
        let version_rows: Vec<(String, i32, Value, String, i32)> = sqlx::query_as(
            "SELECT v.agent_id, v.version, v.config, v.harness_id, v.harness_version \
             FROM unnest($2::text[], $3::integer[]) AS kv(agent_id, version) \
             JOIN agent_versions v \
               ON v.workspace_id = $1 AND v.agent_id = kv.agent_id \
              AND v.version = kv.version",
        )
        .bind(workspace_id)
        .bind(&version_agent_ids)
        .bind(&version_numbers)
        .fetch_all(&mut **tx)
        .await?;
        for (agent_id, version, config, harness_id, harness_version) in version_rows {
            versions.insert((agent_id, version), (config, harness_id, harness_version));
        }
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
        let Some((config, harness_id, harness_version)) =
            versions.get(&(entry.id.clone(), entry.version))
        else {
            return Err(StoreError::Invalid(format!(
                "multiagent predefined_agents references missing agent version {:?}@{}",
                entry.id, entry.version
            )));
        };
        let config = config.clone();
        let harness_id = harness_id.clone();
        let harness_version = *harness_version;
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
