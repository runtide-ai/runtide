// SPDX-License-Identifier: Apache-2.0

//! Multiagent coordinator roster parsing and resolution (ADR 0045).

use std::collections::{HashMap, HashSet};

use serde_json::{Value, json};
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use crate::StoreError;

const MAX_ROSTER_ENTRIES: usize = 20;
const MAX_AGENT_ID_CHARS: usize = 255;

/// Parsed roster entry before database resolution.
#[derive(Debug, Clone)]
pub(crate) enum RosterEntryInput {
    /// A string or `{type:"agent",id,version?}` reference.
    Agent { id: String, version: Option<i32> },
    /// The `{type:"self"}` sentinel.
    SelfRef,
}

/// Locked referenced-agent state used during resolution.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct LockedAgent {
    /// Latest immutable version.
    pub latest_version: i32,
    /// Archive timestamp when archived.
    pub archived_at: Option<OffsetDateTime>,
}

/// Locks the coordinator and referenced roster members in deterministic order.
pub(crate) async fn lock_update_agents_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    coordinator_id: &str,
    entries: Option<&[RosterEntryInput]>,
) -> Result<(Option<LockedAgent>, HashMap<String, LockedAgent>), StoreError> {
    let mut lock_ids = entries.map(referenced_ids).unwrap_or_default();
    lock_ids.push(coordinator_id.to_owned());
    lock_ids.sort();
    lock_ids.dedup();
    let mut coordinator = None;
    let mut members = HashMap::new();
    for lock_id in &lock_ids {
        if lock_id == coordinator_id {
            coordinator = sqlx::query_as::<_, LockedAgent>(
                "SELECT latest_version, archived_at FROM agents \
                 WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
            )
            .bind(workspace_id)
            .bind(lock_id)
            .fetch_optional(&mut **tx)
            .await?;
            if let Some(row) = &coordinator {
                members.insert(lock_id.clone(), row.clone());
            }
        } else if let Some(row) = sqlx::query_as::<_, LockedAgent>(
            "SELECT latest_version, archived_at FROM agents \
             WHERE workspace_id = $1 AND id = $2 FOR KEY SHARE",
        )
        .bind(workspace_id)
        .bind(lock_id)
        .fetch_optional(&mut **tx)
        .await?
        {
            members.insert(lock_id.clone(), row);
        }
    }
    Ok((coordinator, members))
}

/// Parses a request `multiagent` object fail-closed.
pub(crate) fn parse_roster_input(value: &Value) -> Result<Vec<RosterEntryInput>, StoreError> {
    let object = value
        .as_object()
        .ok_or_else(|| StoreError::Invalid("multiagent must be an object".to_owned()))?;
    for key in object.keys() {
        if !matches!(key.as_str(), "type" | "agents") {
            return Err(StoreError::Invalid(format!(
                "multiagent.{key} is not supported"
            )));
        }
    }
    if object.get("type").and_then(Value::as_str) != Some("coordinator") {
        return Err(StoreError::Invalid(
            "multiagent.type must be coordinator".to_owned(),
        ));
    }
    let agents = object
        .get("agents")
        .and_then(Value::as_array)
        .ok_or_else(|| StoreError::Invalid("multiagent.agents must be an array".to_owned()))?;
    if agents.is_empty() || agents.len() > MAX_ROSTER_ENTRIES {
        return Err(StoreError::Invalid(
            "multiagent.agents must contain 1-20 entries".to_owned(),
        ));
    }
    let mut entries = Vec::with_capacity(agents.len());
    let mut seen = HashSet::with_capacity(agents.len());
    let mut self_count = 0usize;
    for entry in agents {
        match entry {
            Value::String(id) => {
                validate_agent_id(id)?;
                insert_distinct(&mut seen, id)?;
                entries.push(RosterEntryInput::Agent {
                    id: id.clone(),
                    version: None,
                });
            }
            Value::Object(object) => {
                for key in object.keys() {
                    if !matches!(key.as_str(), "type" | "id" | "version") {
                        return Err(StoreError::Invalid(format!(
                            "multiagent roster key {key:?} is not supported"
                        )));
                    }
                }
                match object.get("type").and_then(Value::as_str) {
                    Some("self") => {
                        if object.len() != 1 {
                            return Err(StoreError::Invalid(
                                "multiagent self entry must only contain type".to_owned(),
                            ));
                        }
                        self_count += 1;
                        if self_count > 1 {
                            return Err(StoreError::Invalid(
                                "multiagent.agents must contain at most one self entry".to_owned(),
                            ));
                        }
                        entries.push(RosterEntryInput::SelfRef);
                    }
                    Some("agent") => {
                        let id = object.get("id").and_then(Value::as_str).ok_or_else(|| {
                            StoreError::Invalid("multiagent agent id is required".to_owned())
                        })?;
                        validate_agent_id(id)?;
                        let version = match object.get("version") {
                            None | Some(Value::Null) => None,
                            Some(value) => {
                                let version = value.as_i64().ok_or_else(|| {
                                    StoreError::Invalid(
                                        "multiagent roster version must be a positive integer"
                                            .to_owned(),
                                    )
                                })?;
                                if !(1..=i64::from(i32::MAX)).contains(&version) {
                                    return Err(StoreError::Invalid(
                                        "multiagent roster version must be a positive integer"
                                            .to_owned(),
                                    ));
                                }
                                Some(i32::try_from(version).unwrap_or(i32::MAX))
                            }
                        };
                        insert_distinct(&mut seen, id)?;
                        entries.push(RosterEntryInput::Agent {
                            id: id.to_owned(),
                            version,
                        });
                    }
                    _ => {
                        return Err(StoreError::Invalid(
                            "multiagent roster entry type must be agent or self".to_owned(),
                        ));
                    }
                }
            }
            _ => {
                return Err(StoreError::Invalid(
                    "multiagent roster entries must be agent ids or objects".to_owned(),
                ));
            }
        }
    }
    Ok(entries)
}

fn validate_agent_id(id: &str) -> Result<(), StoreError> {
    if id.is_empty() || id.chars().count() > MAX_AGENT_ID_CHARS {
        return Err(StoreError::Invalid(format!(
            "multiagent agent id must be 1-{MAX_AGENT_ID_CHARS} characters"
        )));
    }
    Ok(())
}

fn insert_distinct(seen: &mut HashSet<String>, id: &str) -> Result<(), StoreError> {
    if !seen.insert(id.to_owned()) {
        return Err(StoreError::Invalid(format!(
            "multiagent roster references duplicate agent id {id:?}"
        )));
    }
    Ok(())
}

/// Returns the referenced agent ids (excluding `self`) that must be locked.
pub(crate) fn referenced_ids(entries: &[RosterEntryInput]) -> Vec<String> {
    let mut ids: Vec<String> = entries
        .iter()
        .filter_map(|entry| match entry {
            RosterEntryInput::Agent { id, .. } => Some(id.clone()),
            RosterEntryInput::SelfRef => None,
        })
        .collect();
    ids.sort();
    ids.dedup();
    ids
}

/// Resolves request roster entries into versioned `{type:"agent",id,version}` references.
pub(crate) async fn resolve_roster_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    coordinator_id: &str,
    coordinator_version: i32,
    entries: &[RosterEntryInput],
    locked: &HashMap<String, LockedAgent>,
) -> Result<Value, StoreError> {
    let mut resolved = Vec::with_capacity(entries.len());
    let mut seen_ids = HashSet::with_capacity(entries.len());
    for entry in entries {
        let (agent_id, version) = match entry {
            RosterEntryInput::SelfRef => (coordinator_id.to_owned(), coordinator_version),
            RosterEntryInput::Agent { id, version } => {
                let row = locked.get(id).ok_or_else(|| {
                    StoreError::Invalid(format!(
                        "multiagent roster references agent {id:?}, which does not exist in this workspace"
                    ))
                })?;
                if row.archived_at.is_some() {
                    return Err(StoreError::Invalid(format!(
                        "multiagent roster references archived agent {id:?}"
                    )));
                }
                let pinned = version.unwrap_or(row.latest_version);
                let snapshot: Option<Value> = sqlx::query_scalar(
                    "SELECT config FROM agent_versions \
                     WHERE workspace_id = $1 AND agent_id = $2 AND version = $3",
                )
                .bind(workspace_id)
                .bind(id)
                .bind(pinned)
                .fetch_optional(&mut **tx)
                .await?;
                let snapshot = snapshot.ok_or_else(|| {
                    StoreError::Invalid(format!(
                        "multiagent roster references missing agent version {id:?}@{pinned}"
                    ))
                })?;
                if snapshot
                    .get("multiagent")
                    .is_some_and(|value| !value.is_null())
                {
                    return Err(StoreError::Invalid(format!(
                        "multiagent roster agent {id:?} must not define multiagent (depth limit 1)"
                    )));
                }
                (id.clone(), pinned)
            }
        };
        if !seen_ids.insert(agent_id.clone()) {
            return Err(StoreError::Invalid(format!(
                "multiagent roster resolves duplicate agent id {agent_id:?}"
            )));
        }
        resolved.push(json!({
            "type": "agent",
            "id": agent_id,
            "version": version,
        }));
    }
    Ok(json!({
        "type": "coordinator",
        "agents": resolved,
    }))
}
