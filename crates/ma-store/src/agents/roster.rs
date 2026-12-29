// SPDX-License-Identifier: Apache-2.0

//! `multiagent_20261001` roster locking, merging, and version resolution (ADR 0072).

use std::collections::{HashMap, HashSet};

use ma_domain::multiagent::{
    DisabledOnly, MergedMultiagent, MergedSubagents, MultiagentPatch, PredefinedAgentInput,
    PredefinedSource, ResolvedAgentMultiagent, ResolvedAgentRef, ResolvedSubagents, SubagentsSpec,
    apply_create, apply_update, parse_update_patch,
};
use serde_json::Value;
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use crate::StoreError;

/// Row-lock strength requested by [`lock_agent_row_tx`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AgentRowLock {
    /// `FOR UPDATE`: excludes concurrent writers to the agent row.
    Update,
    /// `FOR KEY SHARE`: blocks key changes and deletes of the agent row only.
    KeyShare,
}

/// Locks one agent row, returning its latest version and archive timestamp when it exists.
///
/// Callers locking more than one agent MUST acquire these locks in sorted id order so
/// concurrent transactions take row locks in the same sequence.
pub(crate) async fn lock_agent_row_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    agent_id: &str,
    strength: AgentRowLock,
) -> Result<Option<LockedAgent>, StoreError> {
    let sql = match strength {
        AgentRowLock::Update => {
            "SELECT latest_version, archived_at FROM agents \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        }
        AgentRowLock::KeyShare => {
            "SELECT latest_version, archived_at FROM agents \
             WHERE workspace_id = $1 AND id = $2 FOR KEY SHARE"
        }
    };
    Ok(sqlx::query_as::<_, LockedAgent>(sql)
        .bind(workspace_id)
        .bind(agent_id)
        .fetch_optional(&mut **tx)
        .await?)
}

/// Locked referenced-agent state used during resolution.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct LockedAgent {
    /// Latest immutable version.
    pub latest_version: i32,
    /// Archive timestamp when archived.
    pub archived_at: Option<OffsetDateTime>,
}

/// Parses create-mode `multiagent` configuration fail-closed via `ma-domain`.
pub(crate) fn parse_create_multiagent(
    value: Option<&Value>,
) -> Result<Option<SubagentsSpec>, StoreError> {
    apply_create(value).map_err(|error| StoreError::Invalid(error.to_string()))
}

/// Parses update-mode `multiagent` patch fail-closed via `ma-domain`.
pub(crate) fn parse_update_multiagent_patch(value: &Value) -> Result<MultiagentPatch, StoreError> {
    parse_update_patch(value).map_err(|error| StoreError::Invalid(error.to_string()))
}

/// Returns sorted, deduplicated referenced agent ids (excluding `self`) for a create spec.
pub(crate) fn create_referenced_ids(spec: &SubagentsSpec) -> Vec<String> {
    match spec {
        SubagentsSpec::Disabled => Vec::new(),
        SubagentsSpec::Enabled {
            predefined_agents, ..
        } => {
            let mut ids: Vec<String> = predefined_agents
                .iter()
                .filter_map(|entry| match entry {
                    PredefinedAgentInput::Agent { id, .. } => Some(id.clone()),
                    PredefinedAgentInput::SelfRef => None,
                })
                .collect();
            ids.sort();
            ids.dedup();
            ids
        }
    }
}

/// Locks the coordinator and referenced roster members in deterministic sorted id order.
pub(crate) async fn lock_update_agents_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    coordinator_id: &str,
    patch: Option<&MultiagentPatch>,
) -> Result<(Option<LockedAgent>, HashMap<String, LockedAgent>), StoreError> {
    let mut lock_ids = patch
        .map(MultiagentPatch::referenced_ids)
        .unwrap_or_default();
    lock_ids.push(coordinator_id.to_owned());
    lock_ids.sort();
    lock_ids.dedup();
    let mut coordinator = None;
    let mut members = HashMap::new();
    for lock_id in &lock_ids {
        if lock_id == coordinator_id {
            coordinator =
                lock_agent_row_tx(tx, workspace_id, lock_id, AgentRowLock::Update).await?;
            if let Some(row) = &coordinator {
                members.insert(lock_id.clone(), row.clone());
            }
        } else if let Some(row) =
            lock_agent_row_tx(tx, workspace_id, lock_id, AgentRowLock::KeyShare).await?
        {
            members.insert(lock_id.clone(), row);
        }
    }
    Ok((coordinator, members))
}

/// Resolves a create-mode [`SubagentsSpec`] into the canonical persisted `multiagent_20261001` JSON.
pub(crate) async fn resolve_create_multiagent_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    coordinator_id: &str,
    coordinator_version: i32,
    spec: &SubagentsSpec,
    locked: &HashMap<String, LockedAgent>,
) -> Result<Value, StoreError> {
    let subagents = match spec {
        SubagentsSpec::Disabled => ResolvedSubagents::Disabled,
        SubagentsSpec::Enabled {
            inline_agents,
            predefined_agents,
        } => {
            let resolved = resolve_entries_tx(
                tx,
                workspace_id,
                coordinator_id,
                coordinator_version,
                predefined_agents,
                locked,
            )
            .await?;
            ResolvedSubagents::Enabled {
                inline_agents: *inline_agents,
                predefined_agents: resolved,
            }
        }
    };
    Ok(ResolvedAgentMultiagent {
        subagents,
        workflows: DisabledOnly,
        advisor: DisabledOnly,
    }
    .to_json())
}

/// Merges an update patch against the stored `multiagent` config and resolves any replaced roster.
pub(crate) async fn resolve_update_multiagent_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    coordinator_id: &str,
    coordinator_version: i32,
    existing_multiagent: Option<&Value>,
    patch: MultiagentPatch,
    locked: &HashMap<String, LockedAgent>,
) -> Result<Value, StoreError> {
    let merged: MergedMultiagent = apply_update(existing_multiagent, patch)
        .map_err(|error| StoreError::Invalid(error.to_string()))?;
    let subagents = match merged.subagents {
        MergedSubagents::Disabled => ResolvedSubagents::Disabled,
        MergedSubagents::Enabled {
            inline_agents,
            predefined_agents,
        } => {
            let refs = match predefined_agents {
                PredefinedSource::Preserved(refs) => refs,
                PredefinedSource::Replace(inputs) => {
                    resolve_entries_tx(
                        tx,
                        workspace_id,
                        coordinator_id,
                        coordinator_version,
                        &inputs,
                        locked,
                    )
                    .await?
                }
            };
            ResolvedSubagents::Enabled {
                inline_agents,
                predefined_agents: refs,
            }
        }
    };
    Ok(ResolvedAgentMultiagent {
        subagents,
        workflows: merged.workflows,
        advisor: merged.advisor,
    }
    .to_json())
}

async fn resolve_entries_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    coordinator_id: &str,
    coordinator_version: i32,
    entries: &[PredefinedAgentInput],
    locked: &HashMap<String, LockedAgent>,
) -> Result<Vec<ResolvedAgentRef>, StoreError> {
    let mut needed_configs: Vec<(String, i32)> = Vec::new();
    let mut seen_configs = HashSet::new();
    for entry in entries {
        if let PredefinedAgentInput::Agent { id, version } = entry
            && let Some(row) = locked.get(id)
            && row.archived_at.is_none()
        {
            let pinned = version.unwrap_or(row.latest_version);
            if seen_configs.insert((id.clone(), pinned)) {
                needed_configs.push((id.clone(), pinned));
            }
        }
    }
    let mut configs: HashMap<(String, i32), Value> = HashMap::new();
    if !needed_configs.is_empty() {
        let agent_ids: Vec<String> = needed_configs.iter().map(|(id, _)| id.clone()).collect();
        let versions: Vec<i32> = needed_configs.iter().map(|(_, version)| *version).collect();
        let rows: Vec<(String, i32, Value)> = sqlx::query_as(
            "SELECT v.agent_id, v.version, v.config \
             FROM unnest($2::text[], $3::integer[]) AS kv(agent_id, version) \
             JOIN agent_versions v \
               ON v.workspace_id = $1 AND v.agent_id = kv.agent_id \
              AND v.version = kv.version",
        )
        .bind(workspace_id)
        .bind(&agent_ids)
        .bind(&versions)
        .fetch_all(&mut **tx)
        .await?;
        for (agent_id, version, config) in rows {
            configs.insert((agent_id, version), config);
        }
    }
    let mut resolved = Vec::with_capacity(entries.len());
    let mut seen_ids = HashSet::with_capacity(entries.len());
    for entry in entries {
        let (agent_id, version) = match entry {
            PredefinedAgentInput::SelfRef => (coordinator_id.to_owned(), coordinator_version),
            PredefinedAgentInput::Agent { id, version } => {
                let row = locked.get(id).ok_or_else(|| {
                    StoreError::Invalid(format!(
                        "multiagent predefined_agents references agent {id:?}, which does not exist in this workspace"
                    ))
                })?;
                if row.archived_at.is_some() {
                    return Err(StoreError::Invalid(format!(
                        "multiagent predefined_agents references archived agent {id:?}"
                    )));
                }
                let pinned = version.unwrap_or(row.latest_version);
                let snapshot = configs
                    .get(&(id.clone(), pinned))
                    .cloned()
                    .ok_or_else(|| {
                        StoreError::Invalid(format!(
                            "multiagent predefined_agents references missing agent version {id:?}@{pinned}"
                        ))
                    })?;
                if snapshot
                    .get("multiagent")
                    .is_some_and(|value| !value.is_null())
                {
                    return Err(StoreError::Invalid(format!(
                        "multiagent predefined_agents member {id:?} must not define multiagent (depth limit 1)"
                    )));
                }
                (id.clone(), pinned)
            }
        };
        if !seen_ids.insert(agent_id.clone()) {
            return Err(StoreError::Invalid(format!(
                "multiagent predefined_agents resolves duplicate agent id {agent_id:?}"
            )));
        }
        resolved.push(ResolvedAgentRef {
            id: agent_id,
            version,
        });
    }
    Ok(resolved)
}
