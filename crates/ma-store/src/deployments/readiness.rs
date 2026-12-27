// SPDX-License-Identifier: Apache-2.0

//! Deployment readiness checks: agent/version, skills, environment, resources,
//! and vaults, evaluated with bounded workspace-scoped aggregate queries.

use std::collections::{HashMap, HashSet};

use serde_json::Value;
use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;

use super::{DeploymentErrorType, DeploymentRow};
use crate::{Store, StoreError};

#[derive(FromRow)]
struct ReadinessBaseRow {
    agent_found: bool,
    agent_archived_at: Option<OffsetDateTime>,
    skill_config: Option<Value>,
    environment_found: bool,
    environment_archived_at: Option<OffsetDateTime>,
}

#[derive(FromRow)]
struct ReadinessLookupRow {
    kind: String,
    key: Option<String>,
    archived_at: Option<OffsetDateTime>,
    resource_index: Option<i32>,
}

struct ReadinessLookups {
    files: HashSet<String>,
    memory_stores: HashMap<String, Option<OffsetDateTime>>,
    secret_indices: HashSet<i32>,
    vaults: HashMap<String, Option<OffsetDateTime>>,
}

impl ReadinessLookups {
    fn from_rows(rows: Vec<ReadinessLookupRow>) -> Self {
        let mut lookups = Self {
            files: HashSet::new(),
            memory_stores: HashMap::new(),
            secret_indices: HashSet::new(),
            vaults: HashMap::new(),
        };
        for row in rows {
            match row.kind.as_str() {
                "file" => {
                    if let Some(key) = row.key {
                        lookups.files.insert(key);
                    }
                }
                "memory_store" => {
                    if let Some(key) = row.key {
                        lookups.memory_stores.insert(key, row.archived_at);
                    }
                }
                "github_repository" => {
                    if let Some(index) = row.resource_index {
                        lookups.secret_indices.insert(index);
                    }
                }
                "vault" => {
                    if let Some(key) = row.key {
                        lookups.vaults.insert(key, row.archived_at);
                    }
                }
                _ => {}
            }
        }
        lookups
    }
}

/// Checks whether a deployment can create sessions right now.
pub(super) async fn readiness_error_conn(
    conn: &mut PgConnection,
    workspace_id: &str,
    deployment: &DeploymentRow,
) -> Result<Option<DeploymentErrorType>, StoreError> {
    let base: ReadinessBaseRow = sqlx::query_as(
        "SELECT (a.id IS NOT NULL AND v.agent_id IS NOT NULL) AS agent_found, \
                a.archived_at AS agent_archived_at, \
                CASE WHEN v.workspace_id = $1 THEN v.config ELSE NULL END AS skill_config, \
                (e.id IS NOT NULL) AS environment_found, \
                e.archived_at AS environment_archived_at \
         FROM (SELECT 1) AS anchor \
         LEFT JOIN agents a ON a.workspace_id = $1 AND a.id = $2 \
         LEFT JOIN agent_versions v ON v.agent_id = a.id AND v.version = $3 \
         LEFT JOIN environments e ON e.workspace_id = $1 AND e.id = $4",
    )
    .bind(workspace_id)
    .bind(&deployment.agent_id)
    .bind(deployment.agent_version)
    .bind(&deployment.environment_id)
    .fetch_one(&mut *conn)
    .await?;
    if !base.agent_found || base.agent_archived_at.is_some() {
        return Ok(Some(DeploymentErrorType::AgentArchived));
    }
    if let Some(error) = check_skills(conn, workspace_id, base.skill_config.as_ref()).await? {
        return Ok(Some(error));
    }
    if !base.environment_found {
        return Ok(Some(DeploymentErrorType::EnvironmentNotFound));
    }
    if base.environment_archived_at.is_some() {
        return Ok(Some(DeploymentErrorType::EnvironmentArchived));
    }
    check_resources_and_vaults(conn, workspace_id, deployment).await
}

async fn check_skills(
    conn: &mut PgConnection,
    workspace_id: &str,
    skill_config: Option<&Value>,
) -> Result<Option<DeploymentErrorType>, StoreError> {
    let Some(skills) = skill_config
        .and_then(|config| config.get("skills"))
        .and_then(Value::as_array)
    else {
        return Ok(None);
    };
    let mut skill_ids: Vec<&str> = Vec::new();
    let mut versions: Vec<Option<&str>> = Vec::new();
    for skill in skills {
        if skill.get("type").and_then(Value::as_str) != Some("custom") {
            continue;
        }
        let Some(skill_id) = skill.get("skill_id").and_then(Value::as_str) else {
            return Ok(Some(DeploymentErrorType::SkillNotFound));
        };
        skill_ids.push(skill_id);
        versions.push(skill.get("version").and_then(Value::as_str));
    }
    if skill_ids.is_empty() {
        return Ok(None);
    }
    let missing: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM UNNEST($2::text[], $3::text[]) AS req(skill_id, version) \
         WHERE NOT EXISTS ( \
             SELECT 1 FROM skill_versions v \
             JOIN skills s ON s.id = v.skill_id AND s.workspace_id = v.workspace_id \
             WHERE v.workspace_id = $1 AND v.skill_id = req.skill_id \
               AND (req.version IS NULL OR v.version = req.version) \
         ) LIMIT 1",
    )
    .bind(workspace_id)
    .bind(&skill_ids)
    .bind(&versions)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(missing.map(|_| DeploymentErrorType::SkillNotFound))
}

async fn check_resources_and_vaults(
    conn: &mut PgConnection,
    workspace_id: &str,
    deployment: &DeploymentRow,
) -> Result<Option<DeploymentErrorType>, StoreError> {
    let mut file_ids: Vec<&str> = Vec::new();
    let mut memory_store_ids: Vec<&str> = Vec::new();
    let mut secret_indices: Vec<i32> = Vec::new();
    if let Some(resources) = deployment.resources.as_array() {
        for (index, resource) in resources.iter().enumerate() {
            let kind = resource.get("type").and_then(Value::as_str).unwrap_or("");
            match kind {
                "file" => {
                    if let Some(file_id) = resource.get("file_id").and_then(Value::as_str) {
                        file_ids.push(file_id);
                    }
                }
                "memory_store" => {
                    if let Some(store_id) = resource.get("memory_store_id").and_then(Value::as_str)
                    {
                        memory_store_ids.push(store_id);
                    }
                }
                "github_repository" => {
                    secret_indices.push(i32::try_from(index).unwrap_or(i32::MAX));
                }
                _ => {}
            }
        }
    }
    let rows: Vec<ReadinessLookupRow> = sqlx::query_as(
        "SELECT 'file'::text AS kind, f.id AS key, NULL::timestamptz AS archived_at, \
                NULL::int AS resource_index \
         FROM files f WHERE f.workspace_id = $1 AND f.id = ANY($2::text[]) \
         UNION ALL \
         SELECT 'memory_store', m.id, m.archived_at, NULL::int \
         FROM memory_stores m WHERE m.workspace_id = $1 AND m.id = ANY($3::text[]) \
         UNION ALL \
         SELECT 'github_repository', NULL::text, NULL::timestamptz, s.resource_index \
         FROM deployment_resource_secrets s \
         WHERE s.workspace_id = $1 AND s.deployment_id = $4 \
           AND s.resource_index = ANY($5::int4[]) \
         UNION ALL \
         SELECT 'vault', v.id, v.archived_at, NULL::int \
         FROM vaults v WHERE v.workspace_id = $1 AND v.id = ANY($6::text[])",
    )
    .bind(workspace_id)
    .bind(&file_ids)
    .bind(&memory_store_ids)
    .bind(&deployment.id)
    .bind(&secret_indices)
    .bind(&deployment.vault_ids)
    .fetch_all(&mut *conn)
    .await?;
    let lookups = ReadinessLookups::from_rows(rows);
    if let Some(resources) = deployment.resources.as_array() {
        for (index, resource) in resources.iter().enumerate() {
            let kind = resource.get("type").and_then(Value::as_str).unwrap_or("");
            let error = match kind {
                "file" => match resource.get("file_id").and_then(Value::as_str) {
                    Some(file_id) if lookups.files.contains(file_id) => continue,
                    _ => DeploymentErrorType::FileNotFound,
                },
                "memory_store" => {
                    let store_id = resource.get("memory_store_id").and_then(Value::as_str);
                    match store_id {
                        Some(store_id)
                            if matches!(lookups.memory_stores.get(store_id), Some(None)) =>
                        {
                            continue;
                        }
                        _ => DeploymentErrorType::MemoryStoreArchived,
                    }
                }
                "github_repository" => {
                    let index = i32::try_from(index).unwrap_or(i32::MAX);
                    if lookups.secret_indices.contains(&index) {
                        continue;
                    }
                    DeploymentErrorType::SessionResourceNotFound
                }
                _ => DeploymentErrorType::SessionResourceNotFound,
            };
            return Ok(Some(error));
        }
    }
    for vault_id in &deployment.vault_ids {
        match lookups.vaults.get(vault_id.as_str()) {
            None => return Ok(Some(DeploymentErrorType::VaultNotFound)),
            Some(Some(_)) => return Ok(Some(DeploymentErrorType::VaultArchived)),
            Some(None) => {}
        }
    }
    Ok(None)
}

impl Store {
    /// Checks whether a deployment can create sessions right now.
    pub async fn deployment_readiness_error(
        &self,
        workspace_id: &str,
        deployment: &DeploymentRow,
    ) -> Result<Option<DeploymentErrorType>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        readiness_error_conn(&mut conn, workspace_id, deployment).await
    }
}
