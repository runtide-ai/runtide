// SPDX-License-Identifier: Apache-2.0

//! Session resource, skill declaration, and memory access helpers.

use crate::skills::SkillVersionRow;
use crate::{Store, StoreError};

fn collect_declared_skills<'a>(value: &'a serde_json::Value, out: &mut Vec<&'a serde_json::Value>) {
    if let Some(array) = value.as_array() {
        for entry in array {
            collect_declared_skills(entry, out);
        }
    } else if let Some(object) = value.as_object() {
        if object
            .get("skill_id")
            .and_then(serde_json::Value::as_str)
            .is_some()
        {
            out.push(value);
            return;
        }
        for entry in object.values() {
            collect_declared_skills(entry, out);
        }
    }
}

impl Store {
    /// Checks whether a file is attached to the session as a session resource.
    pub async fn session_has_file(
        &self,
        workspace_id: &str,
        session_id: &str,
        file_id: &str,
    ) -> Result<bool, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let exists: Option<String> = sqlx::query_scalar(
            "SELECT id FROM session_resources \
             WHERE workspace_id = $1 AND session_id = $2 \
               AND type = 'file' AND file_id = $3",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(file_id)
        .fetch_optional(&mut *conn)
        .await?;
        Ok(exists.is_some())
    }

    /// Checks whether a skill is declared on the session's agent snapshot,
    /// including coordinator subagent skills. When `version` is supplied the
    /// declared entry must accept the resolved version row.
    pub async fn session_declares_skill(
        &self,
        workspace_id: &str,
        session_id: &str,
        skill_id: &str,
        version: Option<&SkillVersionRow>,
    ) -> Result<bool, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let snapshot: Option<Option<serde_json::Value>> = sqlx::query_scalar(
            "SELECT agent_snapshot FROM sessions WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *conn)
        .await?;
        let Some(Some(snapshot)) = snapshot else {
            return Ok(false);
        };
        let mut declared = Vec::new();
        collect_declared_skills(&snapshot, &mut declared);
        for skill in declared {
            if skill.get("skill_id").and_then(serde_json::Value::as_str) != Some(skill_id) {
                continue;
            }
            match version {
                None => return Ok(true),
                Some(row) => {
                    let declared_version = skill.get("version").and_then(serde_json::Value::as_str);
                    if declared_version.is_none()
                        || declared_version == Some("latest")
                        || declared_version == Some(row.version.as_str())
                        || declared_version == Some(row.id.as_str())
                    {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }

    /// Returns the session resource access mode for an attached memory store.
    pub async fn session_memory_access(
        &self,
        workspace_id: &str,
        session_id: &str,
        memory_store_id: &str,
    ) -> Result<Option<String>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let access: Option<String> = sqlx::query_scalar(
            "SELECT access FROM session_resources \
             WHERE workspace_id = $1 AND session_id = $2 \
               AND type = 'memory_store' AND memory_store_id = $3",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(memory_store_id)
        .fetch_optional(&mut *conn)
        .await?;
        Ok(access)
    }
}
