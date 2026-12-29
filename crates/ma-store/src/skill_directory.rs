// SPDX-License-Identifier: Apache-2.0

//! Workspace-scoped skill directory collision detection using the shared domain
//! sanitization rules so upload validation and hydration cannot disagree.

use ma_domain::sanitize_skill_directory;
use sqlx::{Postgres, Transaction};

use crate::StoreError;

/// Rejects a skill directory whose sanitized, case-insensitive name is already
/// used by another skill in the workspace.
///
/// Other versions of the same skill (`skill_id`) may keep or change their
/// directory freely; cross-skill collisions are rejected with a typed conflict.
pub(crate) async fn ensure_skill_directory_available_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    skill_id: Option<&str>,
    directory: &str,
) -> Result<(), StoreError> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!("skill_directory:{workspace_id}"))
        .execute(&mut **tx)
        .await?;
    let existing: Vec<(String, String)> = sqlx::query_as(
        "SELECT DISTINCT skill_id, directory FROM skill_versions WHERE workspace_id = $1",
    )
    .bind(workspace_id)
    .fetch_all(&mut **tx)
    .await?;
    let target = sanitize_skill_directory(directory).to_lowercase();
    for (existing_skill_id, existing_directory) in existing {
        if skill_id.is_some_and(|id| id == existing_skill_id) {
            continue;
        }
        if sanitize_skill_directory(&existing_directory).to_lowercase() == target {
            return Err(StoreError::Conflict(format!(
                "skill directory {target:?} is already used by another skill; rename the bundle top-level directory and upload again"
            )));
        }
    }
    Ok(())
}
