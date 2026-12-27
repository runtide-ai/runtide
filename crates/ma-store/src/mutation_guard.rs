// SPDX-License-Identifier: Apache-2.0

//! Shared Workspace lock, archive, role, and pending-invitation helpers for
//! membership/invitation/principal mutations.

use std::collections::HashSet;

use ma_domain::ErrorCode;
use sqlx::{PgConnection, Row};
use time::OffsetDateTime;

use crate::StoreError;

/// Locks the Workspace row `FOR UPDATE` (canonical first lock) and rejects a
/// missing or archived Workspace.
pub(crate) async fn lock_workspace_for_mutation(
    connection: &mut PgConnection,
    workspace_id: &str,
) -> Result<(), StoreError> {
    let archived_at: Option<Option<OffsetDateTime>> =
        sqlx::query_scalar("SELECT archived_at FROM workspaces WHERE id = $1 FOR UPDATE")
            .bind(workspace_id)
            .fetch_optional(&mut *connection)
            .await?;
    match archived_at {
        None => Err(StoreError::NotFound),
        Some(Some(_)) => Err(StoreError::forbidden(
            ErrorCode::WorkspaceArchived,
            "workspace is archived",
        )),
        Some(None) => Ok(()),
    }
}

/// Locks the Workspace row `FOR SHARE` (conflicting with archive `FOR UPDATE`)
/// and returns `Some(archived)` or `None` when the Workspace row is missing.
pub(crate) async fn lock_workspace_archived_share(
    connection: &mut PgConnection,
    workspace_id: &str,
) -> Result<Option<bool>, StoreError> {
    let archived_at: Option<Option<OffsetDateTime>> =
        sqlx::query_scalar("SELECT archived_at FROM workspaces WHERE id = $1 FOR SHARE")
            .bind(workspace_id)
            .fetch_optional(&mut *connection)
            .await?;
    Ok(archived_at.map(|value| value.is_some()))
}

/// Locks the Workspace row `FOR SHARE` and rejects a missing or archived
/// Workspace before creating new sessions, turns, or work.
pub(crate) async fn lock_workspace_for_new_work(
    connection: &mut PgConnection,
    workspace_id: &str,
) -> Result<(), StoreError> {
    match lock_workspace_archived_share(connection, workspace_id).await? {
        None => Err(StoreError::NotFound),
        Some(true) => Err(StoreError::forbidden(
            ErrorCode::WorkspaceArchived,
            "workspace is archived",
        )),
        Some(false) => Ok(()),
    }
}

/// Reads the Workspace archive state without locking.
pub(crate) async fn workspace_is_archived(
    connection: &mut PgConnection,
    workspace_id: &str,
) -> Result<bool, StoreError> {
    let archived_at: Option<Option<OffsetDateTime>> =
        sqlx::query_scalar("SELECT archived_at FROM workspaces WHERE id = $1")
            .bind(workspace_id)
            .fetch_optional(&mut *connection)
            .await?;
    Ok(matches!(archived_at, Some(Some(_))))
}

/// Reads the Workspace archive state without locking and rejects archived
/// Workspaces for admin read projections.
pub(crate) async fn ensure_workspace_readable(
    connection: &mut PgConnection,
    workspace_id: &str,
) -> Result<(), StoreError> {
    let archived_at: Option<Option<OffsetDateTime>> =
        sqlx::query_scalar("SELECT archived_at FROM workspaces WHERE id = $1")
            .bind(workspace_id)
            .fetch_optional(&mut *connection)
            .await?;
    match archived_at {
        None => Err(StoreError::NotFound),
        Some(Some(_)) => Err(StoreError::forbidden(
            ErrorCode::WorkspaceArchived,
            "workspace is archived",
        )),
        Some(None) => Ok(()),
    }
}

/// Returns the role assignments of a principal ordered highest-first.
pub(crate) async fn principal_roles(
    connection: &mut PgConnection,
    workspace_id: &str,
    principal_id: &str,
) -> Result<Vec<String>, StoreError> {
    sqlx::query_scalar(
        "SELECT role FROM principal_roles \
         WHERE workspace_id = $1 AND principal_id = $2 \
         ORDER BY runtide_role_rank(role) DESC, role ASC",
    )
    .bind(workspace_id)
    .bind(principal_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(StoreError::from)
}

/// Marks a principal disabled at `now()` unless it is already disabled.
///
/// Returns the number of rows updated (`0` when the principal does not exist in
/// the workspace).
pub(crate) async fn disable_principal(
    connection: &mut PgConnection,
    workspace_id: &str,
    principal_id: &str,
) -> Result<u64, StoreError> {
    let result = sqlx::query(
        "UPDATE principals SET disabled_at = COALESCE(disabled_at, now()) \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(workspace_id)
    .bind(principal_id)
    .execute(&mut *connection)
    .await?;
    Ok(result.rows_affected())
}

/// Grants `role` to a principal without failing when the assignment already exists.
///
/// Returns the number of rows inserted (`0` when the role was already held).
pub(crate) async fn grant_principal_role_if_absent(
    connection: &mut PgConnection,
    workspace_id: &str,
    principal_id: &str,
    role: &str,
) -> Result<u64, StoreError> {
    let result = sqlx::query(
        "INSERT INTO principal_roles (principal_id, workspace_id, role) \
         VALUES ($1, $2, $3) \
         ON CONFLICT (principal_id, workspace_id, role) DO NOTHING",
    )
    .bind(principal_id)
    .bind(workspace_id)
    .bind(role)
    .execute(&mut *connection)
    .await?;
    Ok(result.rows_affected())
}

/// Revokes pending invitations created by `principal_id` so removed or demoted
/// inviters cannot leave usable pending tokens. Locks `workspace_invitations`
/// rows before memberships/principals per the canonical lock order.
pub(crate) async fn invalidate_pending_invitations(
    connection: &mut PgConnection,
    workspace_id: &str,
    principal_id: &str,
) -> Result<u64, StoreError> {
    let result = sqlx::query(
        "UPDATE workspace_invitations \
         SET revoked_at = COALESCE(revoked_at, now()), updated_at = now() \
         WHERE workspace_id = $1 AND created_by_principal_id = $2 \
           AND accepted_at IS NULL AND revoked_at IS NULL",
    )
    .bind(workspace_id)
    .bind(principal_id)
    .execute(&mut *connection)
    .await?;
    Ok(result.rows_affected())
}

/// Deduplicates and orders principal ids before locking `principals` rows.
pub(crate) fn sorted_unique_ids<'a>(ids: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut ordered: Vec<String> = ids
        .into_iter()
        .filter(|id| !id.is_empty())
        .filter(|id| seen.insert((*id).to_owned()))
        .map(str::to_owned)
        .collect();
    ordered.sort();
    ordered
}

/// Reads `(id, kind, display_name, disabled_at)` for locked principal rows.
pub(crate) struct LockedPrincipal {
    pub id: String,
    pub kind: String,
    pub disabled_at: Option<OffsetDateTime>,
}

pub(crate) async fn lock_principals(
    connection: &mut PgConnection,
    workspace_id: &str,
    ids: &[String],
) -> Result<Vec<LockedPrincipal>, StoreError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        "SELECT id, kind, disabled_at \
         FROM principals \
         WHERE workspace_id = $1 AND id = ANY($2::text[]) \
         ORDER BY id FOR UPDATE",
    )
    .bind(workspace_id)
    .bind(ids)
    .fetch_all(&mut *connection)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(LockedPrincipal {
                id: row.try_get("id")?,
                kind: row.try_get("kind")?,
                disabled_at: row.try_get("disabled_at")?,
            })
        })
        .collect()
}
