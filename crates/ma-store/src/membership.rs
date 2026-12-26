// SPDX-License-Identifier: Apache-2.0

//! User-level Workspace listing/creation, Workspace access projections, and
//! human member removal.

use ma_domain::ErrorCode;
use ma_domain::identity::{Permission, Role};
use serde_json::json;
use sqlx::{PgConnection, Row};
use time::OffsetDateTime;

use crate::authority::ActorAuthority;
use crate::identity::{WorkspaceRow, canonical_workspace_principal_id};
use crate::identity_global::{
    WorkspaceMember, map_identity_function_error, validate_principal_identity,
};
use crate::mutation_guard::{
    ensure_workspace_readable, invalidate_pending_invitations, lock_workspace_for_mutation,
    principal_roles,
};
use crate::{Store, StoreError, map_unique_conflict_code};

/// Active user-level Workspace membership projection.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct UserWorkspaceMembership {
    /// Workspace identifier.
    pub workspace_id: String,
    /// Workspace name.
    pub workspace_name: String,
    /// Archive timestamp, when archived.
    pub archived_at: Option<OffsetDateTime>,
    /// Effective role from `principal_roles`.
    pub role: Option<String>,
    /// First membership link timestamp.
    pub created_at: OffsetDateTime,
    /// Current membership join timestamp.
    pub joined_at: OffsetDateTime,
}

/// Resolved Workspace and principal access for context responses.
#[derive(Debug, Clone)]
pub struct WorkspaceAccess {
    /// Workspace row including archive state.
    pub workspace: WorkspaceRow,
    /// Human or API-key principal id.
    pub principal_id: String,
    /// Principal kind (`user`, `service_account`, `system`).
    pub principal_kind: String,
    /// Principal display name.
    pub principal_display_name: String,
    /// Effective roles from `principal_roles`, highest-first.
    pub roles: Vec<String>,
    /// Global user id for human membership access, `None` for API keys.
    pub user_id: Option<String>,
}

/// Result of removing a non-owner human member.
#[derive(Debug, Clone)]
pub struct RemovedMember {
    /// Global user id.
    pub user_id: String,
    /// Disabled human principal id.
    pub principal_id: String,
    /// Effective roles that were attached to the principal.
    pub roles: Vec<String>,
    /// Membership removal timestamp.
    pub removed_at: OffsetDateTime,
}

fn validate_member_authority(
    authority: &ActorAuthority,
    permission: Permission,
) -> Result<String, StoreError> {
    let workspace_id = authority.workspace_id.clone();
    authority.require_workspace_admin(&workspace_id, permission)?;
    Ok(workspace_id)
}

async fn fetch_workspace_row(
    connection: &mut PgConnection,
    workspace_id: &str,
) -> Result<Option<WorkspaceRow>, StoreError> {
    sqlx::query_as::<_, WorkspaceRow>(
        "SELECT id, name, created_at, archived_at FROM workspaces WHERE id = $1",
    )
    .bind(workspace_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(StoreError::from)
}

impl Store {
    /// Lists the caller's active human Workspace memberships, including
    /// archived Workspaces. Removed memberships are excluded.
    pub async fn list_user_workspaces(
        &self,
        user_id: &str,
    ) -> Result<Vec<UserWorkspaceMembership>, StoreError> {
        sqlx::query_as::<_, UserWorkspaceMembership>(
            "SELECT workspace_id, workspace_name, archived_at, role, created_at, joined_at \
             FROM runtide_workspace_membership_list($1)",
        )
        .bind(user_id)
        .fetch_all(self.pool())
        .await
        .map_err(map_identity_function_error)
    }

    /// Creates a Workspace with its canonical owner service principal, human
    /// owner principal, active membership, and audit rows in one transaction.
    pub async fn create_workspace(
        &self,
        workspace_id: &str,
        name: &str,
        user_id: &str,
        issuer: &str,
        subject: &str,
        display_name: &str,
    ) -> Result<WorkspaceRow, StoreError> {
        let trimmed = crate::identity::validate_workspace_name(name)?;
        let display_name = display_name.trim();
        if display_name.is_empty() || display_name.len() > 255 {
            return Err(StoreError::Invalid(
                "member display_name must be 1-255 characters".to_owned(),
            ));
        }
        let (identity_provider, external_subject) =
            validate_principal_identity("user", Some(issuer), Some(subject))?;
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let workspace = sqlx::query_as::<_, WorkspaceRow>(
            "INSERT INTO workspaces (id, name) VALUES ($1, $2) \
             RETURNING id, name, created_at, archived_at",
        )
        .bind(workspace_id)
        .bind(trimmed)
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| {
            map_unique_conflict_code(
                error,
                ErrorCode::WorkspaceNameConflict,
                "workspace name already exists",
            )
        })?;
        let canonical_id = canonical_workspace_principal_id(&mut *tx, &workspace.id).await?;
        sqlx::query(
            "INSERT INTO principals (id, organization_id, workspace_id, kind, display_name) \
             SELECT $1, w.organization_id, w.id, 'service_account', \
                    'Workspace service principal' \
             FROM workspaces w WHERE w.id = $2",
        )
        .bind(&canonical_id)
        .bind(&workspace.id)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO principal_roles (principal_id, workspace_id, role) \
             VALUES ($1, $2, 'owner')",
        )
        .bind(&canonical_id)
        .bind(&workspace.id)
        .execute(&mut *tx)
        .await?;

        let human_principal_id = format!("prin_{}", uuid::Uuid::now_v7().simple());
        sqlx::query(
            "INSERT INTO principals \
             (id, organization_id, workspace_id, kind, display_name, \
              identity_provider, external_subject) \
             SELECT $1, w.organization_id, w.id, 'user', $2, $3, $4 \
             FROM workspaces w WHERE w.id = $5",
        )
        .bind(&human_principal_id)
        .bind(display_name)
        .bind(identity_provider)
        .bind(external_subject)
        .bind(&workspace.id)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO principal_roles (principal_id, workspace_id, role) \
             VALUES ($1, $2, 'owner')",
        )
        .bind(&human_principal_id)
        .bind(&workspace.id)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO workspace_memberships (workspace_id, user_id, principal_id) \
             VALUES ($1, $2, $3)",
        )
        .bind(&workspace.id)
        .bind(user_id)
        .bind(&human_principal_id)
        .execute(&mut *tx)
        .await?;
        let actor = format!("user:{user_id}");
        self.append_audit(
            &mut tx,
            &workspace.id,
            &actor,
            "workspace.create",
            Some("workspace"),
            Some(&workspace.id),
            "success",
            None,
        )
        .await?;
        self.append_audit(
            &mut tx,
            &workspace.id,
            &actor,
            "principal.create",
            Some("principal"),
            Some(&human_principal_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(workspace)
    }

    /// Resolves an active human membership for a user in a Workspace,
    /// including archived Workspaces (context/list read-only exemptions).
    pub async fn get_active_human_workspace_access(
        &self,
        workspace_id: &str,
        user_id: &str,
    ) -> Result<Option<WorkspaceAccess>, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query(
            "SELECT m.principal_id, p.kind, p.display_name \
             FROM workspace_memberships m \
             JOIN principals p \
               ON p.workspace_id = m.workspace_id AND p.id = m.principal_id \
             WHERE m.workspace_id = $1 AND m.user_id = $2 \
               AND m.removed_at IS NULL AND p.kind = 'user' AND p.disabled_at IS NULL",
        )
        .bind(workspace_id)
        .bind(user_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let Some(workspace) = fetch_workspace_row(&mut tx, workspace_id).await? else {
            return Ok(None);
        };
        let principal_id: String = row.try_get("principal_id")?;
        let roles = principal_roles(&mut tx, workspace_id, &principal_id).await?;
        tx.commit().await?;
        Ok(Some(WorkspaceAccess {
            workspace,
            principal_id,
            principal_kind: row.try_get("kind")?,
            principal_display_name: row.try_get("display_name")?,
            roles,
            user_id: Some(user_id.to_owned()),
        }))
    }

    /// Resolves the principal attached to a Workspace API key (or the canonical
    /// Workspace service principal for an unbound key) for context responses.
    pub async fn get_workspace_access_for_principal(
        &self,
        workspace_id: &str,
        principal_id: Option<&str>,
    ) -> Result<Option<WorkspaceAccess>, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let principal_id = match principal_id {
            Some(principal_id) => principal_id.to_owned(),
            None => canonical_workspace_principal_id(&mut *tx, workspace_id).await?,
        };
        let row = sqlx::query(
            "SELECT kind, display_name FROM principals \
             WHERE workspace_id = $1 AND id = $2 AND disabled_at IS NULL",
        )
        .bind(workspace_id)
        .bind(&principal_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let Some(workspace) = fetch_workspace_row(&mut tx, workspace_id).await? else {
            return Ok(None);
        };
        let roles = principal_roles(&mut tx, workspace_id, &principal_id).await?;
        tx.commit().await?;
        Ok(Some(WorkspaceAccess {
            workspace,
            principal_id,
            principal_kind: row.try_get("kind")?,
            principal_display_name: row.try_get("display_name")?,
            roles,
            user_id: None,
        }))
    }

    /// Lists active human members for an owner/admin authority and rejects
    /// archived Workspaces.
    pub async fn list_workspace_members_for_authority(
        &self,
        authority: &ActorAuthority,
    ) -> Result<Vec<WorkspaceMember>, StoreError> {
        let workspace_id = validate_member_authority(authority, Permission::WorkspaceAdmin)?;
        let mut tx = self.begin_scoped_tx(&workspace_id).await?;
        ensure_workspace_readable(&mut tx, &workspace_id).await?;
        let members = sqlx::query_as::<_, WorkspaceMember>(
            "SELECT user_id, principal_id, display_name, email, roles, status, \
                    created_at, joined_at \
             FROM runtide_workspace_member_list()",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(map_identity_function_error)?;
        tx.commit().await?;
        Ok(members)
    }

    /// Removes a non-owner human membership: revokes pending invitations
    /// created by the member, deactivates the membership, disables the human
    /// principal, and revokes principal-bound Workspace API keys.
    pub async fn remove_workspace_member(
        &self,
        authority: &ActorAuthority,
        principal_id: &str,
    ) -> Result<RemovedMember, StoreError> {
        let workspace_id = validate_member_authority(authority, Permission::PrincipalManage)?;
        let mut tx = self.begin_scoped_tx(&workspace_id).await?;
        lock_workspace_for_mutation(&mut tx, &workspace_id).await?;
        let target = sqlx::query(
            "SELECT m.user_id, m.removed_at, p.kind, p.disabled_at \
             FROM workspace_memberships m \
             JOIN principals p \
               ON p.workspace_id = m.workspace_id AND p.id = m.principal_id \
             WHERE m.workspace_id = $1 AND m.principal_id = $2",
        )
        .bind(&workspace_id)
        .bind(principal_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(target) = target else {
            return Err(StoreError::NotFound);
        };
        let user_id: String = target.try_get("user_id")?;
        let kind: String = target.try_get("kind")?;
        let removed_at: Option<OffsetDateTime> = target.try_get("removed_at")?;
        let disabled_at: Option<OffsetDateTime> = target.try_get("disabled_at")?;
        if kind != "user" || removed_at.is_some() || disabled_at.is_some() {
            return Err(StoreError::NotFound);
        }
        let roles = principal_roles(&mut tx, &workspace_id, principal_id).await?;
        let target_role = Role::highest(&roles);
        if target_role == Some(Role::Owner) {
            return Err(StoreError::conflict(
                ErrorCode::OwnerRoleImmutable,
                "human owner cannot be removed",
            ));
        }
        match authority.role {
            Role::Owner => {}
            Role::Admin if target_role == Some(Role::Developer) => {}
            Role::Admin => {
                return Err(StoreError::Forbidden(
                    "admin may remove developer members only".to_owned(),
                ));
            }
            Role::Developer | Role::Viewer => {
                return Err(StoreError::Forbidden(
                    "credential role does not allow member removal".to_owned(),
                ));
            }
        }

        // Canonical lock order: workspaces (held) -> invitations -> memberships -> principals.
        invalidate_pending_invitations(&mut tx, &workspace_id, principal_id).await?;
        sqlx::query(
            "SELECT removed_at FROM workspace_memberships \
             WHERE workspace_id = $1 AND principal_id = $2 FOR UPDATE",
        )
        .bind(&workspace_id)
        .bind(principal_id)
        .fetch_one(&mut *tx)
        .await?;
        let target_disabled: Option<OffsetDateTime> = sqlx::query_scalar(
            "SELECT disabled_at FROM principals \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(&workspace_id)
        .bind(principal_id)
        .fetch_one(&mut *tx)
        .await?;
        if target_disabled.is_some() {
            return Err(StoreError::NotFound);
        }
        let removed_at: OffsetDateTime = sqlx::query_scalar(
            "UPDATE workspace_memberships \
             SET removed_at = COALESCE(removed_at, now()) \
             WHERE workspace_id = $1 AND principal_id = $2 \
             RETURNING removed_at",
        )
        .bind(&workspace_id)
        .bind(principal_id)
        .fetch_one(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE principals SET disabled_at = COALESCE(disabled_at, now()) \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&workspace_id)
        .bind(principal_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE api_keys SET revoked_at = COALESCE(revoked_at, now()) \
             WHERE workspace_id = $1 AND principal_id = $2 AND revoked_at IS NULL",
        )
        .bind(&workspace_id)
        .bind(principal_id)
        .execute(&mut *tx)
        .await?;
        let actor_user_id = crate::sharing::actor_user_id(
            &mut tx,
            &workspace_id,
            authority.principal_id.as_deref(),
        )
        .await?;
        crate::sharing::revoke_grants_for_removed_principal_tx(
            self,
            &mut tx,
            &workspace_id,
            principal_id,
            authority.principal_id.as_deref(),
            actor_user_id.as_deref(),
            &authority.audit_actor,
        )
        .await?;
        self.append_audit_with_details(
            &mut tx,
            &workspace_id,
            &authority.audit_actor,
            "member.remove",
            Some("principal"),
            Some(principal_id),
            "success",
            None,
            Some(&json!({"shared_workspace_keys_remain": true})),
        )
        .await?;
        tx.commit().await?;
        Ok(RemovedMember {
            user_id,
            principal_id: principal_id.to_owned(),
            roles,
            removed_at,
        })
    }
}
