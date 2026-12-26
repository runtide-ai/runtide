// SPDX-License-Identifier: Apache-2.0

//! Authority-checked principal creation, disabling, and role mutations.

use ma_domain::ErrorCode;
use ma_domain::identity::{Permission, Role};
use sqlx::{PgConnection, Row};
use time::OffsetDateTime;

use crate::authority::ActorAuthority;
use crate::identity_global::{count_active_human_owners, validate_principal_identity};
use crate::mutation_guard::{
    invalidate_pending_invitations, lock_workspace_for_mutation, principal_roles,
};
use crate::principal::{NewPrincipal, PrincipalRecord, PrincipalRoleRecord, fetch_principal};
use crate::{Store, StoreError, map_unique_conflict};

struct TargetPrincipal {
    kind: String,
    disabled_at: Option<OffsetDateTime>,
    has_membership: bool,
    roles: Vec<String>,
}

async fn target_principal(
    connection: &mut PgConnection,
    workspace_id: &str,
    principal_id: &str,
) -> Result<Option<TargetPrincipal>, StoreError> {
    let row = sqlx::query(
        "SELECT p.kind, p.disabled_at, \
                EXISTS ( \
                    SELECT 1 FROM workspace_memberships m \
                     WHERE m.workspace_id = p.workspace_id AND m.principal_id = p.id \
                ) AS has_membership \
         FROM principals p \
         WHERE p.workspace_id = $1 AND p.id = $2",
    )
    .bind(workspace_id)
    .bind(principal_id)
    .fetch_optional(&mut *connection)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    Ok(Some(TargetPrincipal {
        kind: row.try_get("kind")?,
        disabled_at: row.try_get("disabled_at")?,
        has_membership: row.try_get("has_membership")?,
        roles: principal_roles(&mut *connection, workspace_id, principal_id).await?,
    }))
}

async fn lock_membership_if_present(
    connection: &mut PgConnection,
    workspace_id: &str,
    principal_id: &str,
) -> Result<(), StoreError> {
    sqlx::query(
        "SELECT removed_at FROM workspace_memberships \
         WHERE workspace_id = $1 AND principal_id = $2 FOR UPDATE",
    )
    .bind(workspace_id)
    .bind(principal_id)
    .fetch_optional(&mut *connection)
    .await?;
    Ok(())
}

async fn lock_principal_row(
    connection: &mut PgConnection,
    workspace_id: &str,
    principal_id: &str,
) -> Result<(), StoreError> {
    sqlx::query_scalar::<_, String>(
        "SELECT id FROM principals \
         WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
    )
    .bind(workspace_id)
    .bind(principal_id)
    .fetch_optional(&mut *connection)
    .await?
    .ok_or(StoreError::NotFound)?;
    Ok(())
}

impl Store {
    /// Creates a non-human Workspace principal and optionally grants its
    /// initial role. Human principals enter only through Workspace creation or
    /// invitation acceptance.
    pub async fn create_principal(
        &self,
        workspace_id: &str,
        principal_id: &str,
        new: NewPrincipal<'_>,
        authority: &ActorAuthority,
    ) -> Result<PrincipalRecord, StoreError> {
        authority.require_workspace_admin(workspace_id, Permission::PrincipalManage)?;
        if new.kind == "user" {
            return Err(StoreError::invalid(
                ErrorCode::HumanPrincipalViaInvitationRequired,
                "human principals must be created through workspace creation or invitation acceptance",
            ));
        }
        if !matches!(new.kind, "service_account" | "system") {
            return Err(StoreError::Invalid(
                "principal kind must be user, service_account, or system".to_owned(),
            ));
        }
        let display_name = new.display_name.trim();
        if display_name.is_empty() || display_name.len() > 255 {
            return Err(StoreError::Invalid(
                "principal display_name must be 1-255 characters".to_owned(),
            ));
        }
        let (identity_provider, external_subject) =
            validate_principal_identity(new.kind, new.identity_provider, new.external_subject)?;
        if new.role == Some(Role::Owner) && !authority.allows(Permission::AssignOwner) {
            return Err(StoreError::Forbidden(
                "owner principal requires owner permission".to_owned(),
            ));
        }
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        lock_workspace_for_mutation(&mut tx, workspace_id).await?;
        let inserted = sqlx::query(
            "INSERT INTO principals \
             (id, organization_id, workspace_id, kind, display_name, \
              identity_provider, external_subject) \
             SELECT $1, w.organization_id, w.id, $2, $3, $4, $5 \
             FROM workspaces w WHERE w.id = $6",
        )
        .bind(principal_id)
        .bind(new.kind)
        .bind(display_name)
        .bind(identity_provider)
        .bind(external_subject)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            map_unique_conflict(error, "principal identity already exists in this workspace")
        })?;
        if inserted.rows_affected() == 0 {
            return Err(StoreError::NotFound);
        }
        if let Some(role) = new.role {
            sqlx::query(
                "INSERT INTO principal_roles (principal_id, workspace_id, role) \
                 VALUES ($1, $2, $3) \
                 ON CONFLICT (principal_id, workspace_id, role) DO NOTHING",
            )
            .bind(principal_id)
            .bind(workspace_id)
            .bind(role.as_str())
            .execute(&mut *tx)
            .await?;
        }
        let record = fetch_principal(&mut tx, workspace_id, principal_id)
            .await?
            .ok_or(StoreError::NotFound)?;
        self.append_audit(
            &mut tx,
            workspace_id,
            &authority.audit_actor,
            "principal.create",
            Some("principal"),
            Some(principal_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(record)
    }

    /// Disables a non-human principal. Mapped human principals and principals
    /// with linked memberships must be removed through member removal.
    pub async fn disable_principal(
        &self,
        workspace_id: &str,
        principal_id: &str,
        authority: &ActorAuthority,
    ) -> Result<PrincipalRecord, StoreError> {
        authority.require_workspace_admin(workspace_id, Permission::PrincipalManage)?;
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        lock_workspace_for_mutation(&mut tx, workspace_id).await?;
        let target = target_principal(&mut tx, workspace_id, principal_id)
            .await?
            .ok_or(StoreError::NotFound)?;
        if target.kind == "user" || target.has_membership {
            return Err(StoreError::conflict(
                ErrorCode::UseMemberRemoval,
                "human members must be removed through member removal",
            ));
        }
        if target.roles.iter().any(|role| role == "owner") {
            if !authority.allows(Permission::AssignOwner) {
                return Err(StoreError::Forbidden(
                    "owner principal requires owner permission".to_owned(),
                ));
            }
            let other_active_human_owner =
                count_active_human_owners(&mut tx, workspace_id, Some(principal_id)).await? > 0;
            if !other_active_human_owner {
                return Err(StoreError::Conflict(
                    "workspace must retain at least one owner".to_owned(),
                ));
            }
        }
        // Lock order: workspaces (held) -> invitations -> principals.
        invalidate_pending_invitations(&mut tx, workspace_id, principal_id).await?;
        lock_principal_row(&mut tx, workspace_id, principal_id).await?;
        let updated = sqlx::query(
            "UPDATE principals SET disabled_at = COALESCE(disabled_at, now()) \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(principal_id)
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() == 0 {
            return Err(StoreError::NotFound);
        }
        let actor_user_id =
            crate::sharing::actor_user_id(&mut tx, workspace_id, authority.principal_id.as_deref())
                .await?;
        crate::sharing::revoke_grants_for_removed_principal_tx(
            self,
            &mut tx,
            workspace_id,
            principal_id,
            authority.principal_id.as_deref(),
            actor_user_id.as_deref(),
            &authority.audit_actor,
        )
        .await?;
        let record = fetch_principal(&mut tx, workspace_id, principal_id)
            .await?
            .ok_or(StoreError::NotFound)?;
        self.append_audit(
            &mut tx,
            workspace_id,
            &authority.audit_actor,
            "principal.disable",
            Some("principal"),
            Some(principal_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(record)
    }

    /// Grants a role to a Workspace principal under authority rules. Human
    /// owner role grants and any modification of human roles by non-owners are
    /// rejected. A grant only adds a role and never lowers privilege, so it
    /// does not invalidate pending invitations; revocation and member removal
    /// invalidate pending invitations created by the principal.
    pub async fn grant_principal_role(
        &self,
        workspace_id: &str,
        principal_id: &str,
        role: Role,
        authority: &ActorAuthority,
    ) -> Result<PrincipalRoleRecord, StoreError> {
        authority.require_workspace_admin(workspace_id, Permission::RoleManage)?;
        if role == Role::Owner && !authority.allows(Permission::AssignOwner) {
            return Err(StoreError::Forbidden(
                "owner role requires owner permission".to_owned(),
            ));
        }
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        lock_workspace_for_mutation(&mut tx, workspace_id).await?;
        let target = target_principal(&mut tx, workspace_id, principal_id)
            .await?
            .ok_or(StoreError::NotFound)?;
        if target.kind == "user" {
            if role == Role::Owner || target.roles.iter().any(|item| item == "owner") {
                return Err(StoreError::conflict(
                    ErrorCode::OwnerRoleImmutable,
                    "human owner role is immutable",
                ));
            }
            if !authority.allows(Permission::AssignOwner) {
                return Err(StoreError::Forbidden(
                    "only an owner may modify human member roles".to_owned(),
                ));
            }
            lock_membership_if_present(&mut tx, workspace_id, principal_id).await?;
        }
        lock_principal_row(&mut tx, workspace_id, principal_id).await?;
        if target.disabled_at.is_some() {
            return Err(StoreError::Invalid("principal is disabled".to_owned()));
        }
        let inserted = sqlx::query(
            "INSERT INTO principal_roles (principal_id, workspace_id, role) \
             VALUES ($1, $2, $3) \
             ON CONFLICT (principal_id, workspace_id, role) DO NOTHING",
        )
        .bind(principal_id)
        .bind(workspace_id)
        .bind(role.as_str())
        .execute(&mut *tx)
        .await?;
        let record = sqlx::query_as::<_, PrincipalRoleRecord>(
            "SELECT principal_id, workspace_id, role, created_at \
             FROM principal_roles \
             WHERE workspace_id = $1 AND principal_id = $2 AND role = $3",
        )
        .bind(workspace_id)
        .bind(principal_id)
        .bind(role.as_str())
        .fetch_one(&mut *tx)
        .await?;
        if inserted.rows_affected() > 0 {
            self.append_audit(
                &mut tx,
                workspace_id,
                &authority.audit_actor,
                "principal.role.grant",
                Some("principal"),
                Some(principal_id),
                "success",
                None,
            )
            .await?;
        }
        tx.commit().await?;
        Ok(record)
    }

    /// Revokes a role from a Workspace principal under authority rules.
    /// Human owner role revocation is rejected; demoting a human member
    /// invalidates its pending invitations.
    pub async fn revoke_principal_role(
        &self,
        workspace_id: &str,
        principal_id: &str,
        role: Role,
        authority: &ActorAuthority,
    ) -> Result<PrincipalRoleRecord, StoreError> {
        authority.require_workspace_admin(workspace_id, Permission::RoleManage)?;
        if role == Role::Owner && !authority.allows(Permission::AssignOwner) {
            return Err(StoreError::Forbidden(
                "owner role requires owner permission".to_owned(),
            ));
        }
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        lock_workspace_for_mutation(&mut tx, workspace_id).await?;
        let target = target_principal(&mut tx, workspace_id, principal_id)
            .await?
            .ok_or(StoreError::NotFound)?;
        if target.kind == "user" {
            if role == Role::Owner || target.roles.iter().any(|item| item == "owner") {
                return Err(StoreError::conflict(
                    ErrorCode::OwnerRoleImmutable,
                    "human owner role is immutable",
                ));
            }
            if !authority.allows(Permission::AssignOwner) {
                return Err(StoreError::Forbidden(
                    "only an owner may modify human member roles".to_owned(),
                ));
            }
        }
        // Lock order: workspaces (held) -> invitations -> memberships -> principals.
        invalidate_pending_invitations(&mut tx, workspace_id, principal_id).await?;
        if target.kind == "user" {
            lock_membership_if_present(&mut tx, workspace_id, principal_id).await?;
        }
        lock_principal_row(&mut tx, workspace_id, principal_id).await?;
        if role == Role::Owner
            && target.disabled_at.is_none()
            && target.roles.iter().any(|item| item == "owner")
        {
            let other_active_human_owner =
                count_active_human_owners(&mut tx, workspace_id, Some(principal_id)).await? > 0;
            if !other_active_human_owner {
                return Err(StoreError::Conflict(
                    "workspace must retain at least one owner".to_owned(),
                ));
            }
        }
        let record = sqlx::query_as::<_, PrincipalRoleRecord>(
            "DELETE FROM principal_roles \
             WHERE workspace_id = $1 AND principal_id = $2 AND role = $3 \
             RETURNING principal_id, workspace_id, role, created_at",
        )
        .bind(workspace_id)
        .bind(principal_id)
        .bind(role.as_str())
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        self.append_audit(
            &mut tx,
            workspace_id,
            &authority.audit_actor,
            "principal.role.revoke",
            Some("principal"),
            Some(principal_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(record)
    }
}
