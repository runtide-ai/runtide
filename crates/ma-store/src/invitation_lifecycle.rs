// SPDX-License-Identifier: Apache-2.0

//! Invitation lookup and atomic acceptance.

use ma_domain::identity::Role;
use ma_domain::{ErrorCode, UserAuthContext};
use serde_json::json;
use sqlx::{PgConnection, Postgres, Row, Transaction};
use time::OffsetDateTime;

use crate::identity_global::validate_principal_identity;
use crate::invitation::{
    AcceptedInvitation, InvitationLookup, InvitationLookupState, hash_invitation_token,
    inviter_info, locate_invitation, unavailable, validate_invitation_role,
};
use crate::mutation_guard::{lock_principals, principal_roles, sorted_unique_ids};
use crate::{Store, StoreError};

#[derive(Debug, Clone, sqlx::FromRow)]
struct InvitationAcceptRow {
    id: String,
    role: String,
    token_hash: Vec<u8>,
    expires_at: OffsetDateTime,
    revoked_at: Option<OffsetDateTime>,
    accepted_at: Option<OffsetDateTime>,
    created_by_principal_id: String,
}

#[derive(Debug, Clone)]
struct MembershipLock {
    user_id: String,
    principal_id: String,
    removed_at: Option<OffsetDateTime>,
}

async fn active_membership_principal(
    connection: &mut PgConnection,
    workspace_id: &str,
    user_id: &str,
) -> Result<Option<String>, StoreError> {
    sqlx::query_scalar(
        "SELECT m.principal_id \
         FROM workspace_memberships m \
         JOIN principals p \
           ON p.workspace_id = m.workspace_id AND p.id = m.principal_id \
         WHERE m.workspace_id = $1 AND m.user_id = $2 \
           AND m.removed_at IS NULL AND p.kind = 'user' AND p.disabled_at IS NULL",
    )
    .bind(workspace_id)
    .bind(user_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(StoreError::from)
}

async fn consume_invitation(
    connection: &mut PgConnection,
    workspace_id: &str,
    invitation_id: &str,
    user_id: &str,
) -> Result<(), StoreError> {
    let updated = sqlx::query(
        "UPDATE workspace_invitations \
         SET accepted_at = now(), accepted_by_user_id = $3, updated_at = now() \
         WHERE workspace_id = $1 AND id = $2 \
           AND accepted_at IS NULL AND revoked_at IS NULL",
    )
    .bind(workspace_id)
    .bind(invitation_id)
    .bind(user_id)
    .execute(&mut *connection)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(unavailable());
    }
    Ok(())
}

impl Store {
    /// Non-consuming invitation lookup with deterministic state precedence.
    pub async fn lookup_invitation(
        &self,
        user_id: &str,
        token: &str,
    ) -> Result<InvitationLookup, StoreError> {
        let token_hash = hash_invitation_token(token);
        let Some(row) = locate_invitation(self, &token_hash).await? else {
            return Err(unavailable());
        };
        let Ok(role) = validate_invitation_role(&row.role) else {
            return Err(unavailable());
        };
        let now = OffsetDateTime::now_utc();
        let state = if row.accepted_at.is_some() {
            InvitationLookupState::Used
        } else if row.revoked_at.is_some() {
            InvitationLookupState::Revoked
        } else if row.expires_at <= now {
            InvitationLookupState::Expired
        } else if row.workspace_archived_at.is_some() {
            InvitationLookupState::WorkspaceArchived
        } else {
            let mut tx = self.begin_scoped_tx(&row.workspace_id).await?;
            let inviter = inviter_info(
                &mut tx,
                &row.workspace_id,
                &row.created_by_principal_id,
                role,
            )
            .await?;
            let state = if !inviter.eligible {
                InvitationLookupState::InviterIneligible
            } else if active_membership_principal(&mut tx, &row.workspace_id, user_id)
                .await?
                .is_some()
            {
                InvitationLookupState::AlreadyMember
            } else {
                InvitationLookupState::Pending
            };
            tx.commit().await?;
            state
        };
        Ok(InvitationLookup {
            invitation_id: row.invitation_id,
            workspace_id: row.workspace_id,
            workspace_name: row.workspace_name,
            role: role.as_str().to_owned(),
            expires_at: row.expires_at,
            state,
        })
    }

    /// Accepts an invitation atomically with canonical lock ordering and
    /// single-use token consumption.
    pub async fn accept_invitation(
        &self,
        user: &UserAuthContext,
        token: &str,
    ) -> Result<AcceptedInvitation, StoreError> {
        let token_hash = hash_invitation_token(token);
        let Some(located) = locate_invitation(self, &token_hash).await? else {
            return Err(unavailable());
        };
        let workspace_id = located.workspace_id;
        let mut tx = self.begin_scoped_tx(&workspace_id).await?;
        let workspace =
            sqlx::query("SELECT name, archived_at FROM workspaces WHERE id = $1 FOR UPDATE")
                .bind(&workspace_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(unavailable)?;
        let workspace_name: String = workspace.try_get("name")?;
        let archived_at: Option<OffsetDateTime> = workspace.try_get("archived_at")?;
        let invitation = sqlx::query_as::<_, InvitationAcceptRow>(
            "SELECT id, role, token_hash, expires_at, revoked_at, accepted_at, \
                    created_by_principal_id \
             FROM workspace_invitations \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(&workspace_id)
        .bind(&located.invitation_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(unavailable)?;
        if invitation.token_hash != token_hash {
            return Err(unavailable());
        }
        let invited_role = validate_invitation_role(&invitation.role).map_err(|_| unavailable())?;
        let now = OffsetDateTime::now_utc();
        if invitation.accepted_at.is_some()
            || invitation.revoked_at.is_some()
            || invitation.expires_at <= now
        {
            return Err(unavailable());
        }
        if archived_at.is_some() {
            return Err(StoreError::conflict(
                ErrorCode::WorkspaceArchived,
                "workspace is archived",
            ));
        }

        // Lock order: workspaces -> invitations -> memberships -> principals.
        let membership_rows = sqlx::query(
            "SELECT user_id, principal_id, removed_at \
             FROM workspace_memberships \
             WHERE workspace_id = $1 AND (principal_id = $2 OR user_id = $3) \
             ORDER BY user_id FOR UPDATE",
        )
        .bind(&workspace_id)
        .bind(&invitation.created_by_principal_id)
        .bind(&user.user_id)
        .fetch_all(&mut *tx)
        .await?;
        let memberships: Vec<MembershipLock> = membership_rows
            .into_iter()
            .map(|row| {
                Ok(MembershipLock {
                    user_id: row.try_get("user_id")?,
                    principal_id: row.try_get("principal_id")?,
                    removed_at: row.try_get("removed_at")?,
                })
            })
            .collect::<Result<_, sqlx::Error>>()?;
        let principal_ids = sorted_unique_ids(
            std::iter::once(invitation.created_by_principal_id.as_str())
                .chain(memberships.iter().map(|row| row.principal_id.as_str())),
        );
        let locked_principals = lock_principals(&mut tx, &workspace_id, &principal_ids).await?;
        let inviter = inviter_info(
            &mut tx,
            &workspace_id,
            &invitation.created_by_principal_id,
            invited_role,
        )
        .await?;
        if !inviter.eligible {
            return Err(unavailable());
        }
        let active_principal = memberships
            .iter()
            .find(|row| row.user_id == user.user_id && row.removed_at.is_none())
            .and_then(|row| {
                locked_principals
                    .iter()
                    .find(|principal| {
                        principal.id == row.principal_id
                            && principal.kind == "user"
                            && principal.disabled_at.is_none()
                    })
                    .map(|principal| principal.id.clone())
            });
        let accepted = if let Some(principal_id) = active_principal {
            self.accept_existing_member(
                &mut tx,
                &workspace_id,
                &workspace_name,
                &invitation.id,
                invited_role,
                user,
                &principal_id,
            )
            .await?
        } else {
            let existing_target = memberships
                .iter()
                .find(|row| row.user_id == user.user_id)
                .cloned();
            let old_principal = existing_target.as_ref().and_then(|existing| {
                locked_principals
                    .iter()
                    .find(|principal| {
                        principal.id == existing.principal_id
                            && principal.kind == "user"
                            && principal.disabled_at.is_none()
                    })
                    .map(|principal| principal.id.clone())
            });
            self.accept_new_member(
                &mut tx,
                &workspace_id,
                &workspace_name,
                &invitation.id,
                invited_role,
                user,
                existing_target.as_ref(),
                old_principal.as_deref(),
            )
            .await?
        };
        tx.commit().await?;
        Ok(accepted)
    }

    #[allow(clippy::too_many_arguments)]
    async fn accept_existing_member(
        &self,
        tx: &mut Transaction<'static, Postgres>,
        workspace_id: &str,
        workspace_name: &str,
        invitation_id: &str,
        invited_role: Role,
        user: &UserAuthContext,
        principal_id: &str,
    ) -> Result<AcceptedInvitation, StoreError> {
        let effective_role = if invited_role == Role::Owner {
            sqlx::query(
                "INSERT INTO principal_roles (principal_id, workspace_id, role) \
                 VALUES ($1, $2, 'owner') \
                 ON CONFLICT (principal_id, workspace_id, role) DO NOTHING",
            )
            .bind(principal_id)
            .bind(workspace_id)
            .execute(&mut **tx)
            .await?;
            Role::Owner
        } else {
            Role::highest(principal_roles(tx, workspace_id, principal_id).await?)
                .unwrap_or(invited_role)
        };
        consume_invitation(tx, workspace_id, invitation_id, &user.user_id).await?;
        self.append_audit_with_details(
            tx,
            workspace_id,
            &format!("user:{}", user.user_id),
            "invitation.accept",
            Some("invitation"),
            Some(invitation_id),
            "success",
            None,
            Some(&json!({"already_member": true, "role": effective_role.as_str()})),
        )
        .await?;
        Ok(AcceptedInvitation {
            workspace_id: workspace_id.to_owned(),
            workspace_name: workspace_name.to_owned(),
            role: effective_role.as_str().to_owned(),
            principal_id: principal_id.to_owned(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn accept_new_member(
        &self,
        tx: &mut Transaction<'static, Postgres>,
        workspace_id: &str,
        workspace_name: &str,
        invitation_id: &str,
        invited_role: Role,
        user: &UserAuthContext,
        existing_target: Option<&MembershipLock>,
        old_principal: Option<&str>,
    ) -> Result<AcceptedInvitation, StoreError> {
        if let Some(old_principal) = old_principal {
            sqlx::query(
                "UPDATE principals SET disabled_at = COALESCE(disabled_at, now()) \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(workspace_id)
            .bind(old_principal)
            .execute(&mut **tx)
            .await?;
        }
        let display_name = user.display_name.trim();
        if display_name.is_empty() || display_name.len() > 255 {
            return Err(StoreError::Invalid(
                "member display_name must be 1-255 characters".to_owned(),
            ));
        }
        let (identity_provider, external_subject) =
            validate_principal_identity("user", Some(&user.issuer), Some(&user.subject))?;
        let principal_id = format!("prin_{}", uuid::Uuid::now_v7().simple());
        sqlx::query(
            "INSERT INTO principals \
             (id, organization_id, workspace_id, kind, display_name, \
              identity_provider, external_subject) \
             SELECT $1, w.organization_id, w.id, 'user', $2, $3, $4 \
             FROM workspaces w WHERE w.id = $5",
        )
        .bind(&principal_id)
        .bind(display_name)
        .bind(identity_provider)
        .bind(external_subject)
        .bind(workspace_id)
        .execute(&mut **tx)
        .await?;
        sqlx::query(
            "INSERT INTO principal_roles (principal_id, workspace_id, role) \
             VALUES ($1, $2, $3)",
        )
        .bind(&principal_id)
        .bind(workspace_id)
        .bind(invited_role.as_str())
        .execute(&mut **tx)
        .await?;
        if existing_target.is_some() {
            sqlx::query(
                "UPDATE workspace_memberships \
                 SET principal_id = $3, removed_at = NULL, joined_at = now() \
                 WHERE workspace_id = $1 AND user_id = $2",
            )
            .bind(workspace_id)
            .bind(&user.user_id)
            .bind(&principal_id)
            .execute(&mut **tx)
            .await?;
        } else {
            sqlx::query(
                "INSERT INTO workspace_memberships (workspace_id, user_id, principal_id) \
                 VALUES ($1, $2, $3)",
            )
            .bind(workspace_id)
            .bind(&user.user_id)
            .bind(&principal_id)
            .execute(&mut **tx)
            .await?;
        }
        consume_invitation(tx, workspace_id, invitation_id, &user.user_id).await?;
        let actor = format!("user:{}", user.user_id);
        self.append_audit(
            tx,
            workspace_id,
            &actor,
            "invitation.accept",
            Some("invitation"),
            Some(invitation_id),
            "success",
            None,
        )
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            &actor,
            "principal.create",
            Some("principal"),
            Some(&principal_id),
            "success",
            None,
        )
        .await?;
        Ok(AcceptedInvitation {
            workspace_id: workspace_id.to_owned(),
            workspace_name: workspace_name.to_owned(),
            role: invited_role.as_str().to_owned(),
            principal_id,
        })
    }
}
