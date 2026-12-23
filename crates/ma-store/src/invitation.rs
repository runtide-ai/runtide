// SPDX-License-Identifier: Apache-2.0

//! Workspace invitation issuance, listing, revocation, and shared predicates.

use base64::Engine;
use ma_domain::ErrorCode;
use ma_domain::identity::{Permission, Role};
use serde_json::json;
use sqlx::{PgConnection, Row};
use time::{Duration, OffsetDateTime};

use crate::authority::ActorAuthority;
use crate::identity_global::{count_active_human_owners, map_identity_function_error};
use crate::mutation_guard::{
    ensure_workspace_readable, lock_workspace_for_mutation, principal_roles,
};
use crate::{Store, StoreError};

const INVITATION_TOKEN_BYTES: usize = 32;
const INVITATION_TTL_DAYS: i64 = 7;
const INVITATION_SUMMARY_COLUMNS: &str =
    "id, workspace_id, role, created_by_display_name, expires_at, created_at";
const REVOKED_INVITATION_STATUS_COLUMNS: &str = "'revoked'::text AS status, revoked_at";

/// Result of minting an invitation; `token` is plaintext and returned once.
#[derive(Clone)]
pub struct IssuedInvitation {
    /// Invitation record id (`invt_...`).
    pub id: String,
    /// Owning Workspace.
    pub workspace_id: String,
    /// Invited role.
    pub role: String,
    /// Expiry timestamp.
    pub expires_at: OffsetDateTime,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// One-time plaintext token.
    pub token: String,
}

impl std::fmt::Debug for IssuedInvitation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IssuedInvitation")
            .field("id", &self.id)
            .field("workspace_id", &self.workspace_id)
            .field("role", &self.role)
            .field("expires_at", &self.expires_at)
            .field("created_at", &self.created_at)
            .field("token", &"<redacted>")
            .finish()
    }
}

/// Pending/expired/revoked invitation summary without token material.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct WorkspaceInvitationSummary {
    /// Invitation id.
    pub id: String,
    /// Owning Workspace.
    pub workspace_id: String,
    /// Invitation role.
    pub role: String,
    /// Creator display snapshot.
    pub created_by_display_name: String,
    /// Expiry timestamp.
    pub expires_at: OffsetDateTime,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Computed status (`pending`, `expired`, `revoked`).
    pub status: String,
    /// Revocation timestamp, when revoked.
    pub revoked_at: Option<OffsetDateTime>,
}

/// Lookup state values for a token holder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvitationLookupState {
    /// Token is valid and the identity is not yet an active member.
    Pending,
    /// Token expired.
    Expired,
    /// Token was revoked.
    Revoked,
    /// Token was already consumed.
    Used,
    /// Workspace is archived.
    WorkspaceArchived,
    /// Inviter can no longer issue this role.
    InviterIneligible,
    /// Caller is already an active member of the Workspace.
    AlreadyMember,
}

impl InvitationLookupState {
    /// Stable wire value.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Expired => "expired",
            Self::Revoked => "revoked",
            Self::Used => "used",
            Self::WorkspaceArchived => "workspace_archived",
            Self::InviterIneligible => "inviter_ineligible",
            Self::AlreadyMember => "already_member",
        }
    }
}

/// Non-consuming invitation lookup metadata.
#[derive(Debug, Clone)]
pub struct InvitationLookup {
    /// Invitation id.
    pub invitation_id: String,
    /// Bound Workspace id.
    pub workspace_id: String,
    /// Bound Workspace name.
    pub workspace_name: String,
    /// Invited role.
    pub role: String,
    /// Expiry timestamp.
    pub expires_at: OffsetDateTime,
    /// Computed lookup state.
    pub state: InvitationLookupState,
}

/// Successful invitation acceptance result.
#[derive(Debug, Clone)]
pub struct AcceptedInvitation {
    /// Joined Workspace id.
    pub workspace_id: String,
    /// Joined Workspace name.
    pub workspace_name: String,
    /// Effective role after acceptance.
    pub role: String,
    /// Current human Workspace principal id.
    pub principal_id: String,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct InvitationLookupRow {
    pub(crate) invitation_id: String,
    pub(crate) workspace_id: String,
    pub(crate) workspace_name: String,
    pub(crate) workspace_archived_at: Option<OffsetDateTime>,
    pub(crate) role: String,
    pub(crate) expires_at: OffsetDateTime,
    pub(crate) revoked_at: Option<OffsetDateTime>,
    pub(crate) accepted_at: Option<OffsetDateTime>,
    pub(crate) created_by_principal_id: String,
}

#[derive(Debug, Clone)]
pub(crate) struct InviterInfo {
    pub(crate) eligible: bool,
    pub(crate) display_name: String,
    pub(crate) user_id: Option<String>,
}

/// Generates a 256-bit random invitation token and its SHA-256 hash.
pub fn generate_invitation_token() -> Result<(String, Vec<u8>), StoreError> {
    let mut bytes = [0u8; INVITATION_TOKEN_BYTES];
    getrandom::getrandom(&mut bytes).map_err(|error| StoreError::Crypto(error.to_string()))?;
    let token = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let hash = hash_invitation_token(&token);
    Ok((token, hash))
}

/// Hashes a presented invitation token with SHA-256.
#[must_use]
pub fn hash_invitation_token(token: &str) -> Vec<u8> {
    crate::identity::hash_secret(token)
}

pub(crate) fn unavailable() -> StoreError {
    StoreError::conflict(
        ErrorCode::InvitationUnavailable,
        "invitation is unavailable",
    )
}

pub(crate) fn validate_invitation_role(role: &str) -> Result<Role, StoreError> {
    match Role::parse(role) {
        Some(role @ (Role::Owner | Role::Admin | Role::Developer)) => Ok(role),
        _ => Err(StoreError::Invalid(
            "invitation role must be owner, admin, or developer".to_owned(),
        )),
    }
}

/// Shared `inviter_can_invite` predicate used by create, lookup, and accept.
pub(crate) async fn inviter_info(
    connection: &mut PgConnection,
    workspace_id: &str,
    inviter_principal_id: &str,
    invited_role: Role,
) -> Result<InviterInfo, StoreError> {
    let row = sqlx::query(
        "SELECT p.kind, p.display_name, p.disabled_at, m.user_id, m.removed_at \
         FROM principals p \
         LEFT JOIN workspace_memberships m \
           ON m.workspace_id = p.workspace_id AND m.principal_id = p.id \
         WHERE p.workspace_id = $1 AND p.id = $2",
    )
    .bind(workspace_id)
    .bind(inviter_principal_id)
    .fetch_optional(&mut *connection)
    .await?;
    let Some(row) = row else {
        return Ok(InviterInfo {
            eligible: false,
            display_name: String::new(),
            user_id: None,
        });
    };
    let kind: String = row.try_get("kind")?;
    let display_name: String = row.try_get("display_name")?;
    let disabled_at: Option<OffsetDateTime> = row.try_get("disabled_at")?;
    let membership_user_id: Option<String> = row.try_get("user_id")?;
    let membership_removed_at: Option<OffsetDateTime> = row.try_get("removed_at")?;
    if disabled_at.is_some() {
        return Ok(InviterInfo {
            eligible: false,
            display_name,
            user_id: None,
        });
    }
    let inviter_role =
        Role::highest(principal_roles(&mut *connection, workspace_id, inviter_principal_id).await?);
    let Some(inviter_role) = inviter_role else {
        return Ok(InviterInfo {
            eligible: false,
            display_name,
            user_id: None,
        });
    };
    let human_active = if kind == "user" {
        membership_user_id.is_some() && membership_removed_at.is_none()
    } else {
        true
    };
    let owner_count = count_active_human_owners(&mut *connection, workspace_id, None).await?;
    let role_permits = match (inviter_role, invited_role) {
        (Role::Owner, Role::Owner) => owner_count == 0,
        (Role::Owner, Role::Admin | Role::Developer) => owner_count > 0,
        (Role::Admin, Role::Developer) => owner_count > 0,
        _ => false,
    };
    Ok(InviterInfo {
        eligible: human_active && role_permits,
        display_name,
        user_id: if kind == "user" {
            membership_user_id
        } else {
            None
        },
    })
}

pub(crate) async fn locate_invitation(
    store: &Store,
    token_hash: &[u8],
) -> Result<Option<InvitationLookupRow>, StoreError> {
    sqlx::query_as::<_, InvitationLookupRow>(
        "SELECT invitation_id, workspace_id, workspace_name, workspace_archived_at, \
                role, expires_at, revoked_at, accepted_at, created_by_principal_id \
         FROM runtide_invitation_lookup($1)",
    )
    .bind(token_hash)
    .fetch_optional(store.pool())
    .await
    .map_err(map_identity_function_error)
}

impl Store {
    /// Creates a one-time invitation for the authority's current Workspace.
    pub async fn create_invitation(
        &self,
        authority: &ActorAuthority,
        invitation_id: &str,
        invited_role: &str,
    ) -> Result<IssuedInvitation, StoreError> {
        let workspace_id = authority.workspace_id.clone();
        authority.require_workspace_admin(&workspace_id, Permission::WorkspaceAdmin)?;
        let invited_role = validate_invitation_role(invited_role)?;
        let inviter_principal_id = authority
            .principal_id
            .clone()
            .ok_or_else(|| StoreError::Forbidden("inviter principal is required".to_owned()))?;
        let mut tx = self.begin_scoped_tx(&workspace_id).await?;
        lock_workspace_for_mutation(&mut tx, &workspace_id).await?;
        let owner_count = count_active_human_owners(&mut tx, &workspace_id, None).await?;
        if owner_count == 0 && invited_role != Role::Owner {
            return Err(StoreError::conflict(
                ErrorCode::OwnerBootstrapRequired,
                "owner bootstrap invitation is required while the workspace has no human owner",
            ));
        }
        if owner_count > 0 && invited_role == Role::Owner {
            return Err(StoreError::conflict(
                ErrorCode::OwnerInvitationNotAllowed,
                "owner invitations are not allowed once a human owner exists",
            ));
        }
        let inviter =
            inviter_info(&mut tx, &workspace_id, &inviter_principal_id, invited_role).await?;
        if !inviter.eligible {
            return Err(StoreError::Forbidden(
                "inviter is not eligible to invite this role".to_owned(),
            ));
        }
        let (token, token_hash) = generate_invitation_token()?;
        let expires_at = OffsetDateTime::now_utc() + Duration::days(INVITATION_TTL_DAYS);
        let row = sqlx::query(
            "INSERT INTO workspace_invitations \
             (id, workspace_id, role, token_hash, created_by_user_id, \
              created_by_principal_id, created_by_display_name, expires_at, created_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now()) \
             RETURNING created_at",
        )
        .bind(invitation_id)
        .bind(&workspace_id)
        .bind(invited_role.as_str())
        .bind(&token_hash)
        .bind(&inviter.user_id)
        .bind(&inviter_principal_id)
        .bind(&inviter.display_name)
        .bind(expires_at)
        .fetch_one(&mut *tx)
        .await?;
        let created_at: OffsetDateTime = row.try_get("created_at")?;
        self.append_audit_with_details(
            &mut tx,
            &workspace_id,
            &authority.audit_actor,
            "invitation.create",
            Some("invitation"),
            Some(invitation_id),
            "success",
            None,
            Some(&json!({"role": invited_role.as_str()})),
        )
        .await?;
        tx.commit().await?;
        Ok(IssuedInvitation {
            id: invitation_id.to_owned(),
            workspace_id,
            role: invited_role.as_str().to_owned(),
            expires_at,
            created_at,
            token,
        })
    }

    /// Lists unaccepted and unrevoked invitations, including expired rows.
    pub async fn list_invitations(
        &self,
        authority: &ActorAuthority,
    ) -> Result<Vec<WorkspaceInvitationSummary>, StoreError> {
        let workspace_id = authority.workspace_id.clone();
        authority.require_workspace_admin(&workspace_id, Permission::WorkspaceAdmin)?;
        let mut tx = self.begin_scoped_tx(&workspace_id).await?;
        ensure_workspace_readable(&mut tx, &workspace_id).await?;
        let query = format!(
            "SELECT {INVITATION_SUMMARY_COLUMNS}, \
                    CASE WHEN expires_at <= now() THEN 'expired' ELSE 'pending' END AS status, \
                    NULL::timestamptz AS revoked_at \
             FROM workspace_invitations \
             WHERE workspace_id = $1 AND accepted_at IS NULL AND revoked_at IS NULL \
             ORDER BY created_at DESC, id DESC"
        );
        let rows = sqlx::query_as::<_, WorkspaceInvitationSummary>(&query)
            .bind(&workspace_id)
            .fetch_all(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(rows)
    }

    /// Revokes a pending invitation subject to the owner/admin role matrix.
    pub async fn revoke_invitation(
        &self,
        authority: &ActorAuthority,
        invitation_id: &str,
    ) -> Result<WorkspaceInvitationSummary, StoreError> {
        let workspace_id = authority.workspace_id.clone();
        authority.require_workspace_admin(&workspace_id, Permission::WorkspaceAdmin)?;
        let mut tx = self.begin_scoped_tx(&workspace_id).await?;
        lock_workspace_for_mutation(&mut tx, &workspace_id).await?;
        let row = sqlx::query(
            "SELECT role, accepted_at, revoked_at \
             FROM workspace_invitations \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(&workspace_id)
        .bind(invitation_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            return Err(StoreError::NotFound);
        };
        let role: String = row.try_get("role")?;
        let accepted_at: Option<OffsetDateTime> = row.try_get("accepted_at")?;
        let revoked_at: Option<OffsetDateTime> = row.try_get("revoked_at")?;
        if accepted_at.is_some() {
            return Err(StoreError::Conflict(
                "invitation has already been accepted".to_owned(),
            ));
        }
        let invited_role = validate_invitation_role(&role)?;
        match authority.role {
            Role::Owner => {}
            Role::Admin if invited_role == Role::Developer => {}
            Role::Admin => {
                return Err(StoreError::Forbidden(
                    "admin may revoke developer invitations only".to_owned(),
                ));
            }
            Role::Developer | Role::Viewer => {
                return Err(StoreError::Forbidden(
                    "credential role does not allow invitation revocation".to_owned(),
                ));
            }
        }
        let summary = if revoked_at.is_some() {
            let query = format!(
                "SELECT {INVITATION_SUMMARY_COLUMNS}, {REVOKED_INVITATION_STATUS_COLUMNS} \
                 FROM workspace_invitations WHERE workspace_id = $1 AND id = $2"
            );
            sqlx::query_as::<_, WorkspaceInvitationSummary>(&query)
                .bind(&workspace_id)
                .bind(invitation_id)
                .fetch_one(&mut *tx)
                .await?
        } else {
            let query = format!(
                "UPDATE workspace_invitations \
                 SET revoked_at = now(), updated_at = now() \
                 WHERE workspace_id = $1 AND id = $2 \
                 RETURNING {INVITATION_SUMMARY_COLUMNS}, {REVOKED_INVITATION_STATUS_COLUMNS}"
            );
            let updated = sqlx::query_as::<_, WorkspaceInvitationSummary>(&query)
                .bind(&workspace_id)
                .bind(invitation_id)
                .fetch_one(&mut *tx)
                .await?;
            self.append_audit(
                &mut tx,
                &workspace_id,
                &authority.audit_actor,
                "invitation.revoke",
                Some("invitation"),
                Some(invitation_id),
                "success",
                None,
            )
            .await?;
            updated
        };
        tx.commit().await?;
        Ok(summary)
    }
}
