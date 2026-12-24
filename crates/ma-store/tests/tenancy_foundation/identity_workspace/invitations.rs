// SPDX-License-Identifier: Apache-2.0

use ma_domain::identity::Role;
use ma_domain::{AuthSource, ErrorCode, UserAuthContext};
use ma_store::authority::{ActorAuthority, CredentialSource};
use ma_store::invitation::{InvitationLookupState, hash_invitation_token};
use ma_store::{Store, StoreError};

use super::FIXTURE_ISSUER;
use crate::support::db::{connect_migrated, unique, with_temp_database};

pub(super) fn authority(workspace_id: &str, principal_id: &str, role: Role) -> ActorAuthority {
    ActorAuthority::new(
        workspace_id,
        Some(principal_id.to_owned()),
        role,
        role.scopes(),
        CredentialSource::WorkspaceApiKey,
    )
}

fn user_context(user_id: &str, subject: &str, display: &str) -> UserAuthContext {
    UserAuthContext {
        user_id: user_id.to_owned(),
        issuer: FIXTURE_ISSUER.to_owned(),
        subject: subject.to_owned(),
        display_name: display.to_owned(),
        email: None,
        auth_source: AuthSource::Oidc,
    }
}

pub(super) fn coded(error: StoreError) -> Option<&'static str> {
    match error {
        StoreError::InvalidCoded { code, .. }
        | StoreError::ForbiddenCoded { code, .. }
        | StoreError::ConflictCoded { code, .. }
        | StoreError::RateLimitedCoded { code, .. } => Some(code),
        _ => None,
    }
}

pub(super) async fn canonical_principal(
    store: &Store,
    workspace_id: &str,
) -> Result<String, String> {
    ma_store::identity::canonical_workspace_principal_id(store.pool(), workspace_id)
        .await
        .map_err(|error| error.to_string())
}

pub(super) async fn resolve_user(
    store: &Store,
    subject: &str,
    display: &str,
) -> Result<(String, UserAuthContext), String> {
    let resolved = store
        .resolve_oidc_identity(FIXTURE_ISSUER, subject, display)
        .await
        .map_err(|error| error.to_string())?;
    Ok((
        resolved.user_id.clone(),
        user_context(&resolved.user_id, subject, display),
    ))
}

async fn insert_legacy_member(
    store: &Store,
    workspace_id: &str,
    subject: &str,
    display: &str,
    role: &str,
) -> Result<(String, String), String> {
    let (user_id, _) = resolve_user(store, subject, display).await?;
    let principal_id = unique("prin_legacy_member");
    sqlx::query(
        "INSERT INTO principals \
         (id, organization_id, workspace_id, kind, display_name, \
          identity_provider, external_subject) \
         VALUES ($1, 'org_default', $2, 'user', $3, $4, $5)",
    )
    .bind(&principal_id)
    .bind(workspace_id)
    .bind(display)
    .bind(FIXTURE_ISSUER)
    .bind(subject)
    .execute(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    sqlx::query(
        "INSERT INTO principal_roles (principal_id, workspace_id, role) VALUES ($1, $2, $3)",
    )
    .bind(&principal_id)
    .bind(workspace_id)
    .bind(role)
    .execute(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    sqlx::query(
        "INSERT INTO workspace_memberships (workspace_id, user_id, principal_id) \
         VALUES ($1, $2, $3)",
    )
    .bind(workspace_id)
    .bind(&user_id)
    .bind(&principal_id)
    .execute(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    Ok((user_id, principal_id))
}

#[tokio::test]
async fn invitation_bootstrap_owner_lookup_used_and_precedence() {
    with_temp_database("runtide_identity_invite_bootstrap", |url| async move {
        let store = connect_migrated(&url)
            .await
            .map_err(|error| error.to_string())?;
        let workspace_id = unique("ws_inv_bootstrap");
        store
            .bootstrap_workspace(&workspace_id, &unique("key_bootstrap"), &workspace_id, true)
            .await
            .map_err(|error| error.to_string())?;
        let canonical = canonical_principal(&store, &workspace_id).await?;
        let service_owner = authority(&workspace_id, &canonical, Role::Owner);
        let admin_service = unique("prin_admin_service");
        store
            .create_principal(
                &workspace_id,
                &admin_service,
                ma_store::principal::NewPrincipal {
                    kind: "service_account",
                    display_name: "Admin Service",
                    identity_provider: None,
                    external_subject: None,
                    role: Some(Role::Admin),
                },
                &service_owner,
            )
            .await
            .map_err(|error| error.to_string())?;
        let admin_authority = authority(&workspace_id, &admin_service, Role::Admin);

        // Zero human owners: only owner bootstrap invitations are allowed.
        let developer = store
            .create_invitation(&service_owner, &unique("invt"), "developer")
            .await;
        if coded(developer.unwrap_err()) != Some(ErrorCode::OwnerBootstrapRequired.as_str()) {
            return Err("zero-owner non-owner invitation must require owner bootstrap".to_owned());
        }
        let admin_owner_attempt = store
            .create_invitation(&admin_authority, &unique("invt"), "owner")
            .await;
        if !matches!(admin_owner_attempt, Err(StoreError::Forbidden(_))) {
            return Err(format!(
                "non-owner service cannot invite owner: {admin_owner_attempt:?}"
            ));
        }

        let invitation_id = unique("invt_owner");
        let issued = store
            .create_invitation(&service_owner, &invitation_id, "owner")
            .await
            .map_err(|error| error.to_string())?;
        if issued.token.len() < 43 {
            return Err(format!(
                "invitation token must carry >=256 bits: {}",
                issued.token.len()
            ));
        }
        let ttl = issued.expires_at - issued.created_at;
        if ttl < time::Duration::days(7) - time::Duration::minutes(1)
            || ttl > time::Duration::days(7) + time::Duration::minutes(1)
        {
            return Err(format!("invitation ttl is not 7 days: {ttl:?}"));
        }
        let stored_hash: Vec<u8> =
            sqlx::query_scalar("SELECT token_hash FROM workspace_invitations WHERE id = $1")
                .bind(&invitation_id)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if stored_hash != hash_invitation_token(&issued.token) || stored_hash.len() != 32 {
            return Err("invitation must store only the SHA-256 token hash".to_owned());
        }
        let audit_text: Option<String> = sqlx::query_scalar(
            "SELECT COALESCE(string_agg(details::text, ' '), '') FROM audit_log \
             WHERE workspace_id = $1 AND action = 'invitation.create'",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if audit_text.as_deref().unwrap_or("").contains(&issued.token) {
            return Err("audit log must not contain invitation plaintext".to_owned());
        }
        let listed = store
            .list_invitations(&service_owner)
            .await
            .map_err(|error| error.to_string())?;
        if listed.len() != 1
            || listed[0].role != "owner"
            || listed[0].status != "pending"
            || listed[0].created_by_display_name != "Workspace service principal"
        {
            return Err(format!("unexpected pending invitation list: {listed:?}"));
        }

        let (_, bob) = resolve_user(&store, "inv-bob", "Invite Bob").await?;
        let first_lookup = store
            .lookup_invitation(&bob.user_id, &issued.token)
            .await
            .map_err(|error| error.to_string())?;
        if first_lookup.state != InvitationLookupState::Pending
            || first_lookup.workspace_id != workspace_id
        {
            return Err(format!("unexpected pending lookup: {first_lookup:?}"));
        }
        let second_lookup = store
            .lookup_invitation(&bob.user_id, &issued.token)
            .await
            .map_err(|error| error.to_string())?;
        if second_lookup.state != InvitationLookupState::Pending {
            return Err("lookup must not consume the token".to_owned());
        }
        let unknown = store
            .lookup_invitation(&bob.user_id, &unique("unknown-token"))
            .await
            .unwrap_err();
        if coded(unknown) != Some(ErrorCode::InvitationUnavailable.as_str()) {
            return Err("unknown token must be invitation_unavailable".to_owned());
        }

        let accepted = store
            .accept_invitation(&bob, &issued.token)
            .await
            .map_err(|error| error.to_string())?;
        if accepted.role != "owner" || accepted.workspace_id != workspace_id {
            return Err(format!("unexpected owner acceptance: {accepted:?}"));
        }
        let used = store
            .lookup_invitation(&bob.user_id, &issued.token)
            .await
            .map_err(|error| error.to_string())?;
        if used.state != InvitationLookupState::Used {
            return Err(format!("consumed token lookup must be used: {used:?}"));
        }
        let reused = store
            .accept_invitation(&bob, &issued.token)
            .await
            .unwrap_err();
        if coded(reused) != Some(ErrorCode::InvitationUnavailable.as_str()) {
            return Err("consumed token accept must be invitation_unavailable".to_owned());
        }

        let bob_access = store
            .get_active_human_workspace_access(&workspace_id, &bob.user_id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "accepted owner membership missing".to_owned())?;
        if bob_access.roles != vec!["owner".to_owned()] {
            return Err(format!("unexpected owner roles: {bob_access:?}"));
        }
        let bob_owner = authority(&workspace_id, &bob_access.principal_id, Role::Owner);
        let owner_invite = store
            .create_invitation(&bob_owner, &unique("invt"), "owner")
            .await;
        if coded(owner_invite.unwrap_err()) != Some(ErrorCode::OwnerInvitationNotAllowed.as_str()) {
            return Err("owner invitation must be rejected once owner exists".to_owned());
        }

        // Expired invitation in an archived Workspace reports expired first,
        // and accept returns invitation_unavailable (not workspace_archived).
        let expired_id = unique("invt_expired");
        let expired = store
            .create_invitation(&bob_owner, &expired_id, "developer")
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query(
            "UPDATE workspace_invitations SET expires_at = now() - interval '1 minute' \
             WHERE id = $1",
        )
        .bind(&expired_id)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        sqlx::query("UPDATE workspaces SET archived_at = now() WHERE id = $1")
            .bind(&workspace_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        let (_, carol) = resolve_user(&store, "inv-carol", "Invite Carol").await?;
        let expired_lookup = store
            .lookup_invitation(&carol.user_id, &expired.token)
            .await
            .map_err(|error| error.to_string())?;
        if expired_lookup.state != InvitationLookupState::Expired {
            return Err(format!("expired must precede archived: {expired_lookup:?}"));
        }
        let expired_accept = store
            .accept_invitation(&carol, &expired.token)
            .await
            .unwrap_err();
        if coded(expired_accept) != Some(ErrorCode::InvitationUnavailable.as_str()) {
            return Err("expired archived accept must be invitation_unavailable".to_owned());
        }
        sqlx::query("UPDATE workspaces SET archived_at = NULL WHERE id = $1")
            .bind(&workspace_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        let live = store
            .create_invitation(&bob_owner, &unique("invt"), "developer")
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query("UPDATE workspaces SET archived_at = now() WHERE id = $1")
            .bind(&workspace_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        let archived_lookup = store
            .lookup_invitation(&carol.user_id, &live.token)
            .await
            .map_err(|error| error.to_string())?;
        if archived_lookup.state != InvitationLookupState::WorkspaceArchived {
            return Err(format!("archived state missing: {archived_lookup:?}"));
        }
        let archived_accept = store
            .accept_invitation(&carol, &live.token)
            .await
            .unwrap_err();
        if coded(archived_accept) != Some(ErrorCode::WorkspaceArchived.as_str()) {
            return Err("archived accept must return workspace_archived conflict".to_owned());
        }
        let archived_create = store
            .create_invitation(&bob_owner, &unique("invt"), "developer")
            .await
            .unwrap_err();
        if coded(archived_create) != Some(ErrorCode::WorkspaceArchived.as_str()) {
            return Err("archived create must return workspace_archived".to_owned());
        }
        let archived_list = store.list_invitations(&bob_owner).await.unwrap_err();
        if coded(archived_list) != Some(ErrorCode::WorkspaceArchived.as_str()) {
            return Err("archived list must return workspace_archived".to_owned());
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn invitation_accept_already_member_reactivation_and_owner_promotion() {
    with_temp_database("runtide_identity_invite_member", |url| async move {
        let store = connect_migrated(&url)
            .await
            .map_err(|error| error.to_string())?;
        let (alice_user, alice) = resolve_user(&store, "mem-alice", "Member Alice").await?;
        let workspace_id = unique("ws_inv_member");
        store
            .create_workspace(
                &workspace_id,
                &unique("Invite Member Workspace"),
                &alice_user,
                FIXTURE_ISSUER,
                "mem-alice",
                "Member Alice",
            )
            .await
            .map_err(|error| error.to_string())?;
        let owner_access = store
            .get_active_human_workspace_access(&workspace_id, &alice_user)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "owner access missing".to_owned())?;
        let owner = authority(&workspace_id, &owner_access.principal_id, Role::Owner);
        let (_, bob) = resolve_user(&store, "mem-bob", "Member Bob").await?;

        let first = store
            .create_invitation(&owner, &unique("invt"), "developer")
            .await
            .map_err(|error| error.to_string())?;
        let joined = store
            .accept_invitation(&bob, &first.token)
            .await
            .map_err(|error| error.to_string())?;
        if joined.role != "developer" {
            return Err(format!("unexpected join role: {joined:?}"));
        }
        let bob_principal = joined.principal_id.clone();

        // Already-active member accepting a normal invitation keeps its role
        // and consumes the token.
        let normal = store
            .create_invitation(&owner, &unique("invt"), "admin")
            .await
            .map_err(|error| error.to_string())?;
        let already_lookup = store
            .lookup_invitation(&bob.user_id, &normal.token)
            .await
            .map_err(|error| error.to_string())?;
        if already_lookup.state != InvitationLookupState::AlreadyMember {
            return Err(format!(
                "active member lookup state wrong: {already_lookup:?}"
            ));
        }
        let already = store
            .accept_invitation(&bob, &normal.token)
            .await
            .map_err(|error| error.to_string())?;
        if already.role != "developer" || already.principal_id != bob_principal {
            return Err(format!(
                "already-member accept changed membership: {already:?}"
            ));
        }
        let used = store
            .lookup_invitation(&bob.user_id, &normal.token)
            .await
            .map_err(|error| error.to_string())?;
        if used.state != InvitationLookupState::Used {
            return Err("already-member accept must consume token".to_owned());
        }

        // Two pending tokens for the same user are consumed independently.
        let pending_one = store
            .create_invitation(&owner, &unique("invt"), "developer")
            .await
            .map_err(|error| error.to_string())?;
        let pending_two = store
            .create_invitation(&owner, &unique("invt"), "admin")
            .await
            .map_err(|error| error.to_string())?;
        for token in [&pending_one.token, &pending_two.token] {
            let accepted = store
                .accept_invitation(&bob, token)
                .await
                .map_err(|error| error.to_string())?;
            if accepted.role != "developer" || accepted.principal_id != bob_principal {
                return Err("already-member tokens must not change role".to_owned());
            }
        }

        // Removal disables the old principal and membership; re-invitation
        // reactivates the membership row with a new principal and only the
        // newly invited role.
        let created_at: time::OffsetDateTime = sqlx::query_scalar(
            "SELECT created_at FROM workspace_memberships \
             WHERE workspace_id = $1 AND user_id = $2",
        )
        .bind(&workspace_id)
        .bind(&bob.user_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        store
            .remove_workspace_member(&owner, &bob_principal)
            .await
            .map_err(|error| error.to_string())?;
        let reinvite = store
            .create_invitation(&owner, &unique("invt"), "admin")
            .await
            .map_err(|error| error.to_string())?;
        let rejoined = store
            .accept_invitation(&bob, &reinvite.token)
            .await
            .map_err(|error| error.to_string())?;
        if rejoined.role != "admin" || rejoined.principal_id == bob_principal {
            return Err(format!(
                "reactivation must use a new principal: {rejoined:?}"
            ));
        }
        let old_disabled: bool =
            sqlx::query_scalar("SELECT disabled_at IS NOT NULL FROM principals WHERE id = $1")
                .bind(&bob_principal)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if !old_disabled {
            return Err("old principal must remain disabled for audit".to_owned());
        }
        let membership: (String, time::OffsetDateTime, bool) = sqlx::query_as(
            "SELECT principal_id, created_at, removed_at IS NULL \
             FROM workspace_memberships WHERE workspace_id = $1 AND user_id = $2",
        )
        .bind(&workspace_id)
        .bind(&bob.user_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if membership.0 != rejoined.principal_id || membership.1 != created_at || !membership.2 {
            return Err(format!("reactivated membership wrong: {membership:?}"));
        }
        let old_roles: Vec<String> = sqlx::query_scalar(
            "SELECT role FROM principal_roles WHERE principal_id = $1 ORDER BY role",
        )
        .bind(&bob_principal)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if old_roles != vec!["developer".to_owned()] {
            return Err(format!(
                "old principal roles must be preserved: {old_roles:?}"
            ));
        }

        // Zero-human-owner legacy Workspace with an active human member:
        // accepting the bootstrap owner invitation promotes the existing
        // principal instead of creating a duplicate.
        let legacy_ws = unique("ws_legacy_promote");
        store
            .bootstrap_workspace(&legacy_ws, &unique("key_legacy"), &legacy_ws, true)
            .await
            .map_err(|error| error.to_string())?;
        let legacy_canonical = canonical_principal(&store, &legacy_ws).await?;
        let legacy_service_owner = authority(&legacy_ws, &legacy_canonical, Role::Owner);
        let (legacy_user_id, legacy_principal) =
            insert_legacy_member(&store, &legacy_ws, "legacy-bob", "Legacy Bob", "developer")
                .await?;
        let owner_invitation = store
            .create_invitation(&legacy_service_owner, &unique("invt"), "owner")
            .await
            .map_err(|error| error.to_string())?;
        let legacy_bob = user_context(&legacy_user_id, "legacy-bob", "Legacy Bob");
        let promoted = store
            .accept_invitation(&legacy_bob, &owner_invitation.token)
            .await
            .map_err(|error| error.to_string())?;
        if promoted.role != "owner" || promoted.principal_id != legacy_principal {
            return Err(format!(
                "legacy promotion must reuse principal: {promoted:?}"
            ));
        }
        let promoted_roles: Vec<String> = sqlx::query_scalar(
            "SELECT role FROM principal_roles WHERE principal_id = $1 \
             ORDER BY runtide_role_rank(role) DESC",
        )
        .bind(&legacy_principal)
        .fetch_all(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if promoted_roles != vec!["owner".to_owned(), "developer".to_owned()] {
            return Err(format!(
                "promotion must grant owner role: {promoted_roles:?}"
            ));
        }
        let promoted_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM workspace_memberships WHERE workspace_id = $1",
        )
        .bind(&legacy_ws)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if promoted_count != 1 {
            return Err("legacy promotion must not duplicate membership".to_owned());
        }
        let _ = alice;
        Ok(())
    })
    .await;
}
